package slurm

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/internal/slurmtest"
	"github.com/parallelworks/meridian/plan"
)

// The TestLive tests run Slurm's own commands, of make test-slurm's
// cluster (internal/slurmtest), and check what the backend reads of what
// they print. They run one at a time: they share the cluster's one node.

// TestLiveInfo checks what Info reads of scontrol show config: the
// release, 23.11, the cluster's name, its controller, and whether it keeps
// accounting, as make test-slurm set it up.
func TestLiveInfo(t *testing.T) {
	slurmtest.Required(t)
	info, err := (&Scheduler{}).Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(info.Version, "23.11.") || info.Cluster != slurmtest.Cluster || !slices.Equal(info.Controllers, []string{slurmtest.Node}) {
		t.Errorf("Info is %+v", info)
	}
	if info.Accounting != slurmtest.Accounting() {
		t.Errorf("Info says accounting is %v, want %v", info.Accounting, slurmtest.Accounting())
	}
	if info.FirstPort != 0 || info.LastPort != 0 {
		t.Errorf("Info says the ports are %d-%d, of a cluster without SrunPortRange", info.FirstPort, info.LastPort)
	}
}

// TestLivePartition checks what Partition reads of scontrol show
// partition: debug, the default, of 30 minutes, short, of one, both up,
// and neither with a default time; and none of a name the cluster
// doesn't have.
func TestLivePartition(t *testing.T) {
	slurmtest.Required(t)
	s := &Scheduler{}
	debug := batch.Partition{Name: "debug", State: "UP", Up: true, MaxSeconds: 30 * 60, Nodes: slurmtest.Node}
	for name, want := range map[string]batch.Partition{
		"debug": debug, "": debug,
		"short": {Name: "short", State: "UP", Up: true, MaxSeconds: 60, Nodes: slurmtest.Node},
	} {
		if p, found, err := s.Partition(t.Context(), name); err != nil || !found || p != want {
			t.Errorf("Partition(%q) is %+v, %v, %v, want %+v", name, p, found, err, want)
		}
	}
	if p, found, err := s.Partition(t.Context(), "nosuch"); err != nil || found {
		t.Errorf("Partition(nosuch) is %+v, %v, %v", p, found, err)
	}
}

// liveName returns a name for a job of the test's that no other job has.
func liveName(what string) string {
	return "meridian-live-" + what + "-" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// liveSubmit submits a job of the test's, named name, which runs script,
// on the debug partition, for two minutes, with cpus CPUs, or the
// partition's default for 0, as the driver submits one, from a directory
// of its own; and returns its ID and its directory. The job is cancelled
// as the test ends, if it hasn't.
func liveSubmit(t *testing.T, s *Scheduler, name, script string, cpus int64) (string, string) {
	t.Helper()
	dir := t.TempDir()
	id, err := s.Submit(t.Context(), &batch.Job{
		Name: name, Dir: dir, Script: []byte("#!/bin/sh\n" + script), Environ: append(os.Environ(), "LIVE_VAR=live value"),
		WalltimeSeconds: 90, Resources: backend.Resources{MilliCPU: cpus * 1000},
		Settings: &batch.Settings{Partition: "debug"}, Cluster: slurmtest.Cluster,
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	t.Cleanup(func() { _ = s.Cancel(context.WithoutCancel(t.Context()), id) })
	return id, dir
}

// release has a job that waits for its directory's release file go on.
func release(t *testing.T, dir string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "release"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
}

// jobOutput returns what the job of the directory dir wrote, but for what
// slurmstepd adds as each step ends in make test-slurm's container: that
// it couldn't move itself to the root cgroup, which, being the cgroup
// namespace's root and not the machine's, can't hold a process while its
// children have controllers.
func jobOutput(t *testing.T, dir string) string {
	t.Helper()
	out, err := os.ReadFile(filepath.Join(dir, batch.OutFile))
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for line := range strings.Lines(string(out)) {
		if !strings.HasPrefix(line, "slurmstepd-"+slurmtest.Node+": error: ") || !strings.Contains(line, "/sys/fs/cgroup/cgroup.procs") && !strings.Contains(line, "init root cgroup") {
			b.WriteString(line)
		}
	}
	return b.String()
}

// waitRelease is a script's line that waits for its release file.
const waitRelease = "while [ ! -e release ]; do sleep 0.2; done\n"

// TestLiveSubmit checks a job submitted as the driver submits one, as it
// goes: the job runs in its directory, with the environment it was
// submitted with, its output in the directory's out, its time limit and
// its CPUs as asked; and Statuses says what squeue does of it, and of
// another that waits for the first's CPUs, queued, running and completed;
// and Named finds both by their names, and nothing of a name no job has.
func TestLiveSubmit(t *testing.T) {
	slurmtest.Required(t)
	s := &Scheduler{}
	first, second := liveName("first"), liveName("second")
	a, dirA := liveSubmit(t, s, first, "echo job $SLURM_JOB_ID in $PWD with $LIVE_VAR on $SLURM_CPUS_ON_NODE CPUs\n"+waitRelease, 2)
	slurmtest.WaitState(t, a, 2*time.Minute, "RUNNING")
	b, dirB := liveSubmit(t, s, second, "echo second\n", 1)
	// The second waits for the first's CPUs; without accounting, 23.11 says
	// it waits for InvalidAccount (testdata/23.11.4's 07a), which isn't
	// one that never clears there.
	slurmtest.WaitState(t, b, time.Minute, "PENDING")
	got, err := s.Statuses(t.Context(), []string{a, b, "999999"}, slurmtest.Accounting())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[a] != (batch.JobStatus{State: backend.Running}) {
		t.Errorf("Statuses is %+v", got)
	}
	if st := got[b]; st.State != backend.Queued || st.Reason == "" || st.Stuck {
		t.Errorf("the job that waits is %+v", st)
	}
	named, err := s.Named(t.Context(), []string{first, second, liveName("none")}, slurmtest.Accounting())
	if err != nil || len(named) != 2 || !slices.Equal(named[first], []string{a}) || !slices.Equal(named[second], []string{b}) {
		t.Errorf("Named is %v, %v", named, err)
	}
	limit := slurmtest.Scontrol(t, "--oneliner", "show", "job", a)
	for _, want := range []string{"TimeLimit=00:02:00", "NumCPUs=2", "Partition=debug", "JobName=" + first} {
		if !strings.Contains(limit, want) {
			t.Errorf("scontrol shows the job without %s: %s", want, limit)
		}
	}
	release(t, dirA)
	slurmtest.WaitState(t, a, time.Minute, "COMPLETED")
	slurmtest.WaitState(t, b, 2*time.Minute, "COMPLETED")
	got, err = s.Statuses(t.Context(), []string{a, b}, slurmtest.Accounting())
	exited := batch.JobStatus{State: backend.Dead, End: backend.EndExited}
	if err != nil || got[a] != exited || got[b] != exited {
		t.Errorf("Statuses of the jobs that completed is %+v, %v", got, err)
	}
	if out, want := jobOutput(t, dirA), "job "+a+" in "+dirA+" with live value on 2 CPUs\n"; out != want {
		t.Errorf("the job wrote %q, want %q", out, want)
	}
	if out := jobOutput(t, dirB); out != "second\n" {
		t.Errorf("the second job wrote %q", out)
	}
}

// TestLiveCancel checks that Cancel cancels a job that runs, which
// Statuses then says is dead, cancelled; and that cancelling it again, or
// a job the cluster doesn't know, is no error.
func TestLiveCancel(t *testing.T) {
	slurmtest.Required(t)
	s := &Scheduler{}
	id, _ := liveSubmit(t, s, liveName("cancel"), "sleep 300\n", 0)
	slurmtest.WaitState(t, id, 2*time.Minute, "RUNNING")
	if err := s.Cancel(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	slurmtest.WaitState(t, id, time.Minute, "CANCELLED")
	got, err := s.Statuses(t.Context(), []string{id}, slurmtest.Accounting())
	if want := (batch.JobStatus{State: backend.Dead, End: backend.EndExited, Cancelled: true}); err != nil || got[id] != want {
		t.Errorf("Statuses of the cancelled job is %+v, %v, want %+v", got, err, want)
	}
	for _, again := range []string{id, "999999"} {
		if err := s.Cancel(t.Context(), again); err != nil {
			t.Errorf("Cancel(%s): %v", again, err)
		}
	}
}

// TestLiveAccounting checks what is said of jobs once squeue no longer
// lists them, MinJobAge (30 seconds) after they ended: Statuses has
// nothing of them; and, where the cluster keeps accounting, Accounting
// says each ended, as sacct does: exited, of one that completed and one
// that failed, which a job's status doesn't tell apart, and cancelled, of
// one cancelled; and Named finds them in it; where it doesn't, Named finds
// nothing.
func TestLiveAccounting(t *testing.T) {
	slurmtest.Required(t)
	s := &Scheduler{}
	names := []string{liveName("exit0"), liveName("exit3"), liveName("cancelled")}
	ok, _ := liveSubmit(t, s, names[0], "exit 0\n", 0)
	failed, _ := liveSubmit(t, s, names[1], "exit 3\n", 0)
	cancelled, _ := liveSubmit(t, s, names[2], "sleep 300\n", 0)
	slurmtest.WaitState(t, cancelled, 2*time.Minute, "RUNNING")
	if err := s.Cancel(t.Context(), cancelled); err != nil {
		t.Fatal(err)
	}
	ids := []string{ok, failed, cancelled}
	slurmtest.WaitState(t, ok, time.Minute, "COMPLETED")
	slurmtest.WaitState(t, failed, time.Minute, "FAILED")
	slurmtest.WaitState(t, cancelled, time.Minute, "CANCELLED")
	deadline := time.Now().Add(3 * time.Minute)
	for {
		got, err := s.Statuses(t.Context(), ids, slurmtest.Accounting())
		if err != nil {
			t.Fatal(err)
		}
		if len(got) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("squeue still lists %+v, three minutes after they ended", got)
		}
		time.Sleep(time.Second) //nolint:forbidigo // Slurm's state, which nothing signals
	}
	named, err := s.Named(t.Context(), names, slurmtest.Accounting())
	if err != nil {
		t.Fatal(err)
	}
	if !slurmtest.Accounting() {
		if len(named) != 0 {
			t.Errorf("Named, without accounting, found %v of jobs squeue no longer lists", named)
		}
		return
	}
	for i, name := range names {
		if !slices.Equal(named[name], []string{ids[i]}) {
			t.Errorf("Named found %v of %s, job %s", named[name], name, ids[i])
		}
	}
	got, err := s.Accounting(t.Context(), append(ids, "999999"))
	exited := batch.JobStatus{State: backend.Dead, End: backend.EndExited}
	want := map[string]batch.JobStatus{ok: exited, failed: exited, cancelled: {State: backend.Dead, End: backend.EndExited, Cancelled: true}}
	if err != nil || len(got) != len(want) {
		t.Fatalf("Accounting is %+v, %v, want %+v", got, err, want)
	}
	for id, st := range want {
		if got[id] != st {
			t.Errorf("Accounting of job %s is %+v, want %+v", id, got[id], st)
		}
	}
}

// TestLiveScriptDirectives checks how sbatch reads a script's #SBATCH
// lines, as a platform's scheduler environment gives its directives, which
// SettingsFromParams reads as it does: each option of a line, split on
// spaces or a tab, after #SBATCH with one or without; #SLURM's as
// #SBATCH's; quotes removed, and a # in them, or after a backslash, none
// of a comment's; up to a #, even within an option, or an argument that
// is none, as ""; and no line that starts otherwise, as # SBATCH,
// #sbatch, or #SBATCH after spaces. A constraint no node has, which
// sbatch refuses, shows whether it read one. sbatch refuses a script of
// DOS line breaks, which SettingsFromParams takes, deliberately, as a
// platform's form gives text so, and its script writes the lines anew.
// And sbatch reads a #PBS or #BSUB line as its own options, which
// SettingsFromParams so refuses, but where --ignore-pbs is given.
func TestLiveScriptDirectives(t *testing.T) {
	slurmtest.Required(t)
	slurmtest.CancelJobs(t)
	s := &Scheduler{}
	for script, read := range map[string]bool{
		"#SBATCH --comment=x --constraint=nosuch":   true,
		"#SBATCH\t--constraint=nosuch":              true,
		"#SBATCH--constraint=nosuch":                true,
		"#SBATCH --comment=x # --constraint=nosuch": false,
		"#SBATCH --comment=x#y --constraint=nosuch": false,
		"# SBATCH --constraint=nosuch":              false,
		"#sbatch --constraint=nosuch":               false,
		"  #SBATCH --constraint=nosuch":             false,
		"#SLURM --comment=x --constraint=nosuch":    true,
		"#SBATCH --constraint=\"nosuch\"":           true,
		"#SBATCH --comment='x # y' -C nosuch":       true,
		"#SBATCH --comment=x\\#y -C nosuch":         true,
		"#SBATCH --comment=x \"\" -C nosuch":        false,
	} {
		job := &batch.Job{
			Name: liveName("directives"), Dir: t.TempDir(), Script: []byte("#!/bin/sh\n" + script + "\nexit 0\n"), Environ: os.Environ(),
			WalltimeSeconds: 90, Settings: &batch.Settings{Partition: "debug"}, Cluster: slurmtest.Cluster,
		}
		_, err := s.Estimate(t.Context(), job)
		if got := err != nil && strings.Contains(err.Error(), "Invalid feature specification"); got != read || err != nil && !got {
			t.Errorf("%q: sbatch read the constraint: %v, want %v (%v)", script, got, read, err)
		}
	}
	dos := &batch.Job{
		Name: liveName("directives"), Dir: t.TempDir(), Script: []byte("#!/bin/sh\r\n#SBATCH --comment=x\r\nexit 0\r\n"), Environ: os.Environ(),
		WalltimeSeconds: 90, Settings: &batch.Settings{Partition: "debug"}, Cluster: slurmtest.Cluster,
	}
	if _, err := s.Estimate(t.Context(), dos); err == nil || !strings.Contains(err.Error(), "DOS line breaks") {
		t.Errorf("a script of DOS line breaks: %v", err)
	}
	// #PBS and #BSUB lines, which sbatch reads as its own options, -q as
	// its partition, which wins over the cluster's default, given here as
	// no --partition on the command line: but where --ignore-pbs is given,
	// on a line before them or after, and lines that start otherwise, as
	// after whitespace, in another case, or # PBS, which are comments.
	for script, read := range map[string]bool{
		"#PBS -q nosuch":                        true,
		"#BSUB -q nosuch":                       true,
		"#PBS -q nosuch\n#SBATCH --ignore-pbs":  false,
		"#SBATCH --ignore-pbs\n#BSUB -q nosuch": false,
		"  #PBS -q nosuch":                      false,
		"#pbs -q nosuch":                        false,
		"# PBS -q nosuch":                       false,
	} {
		job := &batch.Job{
			Name: liveName("directives"), Dir: t.TempDir(), Script: []byte("#!/bin/sh\n" + script + "\nexit 0\n"), Environ: os.Environ(),
			WalltimeSeconds: 90, Settings: &batch.Settings{}, Cluster: slurmtest.Cluster,
		}
		_, err := s.Estimate(t.Context(), job)
		if got := err != nil && strings.Contains(err.Error(), "Invalid partition name specified"); got != read || err != nil && !got {
			t.Errorf("%q: sbatch read the partition: %v, want %v (%v)", script, got, read, err)
		}
	}
	if left := slurmtest.Jobs(t); left != "" {
		t.Errorf("Estimate submitted %s", left)
	}
}

// TestLiveExclusive checks that sbatch, of make test-slurm's 23.11, won't
// take --oversubscribe beside --exclusive, whichever gives which, the
// member's exclusive on the command line, as Meridian gives it, or the
// script's own lines, as a platform's script gives an environment's
// directives after its parameters' options; and takes each alone, and
// --exclusive=oversubscribe after the platform's --exclusive, both lines
// of the script, as an environment whose exclusive is true gives it there,
// whose job is OverSubscribe=YES. SettingsFromParams so refuses an
// environment's --oversubscribe beside its exclusive, and where it isn't
// exclusive, gives the member's oversubscribe, which sbatch takes, and
// gives the job as the platform's script would: OverSubscribe=YES. sbatch
// refuses the pair from 23.11 (_validate_share_options, of 23.11 and
// 24.11): on 21.08 to 23.02, where the last of them wins, the platform's
// job runs oversubscribed, and Meridian, which refuses the pair on every
// release, refuses it, a divergence the design says.
func TestLiveExclusive(t *testing.T) {
	slurmtest.Required(t)
	slurmtest.CancelJobs(t)
	s := &Scheduler{}
	for _, tc := range []struct {
		script    string
		exclusive bool
		refused   bool
	}{
		{"#SBATCH -s", true, true},
		{"#SBATCH --exclusive\n#SBATCH --oversubscribe", false, true},
		{"#SBATCH -s\n#SBATCH --exclusive=user", false, true},
		{"#SBATCH -s", false, false},
		{"#SBATCH --exclusive\n#SBATCH --exclusive=oversubscribe", false, false},
	} {
		job := &batch.Job{
			Name: liveName("exclusive"), Dir: t.TempDir(), Script: []byte("#!/bin/sh\n" + tc.script + "\nexit 0\n"), Environ: os.Environ(),
			WalltimeSeconds: 90, Settings: &batch.Settings{Partition: "debug", Exclusive: tc.exclusive}, Cluster: slurmtest.Cluster,
		}
		_, err := s.Estimate(t.Context(), job)
		if got := err != nil && strings.Contains(err.Error(), "mutually exclusive"); got != tc.refused || err != nil && !got {
			t.Errorf("%q, exclusive %v: refused %v, want %v (%v)", tc.script, tc.exclusive, got, tc.refused, err)
		}
	}
	if left := slurmtest.Jobs(t); left != "" {
		t.Errorf("Estimate submitted %s", left)
	}

	// The platform's own job of an environment whose exclusive is true, of
	// --exclusive=oversubscribe, the last --exclusive winning.
	platform := t.TempDir()
	pid, err := s.Submit(t.Context(), &batch.Job{
		Name: liveName("oversubscribe"), Dir: platform, Script: []byte("#!/bin/sh\n#SBATCH --exclusive\n#SBATCH --exclusive=oversubscribe\n" + waitRelease), Environ: os.Environ(),
		WalltimeSeconds: 120, Settings: &batch.Settings{Partition: "debug"}, Cluster: slurmtest.Cluster,
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	t.Cleanup(func() { _ = s.Cancel(context.WithoutCancel(t.Context()), pid) })
	if job := slurmtest.Scontrol(t, "show", "job", pid); !slices.Contains(strings.Fields(job), "OverSubscribe=YES") {
		t.Errorf("the platform's job of --exclusive=oversubscribe is %s", job)
	}
	release(t, platform)

	// The job Meridian submits of an environment that isn't exclusive, whose
	// directives give -s.
	raw, err := SettingsFromParams("env", "debug", plan.DataOf(map[string]any{"exclusive": false, "walltime": "2", "schedulerDirectives": "#SBATCH -s"}))
	if err != nil {
		t.Fatal(err)
	}
	settings, err := s.Settings("env", raw)
	if err != nil || !settings.Oversubscribe || settings.Exclusive {
		t.Fatalf("the environment's settings are %+v, %v", settings, err)
	}
	dir := t.TempDir()
	id, err := s.Submit(t.Context(), &batch.Job{
		Name: liveName("oversubscribe"), Dir: dir, Script: []byte("#!/bin/sh\n" + waitRelease), Environ: os.Environ(),
		WalltimeSeconds: settings.WalltimeSeconds, Settings: settings, Cluster: slurmtest.Cluster,
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	t.Cleanup(func() { _ = s.Cancel(context.WithoutCancel(t.Context()), id) })
	if job := slurmtest.Scontrol(t, "show", "job", id); !slices.Contains(strings.Fields(job), "OverSubscribe=YES") {
		t.Errorf("the job is %s", job)
	}
	release(t, dir)
}

// TestLiveEstimate checks what Estimate reads of sbatch --test-only on
// the idle node, a job that starts now, and that sbatch's refusal of a
// constraint no node has is a rejection; and what Nodes reads of sinfo: n1,
// of two CPUs, its memory, and no GPUs, and nothing of a partition there
// isn't.
func TestLiveEstimate(t *testing.T) {
	slurmtest.Required(t)
	slurmtest.CancelJobs(t)
	s := &Scheduler{}
	job := &batch.Job{
		Name: liveName("estimate"), Dir: t.TempDir(), Script: []byte("#!/bin/sh\nexit 0\n"), Environ: os.Environ(),
		WalltimeSeconds: 90, Resources: backend.Resources{MilliCPU: 1000}, Settings: &batch.Settings{Partition: "debug"}, Cluster: slurmtest.Cluster,
	}
	start, err := s.Estimate(t.Context(), job)
	if err != nil || start.Before(time.Now().Add(-time.Minute)) || start.After(time.Now().Add(10*time.Second)) {
		t.Errorf("the idle node's estimate: %v, %v", start, err)
	}
	job.Settings = &batch.Settings{Partition: "debug", Directives: []batch.Directive{{Text: "-C nosuch", Args: []string{"--constraint=nosuch"}}}}
	if _, err := s.Estimate(t.Context(), job); err == nil || !strings.Contains(err.Error(), "Invalid feature specification") {
		t.Errorf("a constraint no node has: %v", err)
	}
	if left := slurmtest.Jobs(t); left != "" {
		t.Errorf("Estimate submitted %s", left)
	}
	debug, found, err := s.Partition(t.Context(), "debug")
	if err != nil || !found || debug.Nodes != slurmtest.Node {
		t.Fatalf("Partition(debug): %+v, %v, %v", debug, found, err)
	}
	nodes, err := s.Nodes(t.Context(), debug)
	if err != nil || len(nodes) != 1 || nodes[0].CPUs != 2 || !nodes[0].KnownMemory || nodes[0].Memory <= 0 || !nodes[0].KnownGPUs || len(nodes[0].GPUs) != 0 {
		t.Errorf("Nodes(debug): %+v, %v", nodes, err)
	}
	// A node the cluster doesn't have, which scontrol shows nothing of.
	if nodes, err := s.Nodes(t.Context(), batch.Partition{Name: "nosuch", Nodes: "nosuch"}); err != nil || len(nodes) != 0 {
		t.Errorf("Nodes(nosuch): %+v, %v", nodes, err)
	}
	info, err := s.Info(t.Context())
	if err != nil || !info.MemoryConsumable {
		t.Errorf("the cluster, of CR_CPU_Memory, gives jobs memory: %+v, %v", info, err)
	}
}
