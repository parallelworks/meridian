package batch_test

import (
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/backend/slurm"
	"github.com/parallelworks/meridian/internal/kindtest"
	"github.com/parallelworks/meridian/internal/slurmtest"
	"github.com/parallelworks/meridian/problems"
)

// TestLiveCannotStart checks the driver with make test-slurm's cluster
// (internal/slurmtest): a job on the short partition, whose walltime is
// longer than the partition allows, which the cluster queues all the
// same (EnforcePartLimits=NO), pends for PartitionTimeLimit, which never
// clears; Check withdraws it once it has pended so for timing.stuck, here
// a few seconds, cancels it, removes its token, and says it is dead with
// scheduler_job_cannot_start, as a check after its cancel does too. The
// job never runs, so its binary is a path with nothing there.
func TestLiveCannotStart(t *testing.T) {
	slurmtest.Required(t)
	key := make([]byte, batch.MinKeyLen)
	_, _ = rand.Read(key)
	d := &batch.Driver{
		Scheduler: &slurm.Scheduler{}, Dir: filepath.Join(t.TempDir(), "batch"), Key: key,
		Binary: func() (string, string, error) { return "/nonexistent/meridian", "sha256:00", nil },
	}
	batch.SetStuck(d, 5*time.Second)
	m := &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"partition":"short"}`)}
	// Ten minutes and the margin, where short allows one.
	p, err := d.Place(t.Context(), m, backend.PlaceRequest{
		Attempt: "a1", BootstrapToken: "the-token", TimeoutSeconds: 600, Coordinator: backend.Endpoint{Address: "/run/c.sock"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, id, _ := strings.Cut(p.ID, "/")
	t.Cleanup(func() { _ = (&slurm.Scheduler{}).Cancel(context.WithoutCancel(t.Context()), id) })
	sub := filepath.Join(d.Dir, "a1", "1")
	if limit := slurmtest.Scontrol(t, "--oneliner", "show", "job", id); !strings.Contains(limit, "TimeLimit=00:15:00") || !strings.Contains(limit, "Partition=short") {
		t.Errorf("the job is %s", limit)
	}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if _, reason := slurmtest.State(t, id); reason == "PartitionTimeLimit" {
			break
		}
		if time.Now().After(deadline) {
			state, reason := slurmtest.State(t, id)
			t.Fatalf("job %s is %s (%s) two minutes on, not pending for PartitionTimeLimit", id, state, reason)
		}
		time.Sleep(time.Second) //nolint:forbidigo // Slurm's state, which nothing signals
	}
	// The first check that finds it stuck leaves it queued.
	batch.Refresh(d)
	if st, err := d.Check(t.Context(), m, p); err != nil || st.State != backend.Queued {
		t.Fatalf("the first check of a job pending for PartitionTimeLimit: %+v, %v", st, err)
	}
	if state, _ := slurmtest.State(t, id); state != "PENDING" {
		t.Errorf("job %s is %s after the first check", id, state)
	}
	var st backend.Status
	for deadline := time.Now().Add(time.Minute); ; {
		batch.Refresh(d)
		if st, err = d.Check(t.Context(), m, p); err != nil {
			t.Fatal(err)
		}
		if st.State != backend.Queued {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the job is still queued a minute after it was first found stuck")
		}
		time.Sleep(time.Second) //nolint:forbidigo // the driver's stuck time, which nothing signals
	}
	for i := range 2 {
		if st.State != backend.Dead {
			t.Fatalf("check %d: %+v", i, st)
		}
		if got := kindtest.Want(t, st.Problem, problems.SchedulerJobCannotStart); got.Params["id"] != id || got.Params["reason"] != "PartitionTimeLimit" {
			t.Errorf("check %d's params are %v", i, got.Params)
		}
		if i == 0 {
			slurmtest.WaitState(t, id, time.Minute, "CANCELLED")
			batch.Refresh(d)
			if st, err = d.Check(t.Context(), m, p); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := os.Lstat(filepath.Join(sub, batch.TokenFile)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the token's file: %v", err)
	}
}

// liveDriver returns a driver of make test-slurm's cluster, whose jobs'
// binary is a path with nothing there: a job of it never runs meridian
// batch.
func liveDriver(t *testing.T) *batch.Driver {
	t.Helper()
	key := make([]byte, batch.MinKeyLen)
	_, _ = rand.Read(key)
	return &batch.Driver{
		Scheduler: &slurm.Scheduler{}, Dir: filepath.Join(t.TempDir(), "batch"), Key: key,
		Binary: func() (string, string, error) { return "/nonexistent/meridian", "sha256:00", nil },
	}
}

// liveMember is a member of the cluster's debug partition, of the
// settings settings, beside it.
func liveMember(settings string) *backend.Member {
	return &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"partition":"debug"` + settings + `}`)}
}

// TestLiveProbe checks Probe with make test-slurm's cluster (internal/
// slurmtest), whose one node, n1, has two CPUs: a job starts now on the
// idle node, as sbatch --test-only estimates, and would queue while
// another job holds both its CPUs; a job of a constraint no node has, or,
// where the cluster enforces accounting, of an account the user has no
// association with, is scheduler_rejected, and nothing is submitted; one
// that asks for more CPUs or memory than n1 has, of a member that declares
// none, is resources_exceed_member, as sinfo says n1's; a directive that
// sets the memory a job asks for is scheduler_directive_conflict, and
// serves a job that asks for none.
func TestLiveProbe(t *testing.T) {
	slurmtest.Required(t)
	slurmtest.CancelJobs(t)
	demand := backend.Demand{Resources: backend.Resources{MilliCPU: 1000}, TimeoutSeconds: 60}
	probe := func(m *backend.Member, demand backend.Demand) backend.Fit {
		t.Helper()
		// A driver of its own each time, which keeps no estimate.
		fit, err := liveDriver(t).Probe(t.Context(), m, demand)
		if err != nil {
			t.Fatal(err)
		}
		return fit
	}
	if fit := probe(liveMember(""), demand); fit.Problem != nil || fit.Availability != backend.StartsNow {
		t.Errorf("the idle node: %+v", fit)
	}

	if fit := probe(liveMember(`,"directives":["--constraint=nosuch"]`), demand); fit.Problem == nil {
		t.Error("a constraint no node has isn't refused")
	} else if got := kindtest.Want(t, fit.Problem, problems.SchedulerRejected); got.Params["reason"] != "Invalid feature specification" {
		t.Errorf("a constraint no node has: %v", got.Params)
	}
	fit := probe(liveMember(`,"account":"`+slurmtest.OtherAccount+`"`), demand)
	if slurmtest.Accounting() {
		if got := kindtest.Want(t, fit.Problem, problems.SchedulerRejected); got.Params["reason"] != "Invalid account or account/partition combination specified" {
			t.Errorf("an account without an association: %v", got.Params)
		}
		if fit := probe(liveMember(`,"account":"`+slurmtest.Account+`"`), demand); fit.Problem != nil || fit.Availability != backend.StartsNow {
			t.Errorf("the user's account: %+v", fit)
		}
	} else if fit.Problem != nil || fit.Availability != backend.StartsNow {
		// Without accounting, Slurm's estimate takes any account.
		t.Errorf("an account, without accounting: %+v", fit)
	}

	fit = probe(liveMember(""), backend.Demand{Resources: backend.Resources{MilliCPU: 3000}})
	if got := kindtest.Want(t, fit.Problem, problems.ResourcesExceedMember); got.Params["resource"] != "cpu" || got.Params["offers"] != int64(2000) {
		t.Errorf("three CPUs: %v", got.Params)
	}
	fit = probe(liveMember(""), backend.Demand{Resources: backend.Resources{Memory: 1 << 50}})
	got := kindtest.Want(t, fit.Problem, problems.ResourcesExceedMember)
	if offers, _ := got.Params["offers"].(int64); got.Params["resource"] != "memory" || offers <= 0 || offers%(1<<20) != 0 {
		t.Errorf("a petabyte: %v", got.Params)
	}
	real := slurmtest.Scontrol(t, "--oneliner", "show", "node", slurmtest.Node)
	if offers, _ := got.Params["offers"].(int64); !strings.Contains(real, " RealMemory="+strconv.FormatInt(offers>>20, 10)+" ") {
		t.Errorf("the memory offered, %v, isn't n1's: %s", got.Params["offers"], real)
	}

	conflicting := liveMember(`,"directives":["--mem=500M"]`)
	fit = probe(conflicting, backend.Demand{Resources: backend.Resources{Memory: 256 << 20}})
	if got := kindtest.Want(t, fit.Problem, problems.SchedulerDirectiveConflict); got.Params["directive"] != "--mem=500M" || got.Params["resource"] != "memory" {
		t.Errorf("a directive's memory: %v", got.Params)
	}
	if fit := probe(conflicting, demand); fit.Problem != nil || fit.Availability != backend.StartsNow {
		t.Errorf("a directive's memory, of a job that asks for none: %+v", fit)
	}
	if left := slurmtest.Jobs(t); left != "" {
		t.Errorf("Probe submitted %s", left)
	}

	// Both CPUs held, by a job of five minutes.
	holder, err := (&slurm.Scheduler{}).Submit(t.Context(), &batch.Job{
		Name: "meridian-live-holder", Dir: t.TempDir(), Script: []byte("#!/bin/sh\nsleep 300\n"), Environ: os.Environ(),
		WalltimeSeconds: 300, Resources: backend.Resources{MilliCPU: 2000}, Settings: &batch.Settings{Partition: "debug"}, Cluster: slurmtest.Cluster,
	})
	if err != nil {
		t.Fatal(err)
	}
	slurmtest.WaitState(t, holder, 2*time.Minute, "RUNNING")
	if fit := probe(liveMember(""), demand); fit.Problem != nil || fit.Availability != backend.WouldQueue {
		t.Errorf("the node, both of whose CPUs a job holds: %+v", fit)
	}
}

// TestLiveDirectives checks that a member's directive that passes reaches
// its job, as scontrol shows it: a job on the short partition, whose
// walltime is longer than it allows, which pends, of the comment and the
// node a member's directives give, in their short form and a start of
// their name, and the job's own memory, which comes after the directive's
// own memory, here of a job that declares none.
func TestLiveDirectives(t *testing.T) {
	slurmtest.Required(t)
	slurmtest.CancelJobs(t)
	d := liveDriver(t)
	m := &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"partition":"short","directives":["--comm=meridian-live","-w ` + slurmtest.Node + `","--mem=300M"]}`)}
	p, err := d.Place(t.Context(), m, backend.PlaceRequest{
		Attempt: "a1", BootstrapToken: "the-token", TimeoutSeconds: 600, Coordinator: backend.Endpoint{Address: "/run/c.sock"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, id, _ := strings.Cut(p.ID, "/")
	t.Cleanup(func() { _ = (&slurm.Scheduler{}).Cancel(context.WithoutCancel(t.Context()), id) })
	job := slurmtest.Scontrol(t, "--oneliner", "show", "job", id)
	for _, want := range []string{" Comment=meridian-live ", " ReqNodeList=" + slurmtest.Node + " ", " MinMemoryNode=300M ", " Partition=short "} {
		if !strings.Contains(job, want) {
			t.Errorf("the job lacks%s: %s", want, job)
		}
	}
}

// TestLiveCPUsPerTask checks a member's cpus-per-task with make
// test-slurm's cluster, whose one node, n1, has two CPUs, and so no job of
// more than one node: four CPUs a task is resources_exceed_member of cpu,
// as n1 says its CPUs, and two runs now, its job given CPUs/Task=2, as
// scontrol shows it, on the short partition, whose time limit it exceeds,
// so that it pends. And that Slurm asks a node for --ntasks-per-node's
// tasks, though --ntasks is fewer (MinCPUsNode), as Probe counts them.
func TestLiveCPUsPerTask(t *testing.T) {
	slurmtest.Required(t)
	slurmtest.CancelJobs(t)
	d := liveDriver(t)
	fit, err := d.Probe(t.Context(), liveMember(`,"cpus-per-task":4`), backend.Demand{TimeoutSeconds: 60})
	if err != nil {
		t.Fatal(err)
	}
	if fit.Problem == nil {
		t.Fatalf("four CPUs a task on a node of two: %+v", fit)
	}
	if got := kindtest.Want(t, fit.Problem, problems.ResourcesExceedMember); got.Params["resource"] != "cpu" || got.Params["asks"] != int64(4000) || got.Params["offers"] != int64(2000) {
		t.Errorf("four CPUs a task: %v", got.Params)
	}
	if fit, err := liveDriver(t).Probe(t.Context(), liveMember(`,"cpus-per-task":2`), backend.Demand{TimeoutSeconds: 60}); err != nil || fit.Problem != nil || fit.Availability != backend.StartsNow {
		t.Errorf("two CPUs a task on the idle node: %+v, %v", fit, err)
	}
	m := &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"partition":"short","cpus-per-task":2}`)}
	p, err := d.Place(t.Context(), m, backend.PlaceRequest{
		Attempt: "a1", BootstrapToken: "the-token", TimeoutSeconds: 600, Coordinator: backend.Endpoint{Address: "/run/c.sock"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, id, _ := strings.Cut(p.ID, "/")
	t.Cleanup(func() { _ = (&slurm.Scheduler{}).Cancel(context.WithoutCancel(t.Context()), id) })
	if job := slurmtest.Scontrol(t, "--oneliner", "show", "job", id); !strings.Contains(job, " CPUs/Task=2 ") {
		t.Errorf("the job's CPUs of a task: %s", job)
	}

	// Slurm asks a node for --ntasks-per-node's tasks, though --ntasks is
	// fewer, but of a job of one task: four CPUs of a node of two, which
	// Probe refuses, and one.
	tasks := `,"cpus-per-task":1,"directives":["--ntasks=2","--ntasks-per-node=4"]`
	fit, err = liveDriver(t).Probe(t.Context(), liveMember(tasks), backend.Demand{TimeoutSeconds: 60})
	if err != nil || fit.Problem == nil {
		t.Fatalf("four tasks of a node of two CPUs: %+v, %v", fit, err)
	}
	if got := kindtest.Want(t, fit.Problem, problems.ResourcesExceedMember); got.Params["asks"] != int64(4000) {
		t.Errorf("four tasks of a node of two CPUs: %v", got.Params)
	}
	if fit, err := liveDriver(t).Probe(t.Context(), liveMember(`,"cpus-per-task":1,"directives":["--ntasks=1","--ntasks-per-node=4"]`), backend.Demand{TimeoutSeconds: 60}); err != nil || fit.Problem != nil {
		t.Errorf("one task of four a node: %+v, %v", fit, err)
	}
	m = &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"partition":"short"` + tasks + `}`)}
	p, err = d.Place(t.Context(), m, backend.PlaceRequest{
		Attempt: "a2", BootstrapToken: "the-token", TimeoutSeconds: 600, Coordinator: backend.Endpoint{Address: "/run/c.sock"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, id, _ = strings.Cut(p.ID, "/")
	t.Cleanup(func() { _ = (&slurm.Scheduler{}).Cancel(context.WithoutCancel(t.Context()), id) })
	if job := slurmtest.Scontrol(t, "--oneliner", "show", "job", id); !strings.Contains(job, " MinCPUsNode=4 ") || !strings.Contains(job, " NumTasks=2 ") {
		t.Errorf("Slurm's CPUs of a node of the job of --ntasks=2 --ntasks-per-node=4: %s", job)
	}
}

// TestLiveProbeUnavailable checks Probe of a job whose node can't take it
// now, but will: drained, or in a reservation of another user's. sbatch
// --test-only refuses such a job, as it refuses one no node could ever
// run (testdata's 22–25), and real sbatch takes it, and holds it: so the
// member would queue it, and isn't left out, and Place submits the job,
// which pends.
func TestLiveProbeUnavailable(t *testing.T) {
	slurmtest.Required(t)
	demand := backend.Demand{Resources: backend.Resources{MilliCPU: 1000}, TimeoutSeconds: 60}
	for _, tc := range []struct {
		name         string
		make, remove []string
	}{
		{"drained", []string{"update", "NodeName=" + slurmtest.Node, "State=DRAIN", "Reason=test"}, nil},
		{"reserved", []string{"create", "reservation", "ReservationName=meridian-test", "StartTime=now", "Duration=10", "Nodes=" + slurmtest.Node, "Users=root"}, []string{"delete", "ReservationName=meridian-test"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(func() {
				if tc.remove != nil {
					slurmtest.Scontrol(t, tc.remove...)
				}
				slurmtest.Resume(t)
			})
			// The jobs go first, before the node takes them.
			slurmtest.CancelJobs(t)
			slurmtest.Scontrol(t, tc.make...)
			d := liveDriver(t)
			fit, err := d.Probe(t.Context(), liveMember(""), demand)
			if err != nil || fit.Problem != nil || fit.Availability != backend.WouldQueue {
				t.Fatalf("Probe: %+v, %v", fit, err)
			}
			p, err := d.Place(t.Context(), liveMember(""), backend.PlaceRequest{
				Attempt: "a1", BootstrapToken: "the-token", TimeoutSeconds: 60, Resources: demand.Resources, Coordinator: backend.Endpoint{Address: "/run/c.sock"},
			})
			if err != nil {
				t.Fatal(err)
			}
			_, id, _ := strings.Cut(p.ID, "/")
			slurmtest.WaitState(t, id, time.Minute, "PENDING")
			time.Sleep(3 * time.Second) //nolint:forbidigo // time for the job to be started, were it to be
			if state, reason := slurmtest.State(t, id); state != "PENDING" {
				t.Errorf("the job is %s (%s)", state, reason)
			}
		})
	}
}
