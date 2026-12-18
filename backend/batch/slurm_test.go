//go:build unix

package batch_test

import (
	"crypto/rand"
	"encoding/json/jsontext"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/backend/slurm"
	"github.com/parallelworks/meridian/internal/kindtest"
	"github.com/parallelworks/meridian/internal/schedtest"
	"github.com/parallelworks/meridian/problems"
)

func TestMain(m *testing.M) {
	schedtest.Main()
	os.Exit(m.Run())
}

// A clock is a driver's clock, which a test moves.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

var member = &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"partition":"debug"}`)}

// slurmDriver returns a driver of a fake Slurm cluster that holds every job
// it is given, and the cluster, as opts set it up.
func slurmDriver(t *testing.T, opts ...func(*schedtest.State)) (*batch.Driver, *schedtest.Cluster, *clock) {
	t.Helper()
	c := schedtest.New(t, append([]func(*schedtest.State){func(s *schedtest.State) { s.Hold = true }}, opts...)...)
	key := make([]byte, batch.MinKeyLen)
	_, _ = rand.Read(key)
	d := &batch.Driver{
		Scheduler: &slurm.Scheduler{Environ: c.Env(nil)}, Dir: filepath.Join(t.TempDir(), "batch"), Key: key,
		Binary:  func() (string, string, error) { return "/bin/false", "sha256:00", nil },
		Environ: c.Env(nil),
	}
	cl := &clock{t: time.Now()}
	batch.SetClock(d, cl.now)
	batch.SetInterfaces(d, func() ([]netip.Prefix, error) { return []netip.Prefix{netip.MustParsePrefix("10.9.0.5/16")}, nil })
	return d, c, cl
}

// TestSlurmMemberKeys checks that slurm members whose relay ports differ,
// as Slurm's settings read them, have listeners of their own, and those
// whose other settings alone differ share one.
func TestSlurmMemberKeys(t *testing.T) {
	t.Parallel()
	d, _, _ := slurmDriver(t)
	key := func(settings string) string {
		t.Helper()
		k, err := d.MemberKey(&backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(settings)})
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	a, b := key(`{"partition":"debug"}`), key(`{"partition":"debug","account":"x"}`)
	c, e := key(`{"relay":{"ports":"60001-60100"}}`), key(`{"relay":{"ports":"60001-60200"}}`)
	if a != b || a == c || c == e {
		t.Errorf("the keys are %s and %s alike, and %s and %s", a, b, c, e)
	}
}

// TestSlurmCheck checks each row of the design's table of what Slurm and
// the records say, for every Slurm state, as Slurm names them.
func TestSlurmCheck(t *testing.T) {
	t.Parallel()
	dead := func(end backend.End) backend.Status { return backend.Status{State: backend.Dead, End: end} }
	for _, tc := range []struct {
		state, reason string
		want          backend.Status
	}{
		{"PENDING", "Priority", backend.Status{State: backend.Queued}},
		{"CONFIGURING", "None", backend.Status{State: backend.Queued}},
		{"REQUEUE_HOLD", "None", backend.Status{State: backend.Queued}},
		{"RESV_DEL_HOLD", "None", backend.Status{State: backend.Queued}},
		{"RUNNING", "None", backend.Status{State: backend.Running}},
		{"COMPLETING", "None", backend.Status{State: backend.Running}},
		{"SUSPENDED", "None", backend.Status{State: backend.Running}},
		{"STAGE_OUT", "None", backend.Status{State: backend.Running}},
		{"SIGNALING", "None", backend.Status{State: backend.Running}},
		{"RESIZING", "None", backend.Status{State: backend.Running}},
		{"COMPLETED", "None", dead(backend.EndExited)},
		{"FAILED", "NonZeroExitCode", dead(backend.EndExited)},
		{"SPECIAL_EXIT", "None", dead(backend.EndExited)},
		{"TIMEOUT", "TimeLimit", dead(backend.EndTimedOut)},
		{"DEADLINE", "None", dead(backend.EndTimedOut)},
		{"OUT_OF_MEMORY", "OutOfMemory", dead(backend.EndOutOfMemory)},
		{"NODE_FAIL", "None", dead(backend.EndNodeFailed)},
		{"BOOT_FAIL", "None", dead(backend.EndNodeFailed)},
		{"PREEMPTED", "None", dead(backend.EndPreempted)},
		{"CANCELLED", "None", dead(backend.EndExited)},
	} {
		t.Run(tc.state, func(t *testing.T) {
			t.Parallel()
			d, c, _ := slurmDriver(t)
			p, err := d.Place(t.Context(), member, backend.PlaceRequest{Attempt: "a1", BootstrapToken: "t"})
			if err != nil {
				t.Fatal(err)
			}
			sub := filepath.Join(d.Dir, "a1", "1")
			// The exit record of a job that ran meridian batch.
			if err := batch.WriteRecord(sub, batch.StartedFile, &batch.Started{Job: "2", Start: time.Now()}); err != nil {
				t.Fatal(err)
			}
			if err := batch.WriteRecord(sub, batch.ExitFile, &batch.Exit{At: time.Now()}); err != nil {
				t.Fatal(err)
			}
			c.SetJob(t, 2, func(j *schedtest.Job) {
				j.State, j.Reason = tc.state, tc.reason
				if !slices.Contains([]string{"PENDING", "CONFIGURING", "REQUEUE_HOLD", "RESV_DEL_HOLD"}, tc.state) {
					j.Start = time.Now()
				}
				if tc.want.State == backend.Dead {
					j.End = time.Now()
				}
			})
			if st, err := d.Check(t.Context(), member, p); err != nil || st != tc.want {
				t.Errorf("a job %s: %+v, %v, want %+v", tc.state, st, err, tc.want)
			}
		})
	}
}

// TestSlurmGone checks the rows of jobs that squeue no longer lists, once
// MinJobAge has passed: those accounting knows, where the cluster keeps
// it; those whose records say how they ended; and those whose records
// don't, once NFS has had two minutes to show them.
func TestSlurmGone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		accounting bool
		records    func(t *testing.T, sub string)
		want       backend.Status
		problem    *problems.Kind
	}{
		{
			name: "accounting", accounting: true,
			want: backend.Status{State: backend.Dead, End: backend.EndNodeFailed},
		},
		{
			name: "started only",
			records: func(t *testing.T, sub string) {
				t.Helper()
				if err := batch.WriteRecord(sub, batch.StartedFile, &batch.Started{Job: "2", Start: time.Now()}); err != nil {
					t.Fatal(err)
				}
			},
			want: backend.Status{State: backend.Dead}, problem: problems.SchedulerJobVanished,
		},
		{name: "no records", want: backend.Status{State: backend.Dead}, problem: problems.SchedulerWorkerNotStarted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d, c, cl := slurmDriver(t, func(s *schedtest.State) { s.MinJobAge, s.Accounting = 0, tc.accounting })
			p, err := d.Place(t.Context(), member, backend.PlaceRequest{Attempt: "a1", BootstrapToken: "t"})
			if err != nil {
				t.Fatal(err)
			}
			if tc.records != nil {
				tc.records(t, filepath.Join(d.Dir, "a1", "1"))
			}
			c.SetJob(t, 2, func(j *schedtest.Job) {
				j.State, j.Start, j.End = "NODE_FAIL", time.Now(), time.Now().Add(-time.Second)
			})
			st, err := d.Check(t.Context(), member, p)
			if !tc.accounting {
				if st.State != backend.Unknown || err == nil {
					t.Fatalf("within the grace: %+v, %v", st, err)
				}
				cl.advance(batch.Grace)
				st, err = d.Check(t.Context(), member, p)
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.problem != nil {
				kindtest.Want(t, st.Problem, tc.problem)
				st.Problem = nil
			}
			if st != tc.want {
				t.Errorf("%+v, want %+v", st, tc.want)
			}
		})
	}
}

// TestSlurmCannotStart checks that a job pending for a partition's time
// limit, as a cluster that doesn't refuse it holds it, is cancelled once
// it has been so for two minutes, and fails before its first step.
func TestSlurmCannotStart(t *testing.T) {
	t.Parallel()
	d, c, cl := slurmDriver(t, func(s *schedtest.State) {
		s.Hold = false
		s.Partitions[0].MaxTime = "00:10:00"
	})
	p, err := d.Place(t.Context(), member, backend.PlaceRequest{Attempt: "a1", BootstrapToken: "t", TimeoutSeconds: 3600})
	if err != nil {
		t.Fatal(err)
	}
	if st, err := d.Check(t.Context(), member, p); err != nil || st.State != backend.Queued {
		t.Fatalf("first: %+v, %v", st, err)
	}
	cl.advance(batch.Stuck)
	batch.Refresh(d)
	st, err := d.Check(t.Context(), member, p)
	if err != nil || st.State != backend.Dead {
		t.Fatalf("after two minutes: %+v, %v", st, err)
	}
	if got := kindtest.Want(t, st.Problem, problems.SchedulerJobCannotStart); got.Params["reason"] != "PartitionTimeLimit" || got.Params["id"] != "2" {
		t.Errorf("params %v", got.Params)
	}
	if j := c.Job(t, 2); j.State != "CANCELLED" {
		t.Errorf("the job is %s", j.State)
	}
	if got := c.Calls(t, "scancel"); len(got) != 1 || !slices.Equal(got[0], []string{"2"}) {
		t.Errorf("scancel was called with %q", got)
	}
}

// TestSlurmCancelForget checks that Cancel withdraws a job, and its token
// goes, and that Forget, once the job has ended, removes its submissions.
func TestSlurmCancelForget(t *testing.T) {
	t.Parallel()
	d, c, _ := slurmDriver(t)
	p, err := d.Place(t.Context(), member, backend.PlaceRequest{Attempt: "a1", BootstrapToken: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Forget(t.Context(), member, p); err == nil {
		t.Error("Forget of a queued job")
	}
	if err := d.Cancel(t.Context(), member, p); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(d.Dir, "a1", "1", batch.TokenFile)); err == nil {
		t.Error("the token is there after Cancel")
	}
	batch.Refresh(d)
	if st, err := d.Check(t.Context(), member, p); err != nil || st != (backend.Status{State: backend.Dead, End: backend.EndWithdrawn}) {
		t.Errorf("the cancelled job: %+v, %v", st, err)
	}
	if err := d.Forget(t.Context(), member, p); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(d.Dir, "a1")); err == nil {
		t.Error("the attempt's submissions are there after Forget")
	}
	if j := c.Job(t, 2); j.State != "CANCELLED" {
		t.Errorf("the job is %s", j.State)
	}
}

// TestSlurmPoll checks that the snapshot asks squeue about every job
// watched in chunks of 500, in one call each.
func TestSlurmPoll(t *testing.T) {
	t.Parallel()
	d, c, _ := slurmDriver(t)
	var p backend.Placement
	for i := range 3 {
		var err error
		if p, err = d.Place(t.Context(), member, backend.PlaceRequest{Attempt: "a" + strconv.Itoa(i), BootstrapToken: "t"}); err != nil {
			t.Fatal(err)
		}
	}
	for range 5 {
		if st, err := d.Check(t.Context(), member, p); err != nil || st.State != backend.Queued {
			t.Fatalf("%+v, %v", st, err)
		}
	}
	if got := c.Calls(t, "squeue"); len(got) != 1 || !slices.Equal(got[0], []string{"--noheader", "--states=all", "--jobs=2,3,4", "--format=%i|%T|%r"}) {
		t.Errorf("squeue was called with %q", got)
	}
}

// TestSlurmRunaway checks that a job accounting still has as running,
// which the queue no longer lists, as a controller that stopped leaves, is
// taken for gone: its records decide, once NFS has had two minutes.
func TestSlurmRunaway(t *testing.T) {
	t.Parallel()
	d, c, cl := slurmDriver(t, func(s *schedtest.State) { s.Accounting = true })
	p, err := d.Place(t.Context(), member, backend.PlaceRequest{Attempt: "a1", BootstrapToken: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if err := batch.WriteRecord(filepath.Join(d.Dir, "a1", "1"), batch.StartedFile, &batch.Started{Job: "2", Start: time.Now()}); err != nil {
		t.Fatal(err)
	}
	c.SetJob(t, 2, func(j *schedtest.Job) { j.State, j.Start, j.Runaway = "RUNNING", time.Now(), true })
	if st, err := d.Check(t.Context(), member, p); st.State != backend.Unknown || err == nil {
		t.Fatalf("within the grace: %+v, %v", st, err)
	}
	cl.advance(batch.Grace)
	st, err := d.Check(t.Context(), member, p)
	if err != nil {
		t.Fatal(err)
	}
	kindtest.Want(t, st.Problem, problems.SchedulerJobVanished)
}

// TestSlurmDirectives checks a member's directives: each refused at Probe
// and Place, as its settings are, where sbatch would read it otherwise
// than as an option a member gives; one that sets a resource a job's
// resources: declares, scheduler_directive_conflict at Probe and at Place,
// of the first such directive, and none for a job that doesn't declare
// it; and those that pass reach sbatch before the driver's own options.
func TestSlurmDirectives(t *testing.T) {
	t.Parallel()
	d, c, _ := slurmDriver(t)
	refused := &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"partition":"debug","directives":["--output=/tmp/x"]}`)}
	fit, err := d.Probe(t.Context(), refused, backend.Demand{})
	if err != nil {
		t.Fatal(err)
	}
	if got := kindtest.Want(t, fit.Problem, problems.SchedulerDirectiveRefused); got.Params["option"] != "--output" || got.Params["reason"] != "meridian" {
		t.Errorf("the refused directive's params are %v", got.Params)
	}
	_, err = d.Place(t.Context(), refused, backend.PlaceRequest{Attempt: "a0", BootstrapToken: "t"})
	kindtest.Want(t, err, problems.SchedulerDirectiveRefused)

	c.Update(t, func(s *schedtest.State) {
		s.Partitions[0].Nodes = []schedtest.Node{{Name: "n1", CPUs: "2", Memory: "4000", Gres: "gpu:4"}}
	})
	m := &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"partition":"debug","directives":["-C a100","--mem=64G","--gres=gpu:2 -c2"]}`)}
	for _, tc := range []struct {
		asks      backend.Resources
		directive string
		resource  string
	}{
		{backend.Resources{Memory: 1 << 30}, "--mem=64G", "memory"},
		{backend.Resources{GPU: 1}, "--gres=gpu:2 -c2", "gpu"},
		{backend.Resources{MilliCPU: 1000}, "--gres=gpu:2 -c2", "cpu"},
		{backend.Resources{MilliCPU: 1000, Memory: 1 << 30}, "--mem=64G", "memory"},
	} {
		fit, err := d.Probe(t.Context(), m, backend.Demand{Resources: tc.asks})
		if err != nil {
			t.Fatal(err)
		}
		if got := kindtest.Want(t, fit.Problem, problems.SchedulerDirectiveConflict); got.Params["directive"] != tc.directive || got.Params["resource"] != tc.resource || got.Params["member"] != "m" {
			t.Errorf("%+v: params %v", tc.asks, got.Params)
		}
		_, err = d.Place(t.Context(), m, backend.PlaceRequest{Attempt: "a0", BootstrapToken: "t", Resources: tc.asks})
		kindtest.Want(t, err, problems.SchedulerDirectiveConflict)
	}
	// sbatch --version, as Info asks it, and --test-only, as Probe asks
	// it, and no job.
	submitted := func() [][]string {
		return slices.DeleteFunc(c.Calls(t, "sbatch"), func(args []string) bool { return args[0] == "--version" || args[0] == "--test-only" })
	}
	if got := submitted(); len(got) != 0 {
		t.Errorf("sbatch submitted %q", got)
	}
	fit, err = d.Probe(t.Context(), m, backend.Demand{})
	if err != nil || fit.Problem != nil {
		t.Fatalf("a job that declares none of the resources: %+v, %v", fit, err)
	}
	if _, err := d.Place(t.Context(), m, backend.PlaceRequest{Attempt: "a1", BootstrapToken: "t"}); err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(d.Dir, "a1", "1")
	want := []string{
		"--parsable", "--no-requeue", "--export=ALL", "--job-name=meridian-a1-1", "--output=" + sub + "/out", "--chdir=" + sub,
		"--constraint=a100", "--mem=64G", "--gres=gpu:2", "--cpus-per-task=2", "--partition=debug",
	}
	if got := submitted(); len(got) != 1 || !slices.Equal(got[0], want) {
		t.Errorf("sbatch's arguments are %q, want %q", got, want)
	}
}

// TestSlurmCPUsPerTask checks a member's cpus-per-task: a member whose
// nodes can't hold it, times the tasks a node runs, is
// resources_exceed_member of cpu, rather than left to sbatch; a job whose
// resources: declare cpu, which it would set too, is
// scheduler_setting_conflict at Probe, before sbatch is asked anything of
// it, and at Place; one that declares only its memory runs, and sbatch gets the
// setting with the other settings, after the directives.
func TestSlurmCPUsPerTask(t *testing.T) {
	t.Parallel()
	d, c, _ := slurmDriver(t)
	// The cluster's node has 2 CPUs.
	m := &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"partition":"debug","cpus-per-task":1,"directives":["--ntasks=2"]}`)}
	// asked is what sbatch was asked but its version.
	asked := func() [][]string {
		return slices.DeleteFunc(c.Calls(t, "sbatch"), func(args []string) bool { return args[0] == "--version" })
	}
	cpu := backend.Resources{MilliCPU: 1000}
	// The directive sets the job's tasks, and so its cpu, which is said first.
	fit, err := d.Probe(t.Context(), m, backend.Demand{Resources: cpu})
	if err != nil {
		t.Fatal(err)
	}
	kindtest.Want(t, fit.Problem, problems.SchedulerDirectiveConflict)
	m.Settings = jsontext.Value(`{"partition":"debug","cpus-per-task":2}`)
	fit, err = d.Probe(t.Context(), m, backend.Demand{Resources: cpu})
	if err != nil || fit.Problem == nil {
		t.Fatalf("a job that declares cpu on a member that sets cpus-per-task: %+v, %v", fit, err)
	}
	if got := kindtest.Want(t, fit.Problem, problems.SchedulerSettingConflict); got.Params["key"] != "cpus-per-task" || got.Params["resource"] != "cpu" || got.Params["member"] != "m" {
		t.Errorf("the problem's params are %v", got.Params)
	}
	_, err = d.Place(t.Context(), m, backend.PlaceRequest{Attempt: "a0", BootstrapToken: "t", Resources: cpu})
	kindtest.Want(t, err, problems.SchedulerSettingConflict)
	if got := asked(); len(got) != 0 {
		t.Errorf("sbatch was asked %q", got)
	}
	memory := backend.Resources{Memory: 1 << 30}
	fit, err = d.Probe(t.Context(), m, backend.Demand{Resources: memory})
	if err != nil || fit.Problem != nil {
		t.Fatalf("a job that declares its memory alone: %+v, %v", fit, err)
	}
	if _, err := d.Place(t.Context(), m, backend.PlaceRequest{Attempt: "a1", BootstrapToken: "t", Resources: memory}); err != nil {
		t.Fatal(err)
	}
	got := asked()
	if len(got) != 2 || !slices.Contains(got[1], "--cpus-per-task=2") || slices.ContainsFunc(got[1], func(a string) bool { return strings.HasPrefix(a, "--ntasks") }) {
		t.Errorf("sbatch was asked %q", got)
	}
	if i := slices.Index(got[1], "--cpus-per-task=2"); i < 0 || got[1][i-1] != "--partition=debug" || got[1][i+1] != "--mem=1024M" {
		t.Errorf("sbatch's arguments are %q", got[1])
	}

	// A job that declares cpu, on a member whose cpus-per-task no node
	// holds, conflicts with it, rather than asking what it doesn't.
	m.Settings = jsontext.Value(`{"partition":"debug","cpus-per-task":64}`)
	if fit, err := d.Probe(t.Context(), m, backend.Demand{Resources: cpu}); err != nil || fit.Problem == nil {
		t.Errorf("a job of cpu on a member of 64 CPUs a task: %+v, %v", fit, err)
	} else {
		kindtest.Want(t, fit.Problem, problems.SchedulerSettingConflict)
	}

	// A node holds cpus-per-task times the tasks it runs, of a job that
	// declares nothing: one, or --ntasks-per-node, or --ntasks over the
	// member's nodes, rounded up; but one of --ntasks without nodes, which
	// Slurm can spread over as many nodes as it takes.
	for settings, asks := range map[string]int64{
		`{"cpus-per-task":4}`: 4000,
		`{"cpus-per-task":1,"nodes":2,"directives":["--ntasks=5"]}`: 3000,
		`{"cpus-per-task":1,"directives":["--ntasks-per-node=3"]}`:  3000,
		`{"cpus-per-task":2,"nodes":1,"directives":["--ntasks=2"]}`: 4000,
		`{"cpus-per-task":2,"directives":["--ntasks=2"]}`:           0,
		`{"cpus-per-task":1,"nodes":2,"directives":["--ntasks=4"]}`: 0,
		`{"cpus-per-task":1,"nodes":4,"directives":["--ntasks=3"]}`: 0,
		`{"cpus-per-task":2,"nodes":2,"directives":["--ntasks=2"]}`: 0,
	} {
		m.Settings = jsontext.Value(`{"partition":"debug",` + settings[1:])
		fit, err := d.Probe(t.Context(), m, backend.Demand{})
		if err != nil {
			t.Fatal(err)
		}
		if asks == 0 {
			if fit.Problem != nil {
				t.Errorf("%s: %v", settings, fit.Problem)
			}
			continue
		}
		if fit.Problem == nil {
			t.Errorf("%s: no problem, want the job's %d of CPU", settings, asks)
			continue
		}
		if got := kindtest.Want(t, fit.Problem, problems.ResourcesExceedMember); got.Params["resource"] != "cpu" || got.Params["asks"] != asks || got.Params["offers"] != int64(2000) {
			t.Errorf("%s: params %v, want the job's %d of CPU", settings, got.Params, asks)
		}
	}
}

// TestSlurmProbe checks Probe on a Slurm cluster: it asks sbatch
// --test-only, with the options Place would give the job, but in the
// driver's directory, and says the job starts now, as the cluster
// estimates, or would queue, once its estimate is past; asks again only
// once the estimate is 30 seconds old; leaves out a member whose job
// sbatch refuses, with what it said (testdata's 18h), and one whose job
// asks for more than its partition's nodes have, as sinfo says them.
func TestSlurmProbe(t *testing.T) {
	t.Parallel()
	d, c, cl := slurmDriver(t)
	demand := backend.Demand{Resources: backend.Resources{MilliCPU: 2000}, TimeoutSeconds: 600}
	for range 2 {
		fit, err := d.Probe(t.Context(), member, demand)
		if err != nil || fit.Problem != nil || fit.Availability != backend.StartsNow {
			t.Fatalf("an idle cluster: %+v, %v", fit, err)
		}
	}
	want := []string{
		"--test-only", "--parsable", "--no-requeue", "--export=ALL", "--job-name=meridian-estimate", "--output=" + d.Dir + "/out", "--chdir=" + d.Dir,
		"--partition=debug", "--time=15", "--ntasks-per-node=1", "--cpus-per-task=2",
	}
	estimates := func() [][]string {
		return slices.DeleteFunc(c.Calls(t, "sbatch"), func(args []string) bool { return args[0] != "--test-only" })
	}
	if got := estimates(); len(got) != 1 || !slices.Equal(got[0], want) {
		t.Errorf("sbatch --test-only's arguments are %q, want %q", got, want)
	}
	if got := c.TimeFormats(t, "sbatch"); !slices.Contains(got, "%s") {
		t.Errorf("sbatch ran with SLURM_TIME_FORMAT %q", got)
	}
	c.Update(t, func(s *schedtest.State) { s.TestOnly.Start = time.Now().Add(time.Hour) })
	cl.advance(30 * time.Second)
	if fit, err := d.Probe(t.Context(), member, demand); err != nil || fit.Availability != backend.WouldQueue {
		t.Errorf("a busy cluster: %+v, %v", fit, err)
	}
	if got := estimates(); len(got) != 2 {
		t.Errorf("sbatch --test-only was asked %d times", len(got))
	}
	refused, err := os.ReadFile("../slurm/testdata/24.11.5/18h-test-only-constraint.stderr")
	if err != nil {
		t.Fatal(err)
	}
	c.Update(t, func(s *schedtest.State) { s.TestOnly = schedtest.TestOnly{Stderr: string(refused), Exit: 1} })
	cl.advance(30 * time.Second)
	fit, err := d.Probe(t.Context(), member, demand)
	if err != nil {
		t.Fatal(err)
	}
	if got := kindtest.Want(t, fit.Problem, problems.SchedulerRejected); got.Params["reason"] != "Invalid feature specification" {
		t.Errorf("params %v", got.Params)
	}
	// A job of a drained node, which real sbatch takes, would queue
	// (testdata's 22a and 22b), and the member isn't left out.
	drained, err := os.ReadFile("../slurm/testdata/23.11.4/22a-test-only.stderr")
	if err != nil {
		t.Fatal(err)
	}
	c.Update(t, func(s *schedtest.State) { s.TestOnly = schedtest.TestOnly{Stderr: string(drained), Exit: 1} })
	cl.advance(30 * time.Second)
	if fit, err := d.Probe(t.Context(), member, demand); err != nil || fit.Problem != nil || fit.Availability != backend.WouldQueue {
		t.Errorf("a drained node: %+v, %v", fit, err)
	}
	// n1, of 2 CPUs and 4000 megabytes, the fake's.
	fit, err = d.Probe(t.Context(), member, backend.Demand{Resources: backend.Resources{MilliCPU: 3000}})
	if err != nil {
		t.Fatal(err)
	}
	if got := kindtest.Want(t, fit.Problem, problems.ResourcesExceedMember); got.Params["offers"] != int64(2000) {
		t.Errorf("params %v", got.Params)
	}
	nodes := 0
	for _, args := range c.Calls(t, "scontrol") {
		if slices.Equal(args, []string{"--all", "--oneliner", "show", "node", "n1"}) {
			nodes++
		}
	}
	if nodes != 1 {
		t.Errorf("scontrol show node was asked %d times", nodes)
	}
	// A job fits a node that has all it asks, but for what the node keeps
	// for the system, where the cluster gives jobs memory, as the fake's
	// does.
	d, _, _ = slurmDriver(t, func(s *schedtest.State) {
		s.Partitions[0].Nodes = []schedtest.Node{
			{Name: "n1", CPUs: "8", CPUEfctv: "6", Memory: "1000"},
			{Name: "n2", CPUs: "2", Memory: "64000", MemSpecLimit: "4000"},
		}
	})
	for _, tc := range []struct {
		cr, part string
		asks     backend.Resources
		resource string
		offers   int64
	}{
		{asks: backend.Resources{MilliCPU: 6000, Memory: 1000 << 20}},
		{asks: backend.Resources{MilliCPU: 2000, Memory: 60000 << 20}},
		{asks: backend.Resources{MilliCPU: 7000}, resource: "cpu", offers: 6000},
		{asks: backend.Resources{Memory: 60001 << 20}, resource: "memory", offers: 60000 << 20},
		{asks: backend.Resources{MilliCPU: 3000, Memory: 2000 << 20}, resource: "cpu", offers: 2000},
		{cr: "CR_CPU", asks: backend.Resources{Memory: 64000 << 20}},
		{cr: "CR_CPU", asks: backend.Resources{Memory: 64001 << 20}, resource: "memory", offers: 64000 << 20},
		// A partition's own, which says otherwise than the cluster's, counts
		// only where the cluster's is of cores or sockets (testdata's 69,
		// 77, 79, 81).
		{cr: "CR_CORE_MEMORY", part: "CR_CORE", asks: backend.Resources{Memory: 64000 << 20}},
		{cr: "CR_CORE", part: "CR_CORE_MEMORY", asks: backend.Resources{Memory: 60001 << 20}, resource: "memory", offers: 60000 << 20},
		{cr: "CR_CORE,CR_ONE_TASK_PER_CORE", asks: backend.Resources{Memory: 64000 << 20}},
		{part: "CR_CORE", asks: backend.Resources{Memory: 60001 << 20}, resource: "memory", offers: 60000 << 20},
		{cr: "CR_CPU", part: "CR_CORE_MEMORY", asks: backend.Resources{Memory: 64000 << 20}},
	} {
		if tc.cr != "" || tc.part != "" {
			// Where it doesn't, as of CR_CPU, a node's memory kept for the
			// system isn't kept from its jobs (testdata's 63).
			d, _, _ = slurmDriver(t, func(s *schedtest.State) {
				s.SelectTypeParameters = tc.cr
				s.Partitions[0].SelectTypeParameters = tc.part
				s.Partitions[0].Nodes = []schedtest.Node{{Name: "n2", CPUs: "2", Memory: "64000", MemSpecLimit: "4000"}}
			})
		}
		fit, err := d.Probe(t.Context(), member, backend.Demand{Resources: tc.asks})
		switch {
		case err != nil:
			t.Fatal(err)
		case tc.resource == "" && fit.Problem != nil:
			t.Errorf("%+v: %v", tc.asks, fit.Problem)
		case tc.resource != "":
			if got := kindtest.Want(t, fit.Problem, problems.ResourcesExceedMember); got.Params["resource"] != tc.resource || got.Params["offers"] != tc.offers {
				t.Errorf("%+v: params %v", tc.asks, got.Params)
			}
		}
	}
}
