package batch

import (
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/internal/kindtest"
	"github.com/parallelworks/meridian/problems"
)

// A fakeScheduler is a Scheduler whose cluster a test sets, and which
// records what it was asked.
type fakeScheduler struct {
	mu    sync.Mutex
	info  Info
	parts map[string]Partition
	// queue and acct are what the queue and accounting list, by ID.
	queue, acct map[string]JobStatus
	// named are the IDs of the jobs of each name.
	named     map[string][]string
	submitted []*Job
	submitErr error
	cancelled []string
	// acctErr is Accounting's error, or nil.
	acctErr error
	// statuses and accounting are the IDs each call asked about.
	statuses, accounting [][]string
	// hold, if not nil, holds each Statuses until it is closed.
	hold chan struct{}
	// infoErr is what Info fails with, and infos how many times it was
	// asked; infoHold, if not nil, holds each Info until it is closed.
	infoErr  error
	infos    int
	infoHold chan struct{}
	// relay is every member's relay, or nil for none.
	relay *Relay
	// config is what Config says.
	config string
	// start is what Estimate says, an hour after newDriver's clock for
	// zero, or no estimate, the zero time, where noEstimate; and
	// estimateErr its error; estimated are the jobs it was asked of, and
	// estimateHold, if not nil, holds each Estimate until it is closed.
	start        time.Time
	noEstimate   bool
	estimateErr  error
	estimated    []*Job
	estimateHold chan struct{}
	// nodes are each partition's nodes, which Nodes says, and nodesAsked
	// the partitions it was asked of.
	nodes      map[string][]Node
	nodesAsked []string
}

func newFake() *fakeScheduler {
	return &fakeScheduler{
		info:  Info{Version: "23.11.4", Cluster: "test"},
		parts: map[string]Partition{"debug": {Name: "debug", State: "UP", Up: true, MaxSeconds: 3600, DefaultSeconds: 1200}},
		queue: map[string]JobStatus{}, acct: map[string]JobStatus{}, named: map[string][]string{},
	}
}

func (f *fakeScheduler) Name() string { return "fake" }

// WalltimeUnit is a minute, as Slurm's.
func (f *fakeScheduler) WalltimeUnit() int64 { return 60 }

// Config is the fake's config, "fake" for none.
func (f *fakeScheduler) Config() string {
	if f.config == "" {
		return "fake"
	}
	return f.config
}

// Settings takes partition, host and gpu-type, as text, walltime, as
// seconds, and network, a relay's, in CIDR notation.
func (f *fakeScheduler) Settings(member string, raw jsontext.Value) (*Settings, error) {
	var keys struct {
		Partition string `json:"partition"`
		Host      string `json:"host"`
		GPUType   string `json:"gpu-type"`
		Walltime  int64  `json:"walltime"`
		Network   string `json:"network"`
	}
	if len(raw) > 0 {
		if err := jsonv2.Unmarshal(raw, &keys, jsonv2.RejectUnknownMembers(true)); err != nil {
			return nil, problems.MemberSettingInvalid.Problem(problems.Params{"member": member, "key": "?", "reason": "unknown"})
		}
	}
	s := &Settings{Partition: keys.Partition, Host: keys.Host, GPUType: keys.GPUType, WalltimeSeconds: keys.Walltime}
	if f.relay != nil {
		s.Relay = *f.relay
	}
	if keys.Network != "" {
		s.Relay.Network = netip.MustParsePrefix(keys.Network)
	}
	return s, nil
}

func (f *fakeScheduler) Info(context.Context) (*Info, error) {
	f.mu.Lock()
	hold := f.infoHold
	f.mu.Unlock()
	if hold != nil {
		<-hold
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.infos++
	if f.infoErr != nil {
		return nil, f.infoErr
	}
	info := f.info
	return &info, nil
}

func (f *fakeScheduler) Partition(_ context.Context, name string) (Partition, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if name == "" {
		name = "debug"
	}
	p, ok := f.parts[name]
	return p, ok, nil
}

func (f *fakeScheduler) Estimate(_ context.Context, job *Job) (time.Time, error) {
	f.mu.Lock()
	hold := f.estimateHold
	f.estimated = append(f.estimated, job)
	f.mu.Unlock()
	if hold != nil {
		<-hold
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.estimateErr != nil {
		return time.Time{}, f.estimateErr
	}
	if f.noEstimate {
		return time.Time{}, nil
	}
	if f.start.IsZero() {
		return time.Unix(1_800_000_000, 0).Add(time.Hour), nil
	}
	return f.start, nil
}

func (f *fakeScheduler) Nodes(_ context.Context, p Partition) ([]Node, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nodesAsked = append(f.nodesAsked, p.Name)
	return f.nodes[p.Name], nil
}

func (f *fakeScheduler) Submit(_ context.Context, job *Job) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.submitErr != nil {
		return "", f.submitErr
	}
	f.submitted = append(f.submitted, job)
	id := strconv.Itoa(100 + len(f.submitted))
	f.queue[id] = JobStatus{State: backend.Queued, Reason: "Priority"}
	return id, nil
}

func (f *fakeScheduler) Statuses(_ context.Context, ids []string, _ bool) (map[string]JobStatus, error) {
	f.mu.Lock()
	f.statuses = append(f.statuses, slices.Clone(ids))
	hold := f.hold
	f.mu.Unlock()
	if hold != nil {
		<-hold
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]JobStatus{}
	for _, id := range ids {
		if st, ok := f.queue[id]; ok {
			out[id] = st
		}
	}
	return out, nil
}

func (f *fakeScheduler) Accounting(_ context.Context, ids []string) (map[string]JobStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.accounting = append(f.accounting, slices.Clone(ids))
	if f.acctErr != nil {
		return nil, f.acctErr
	}
	out := map[string]JobStatus{}
	for _, id := range ids {
		if st, ok := f.acct[id]; ok {
			out[id] = st
		}
	}
	return out, nil
}

func (f *fakeScheduler) Named(_ context.Context, names []string, _ bool) (map[string][]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string][]string{}
	for _, name := range names {
		if ids := f.named[name]; len(ids) > 0 {
			out[name] = ids
		}
	}
	return out, nil
}

func (f *fakeScheduler) Cancel(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelled = append(f.cancelled, id)
	f.queue[id] = JobStatus{State: backend.Dead, End: backend.EndExited, Cancelled: true}
	return nil
}

func (f *fakeScheduler) Allocation(context.Context, func(string) string) (Allocation, error) {
	return Allocation{}, nil
}

func (f *fakeScheduler) LimitEnd(context.Context, string) (time.Time, error) {
	return time.Time{}, nil
}

// set sets what the queue lists of the job id.
func (f *fakeScheduler) set(id string, st JobStatus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queue[id] = st
}

// calls returns how many times the queue was asked.
func (f *fakeScheduler) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.statuses)
}

// A fakeClock is the clock a driver counts grace by.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// testDigest is the digest of the binary the tests' drivers submit.
const testDigest = "sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// newDriver returns a driver of f's cluster, with its directory in a
// temporary one, a snapshot good until the test refreshes it, and a
// clock the test moves.
func newDriver(t *testing.T, f *fakeScheduler) (*Driver, *fakeClock) {
	t.Helper()
	key := make([]byte, MinKeyLen)
	_, _ = rand.Read(key)
	clock := &fakeClock{t: time.Unix(1_800_000_000, 0)}
	d := &Driver{
		Scheduler: f, Dir: filepath.Join(t.TempDir(), "batch"), Key: key,
		Binary:  func() (string, string, error) { return "/opt/meridian's/bin/meridian", testDigest, nil },
		Environ: []string{"PATH=/usr/bin", "GODEBUG=fips140=off", "MERIDIAN_STATE_DIR=/x", "SECRET=s", "HOME=/home/u"}, Withhold: []string{"SECRET"},
	}
	d.timing = defaultTiming
	d.timing.now = clock.now
	d.interfaces = func() ([]netip.Prefix, error) { return []netip.Prefix{netip.MustParsePrefix("10.9.0.5/16")}, nil }
	return d, clock
}

var testMember = &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"partition":"debug"}`)}

// place places the attempt, and returns its placement and its submission's
// directory.
func place(t *testing.T, d *Driver, attempt string) (backend.Placement, string) {
	t.Helper()
	p, err := d.Place(t.Context(), testMember, backend.PlaceRequest{
		Attempt: attempt, BootstrapToken: "token-" + attempt, TimeoutSeconds: 600, RunDir: "/runs/1",
		Coordinator: backend.Endpoint{Address: "/run/meridian.sock"},
	})
	if err != nil {
		t.Fatalf("Place(%s): %v", attempt, err)
	}
	return p, filepath.Join(d.Dir, attempt, "1")
}

// fresh has d's next check ask the scheduler again.
func fresh(d *Driver) {
	d.poll.mu.Lock()
	defer d.poll.mu.Unlock()
	d.poll.snap = snapshot{}
}

func TestPlace(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	p, sub := place(t, d, "a1")
	if !strings.HasPrefix(p.ID, "job:") || !strings.HasSuffix(p.ID, "/101") || p.WorkerDigest != testDigest || p.RunDir != "/runs/1" {
		t.Errorf("the placement is %+v", p)
	}
	job := f.submitted[0]
	if job.Name != "meridian-a1-1" || job.Dir != sub || job.WalltimeSeconds != 600+defaultMarginSeconds {
		t.Errorf("the job is %+v", job)
	}
	want := "#!/bin/sh\nexec '/opt/meridian'\\''s/bin/meridian' batch '" + sub + "'\n"
	if string(job.Script) != want {
		t.Errorf("the script is %q, want %q", job.Script, want)
	}
	if want := []string{"PATH=/usr/bin", "HOME=/home/u"}; !slices.Equal(job.Environ, want) {
		t.Errorf("the job's environment is %q, want %q", job.Environ, want)
	}
	for name, mode := range map[string]fs.FileMode{TokenFile: 0o600, SpecFile: 0o600, JobFile: 0o600, ".": fs.ModeDir | 0o700} {
		info, err := os.Lstat(filepath.Join(sub, name))
		if err != nil || info.Mode() != mode {
			t.Errorf("%s: %v, %v, want %v", name, info.Mode(), err, mode)
		}
	}
	if token, err := os.ReadFile(filepath.Join(sub, TokenFile)); err != nil || string(token) != "token-a1" {
		t.Errorf("the token's file holds %q, %v", token, err)
	}
	spec, err := ReadSpec(sub)
	if err != nil || spec.Attempt != "a1" || spec.Submission != 1 || spec.Coordinator.Address != "/run/meridian.sock" || spec.MarginSeconds != defaultMarginSeconds || spec.Digest != testDigest {
		t.Errorf("the spec is %+v, %v", spec, err)
	}
	if strings.Contains(string(job.Script), "token-a1") || slices.ContainsFunc(job.Environ, func(kv string) bool { return strings.Contains(kv, "token-a1") }) {
		t.Error("the token is in the job's script or its environment")
	}
}

func TestPlaceFailed(t *testing.T) {
	t.Parallel()
	t.Run("rejected", func(t *testing.T) {
		t.Parallel()
		f := newFake()
		f.submitErr = &Rejected{Said: "Invalid account or account/partition combination specified"}
		d, _ := newDriver(t, f)
		_, err := d.Place(t.Context(), testMember, backend.PlaceRequest{Attempt: "a1", BootstrapToken: "t"})
		got := kindtest.Want(t, err, problems.SchedulerRejected)
		if r, _ := errors.AsType[*Rejected](f.submitErr); got.Params["member"] != "m" || got.Params["reason"] != r.Said {
			t.Errorf("the problem's params are %v", got.Params)
		}
		// Nothing reads the token: the submission goes, and it with it.
		if _, err := os.Lstat(filepath.Join(d.Dir, "a1", "1")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the refused submission's directory: %v", err)
		}
	})
	t.Run("busy", func(t *testing.T) {
		t.Parallel()
		f := newFake()
		f.submitErr = errors.New("Socket timed out on send/recv operation")
		d, _ := newDriver(t, f)
		_, err := d.Place(t.Context(), testMember, backend.PlaceRequest{Attempt: "a1", BootstrapToken: "t"})
		if err == nil || problems.IsProblem(err) {
			t.Fatalf("Place with a busy scheduler: %v, want an error to try again", err)
		}
		// The scheduler may have the job: its token stays for it.
		if _, err := os.Lstat(filepath.Join(d.Dir, "a1", "1", TokenFile)); err != nil {
			t.Errorf("the token's file: %v", err)
		}
	})
}

func TestProbe(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		member backend.Member
		parts  map[string]Partition
		demand backend.Resources
		want   *problems.Kind
		fit    backend.Fit
	}{
		{
			name: "fits", member: *testMember,
			fit: backend.Fit{Availability: backend.WouldQueue, MaxWalltimeSeconds: 3600, MarginSeconds: 300, DefaultTimeoutSeconds: 900, WalltimeUnitSeconds: 60, Batch: true},
		},
		{
			name: "own limits", member: backend.Member{Name: "m", Settings: jsontext.Value(`{}`), MaxWalltimeSeconds: 1800, MarginSeconds: 60, DefaultTimeoutSeconds: 100},
			fit: backend.Fit{Availability: backend.WouldQueue, MaxWalltimeSeconds: 1800, MarginSeconds: 60, DefaultTimeoutSeconds: 100, WalltimeUnitSeconds: 60, Batch: true},
		},
		{
			// sbatch asks for whole minutes: 17, for 1000 seconds.
			name: "fixed walltime", member: backend.Member{Name: "m", Settings: jsontext.Value(`{"walltime":1000}`)},
			fit: backend.Fit{Availability: backend.WouldQueue, MaxWalltimeSeconds: 1020, MarginSeconds: 300, DefaultTimeoutSeconds: 700, WalltimeUnitSeconds: 60, Batch: true},
		},
		{
			name: "fixed walltime under its own", member: backend.Member{Name: "m", Settings: jsontext.Value(`{"walltime":1000}`), MaxWalltimeSeconds: 1800},
			fit: backend.Fit{Availability: backend.WouldQueue, MaxWalltimeSeconds: 1020, MarginSeconds: 300, DefaultTimeoutSeconds: 700, WalltimeUnitSeconds: 60, Batch: true},
		},
		{name: "unknown partition", member: backend.Member{Name: "m", Settings: jsontext.Value(`{"partition":"gpu"}`)}, want: problems.SchedulerPartitionUnknown},
		{
			name: "down", member: *testMember, want: problems.SchedulerPartitionDown,
			parts: map[string]Partition{"debug": {Name: "debug", State: "DRAIN"}},
		},
		{name: "no default", member: backend.Member{Name: "m"}, parts: map[string]Partition{}, want: problems.MemberSettingInvalid},
		{name: "longer than the partition", member: backend.Member{Name: "m", MaxWalltimeSeconds: 7200}, want: problems.MemberSettingInvalid},
		{name: "walltime longer", member: backend.Member{Name: "m", Settings: jsontext.Value(`{"walltime":7200}`)}, want: problems.MemberSettingInvalid},
		{name: "host", member: backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"host":"login1"}`)}, want: problems.BackendNotBuilt},
		{name: "container", member: backend.Member{Name: "m", Isolation: "apptainer"}, want: problems.IsolationNotBuilt},
		{name: "more than declared", member: backend.Member{Name: "m", Resources: backend.Resources{GPU: 1}}, demand: backend.Resources{GPU: 2}, want: problems.ResourcesExceedMember},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFake()
			if tc.parts != nil {
				f.parts = tc.parts
			}
			d, _ := newDriver(t, f)
			fit, err := d.Probe(t.Context(), &tc.member, backend.Demand{Resources: tc.demand})
			if err != nil {
				t.Fatal(err)
			}
			if tc.want != nil {
				kindtest.Want(t, fit.Problem, tc.want)
				return
			}
			if fit != tc.fit {
				t.Errorf("the fit is %+v, want %+v", fit, tc.fit)
			}
		})
	}
}

// TestProbeBatch checks that every Fit Probe gives says that the member
// is a batch scheduler's, a member's that can't run the job as well as
// one's that can, for a job that calls a workflow or not, and that Probe
// doesn't refuse a caller itself: the coordinator does (backend.Fit.Batch).
func TestProbeBatch(t *testing.T) {
	t.Parallel()
	for _, member := range []*backend.Member{testMember, {Name: "m", Settings: jsontext.Value(`{"partition":"gpu"}`)}} {
		for _, calls := range []bool{false, true} {
			d, _ := newDriver(t, newFake())
			fit, err := d.Probe(t.Context(), member, backend.Demand{CallsWorkflow: calls})
			if err != nil {
				t.Fatal(err)
			}
			if !fit.Batch || member == testMember && fit.Problem != nil {
				t.Errorf("the fit of %s for a caller, %v, is %+v", member.Settings, calls, fit)
			}
		}
	}
}

// writeRecords writes a submission's records for a test.
func writeRecords(t *testing.T, sub string, r records) {
	t.Helper()
	for name, v := range map[string]any{StartedFile: r.started, TermFile: r.term, ExitFile: r.exit, WithdrawnFile: r.withdrawn} {
		if !isNil(v) {
			if err := WriteRecord(sub, name, v); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func isNil(v any) bool {
	switch v := v.(type) {
	case *Started:
		return v == nil
	case *Term:
		return v == nil
	case *Exit:
		return v == nil
	case *Withdrawn:
		return v == nil
	}
	return true
}

// TestCheck checks each row of the design's table of what a scheduler and
// the records say, with the scheduler's states as a scheduler maps them.
func TestCheck(t *testing.T) {
	t.Parallel()
	start := time.Unix(1_800_000_000, 0)
	started := &Started{Job: "101", Node: "n1", Start: start, End: start.Add(time.Hour)}
	exited := &Exit{Status: 0, At: start.Add(time.Minute)}
	dead := func(end backend.End) backend.Status { return backend.Status{State: backend.Dead, End: end} }
	for _, tc := range []struct {
		name string
		// listed is what the queue lists, or nil for nothing.
		listed *JobStatus
		r      records
		want   backend.Status
		// problem is the kind of the Status's problem.
		problem *problems.Kind
	}{
		{name: "pending", listed: &JobStatus{State: backend.Queued, Reason: "Priority"}, want: backend.Status{State: backend.Queued}},
		{name: "running", listed: &JobStatus{State: backend.Running}, want: backend.Status{State: backend.Running}},
		{name: "completed", listed: &JobStatus{State: backend.Dead, End: backend.EndExited}, r: records{started: started, exit: exited}, want: dead(backend.EndExited)},
		{name: "timeout", listed: &JobStatus{State: backend.Dead, End: backend.EndTimedOut}, want: dead(backend.EndTimedOut)},
		{
			name: "signalled at the end", listed: &JobStatus{State: backend.Dead, End: backend.EndExited},
			r:    records{started: started, term: &Term{At: start.Add(time.Hour - time.Second), Signal: 15}, exit: &Exit{Status: 143, At: start.Add(time.Hour)}},
			want: dead(backend.EndTimedOut),
		},
		{name: "out of memory", listed: &JobStatus{State: backend.Dead, End: backend.EndOutOfMemory}, want: dead(backend.EndOutOfMemory)},
		{
			name: "killed for memory", listed: &JobStatus{State: backend.Dead, End: backend.EndExited},
			r:    records{started: started, exit: &Exit{Status: -1, Signal: 9, OOMKills: 1, At: start}},
			want: dead(backend.EndOutOfMemory),
		},
		{
			name: "a step killed for memory", listed: &JobStatus{State: backend.Dead, End: backend.EndExited},
			r:    records{started: started, exit: &Exit{Status: 0, OOMKills: 1, At: start}},
			want: dead(backend.EndExited),
		},
		{name: "node failed", listed: &JobStatus{State: backend.Dead, End: backend.EndNodeFailed}, want: dead(backend.EndNodeFailed)},
		{name: "preempted", listed: &JobStatus{State: backend.Dead, End: backend.EndPreempted}, want: dead(backend.EndPreempted)},
		{
			name: "withdrawn", listed: &JobStatus{State: backend.Dead, End: backend.EndExited, Cancelled: true},
			r: records{withdrawn: &Withdrawn{At: start}}, want: dead(backend.EndWithdrawn),
		},
		{name: "cancelled by someone", listed: &JobStatus{State: backend.Dead, End: backend.EndExited, Cancelled: true}, want: dead(backend.EndExited)},
		{name: "gone, ended", r: records{started: started, exit: exited}, want: dead(backend.EndExited)},
		{name: "gone, withdrawn", r: records{withdrawn: &Withdrawn{At: start}}, want: dead(backend.EndWithdrawn)},
		{name: "gone, started only", r: records{started: started}, want: backend.Status{State: backend.Dead}, problem: problems.SchedulerJobVanished},
		{
			name: "gone, signalled at the end", r: records{started: started, term: &Term{At: start.Add(time.Hour), Signal: 15}},
			want: dead(backend.EndTimedOut),
		},
		{name: "gone, no records", want: backend.Status{State: backend.Dead}, problem: problems.SchedulerWorkerNotStarted},
		{
			name: "exited, no records", listed: &JobStatus{State: backend.Dead, End: backend.EndExited},
			want: backend.Status{State: backend.Dead}, problem: problems.SchedulerWorkerNotStarted,
		},
		{
			name: "relay unreachable", listed: &JobStatus{State: backend.Dead, End: backend.EndExited},
			r: records{started: started, exit: &Exit{Status: 2, At: start, Problem: Record(problems.SchedulerRelayUnreachable.Problem(problems.Params{
				"node": "n1", "addresses": `"10.0.0.1:4000"`,
			}))}},
			want: backend.Status{State: backend.Dead}, problem: problems.SchedulerRelayUnreachable,
		},
		{
			name: "a code no release records", listed: &JobStatus{State: backend.Dead, End: backend.EndExited},
			r:    records{started: started, exit: &Exit{Status: 2, At: start, Problem: &Recorded{Code: "secret_variable_unset"}}},
			want: dead(backend.EndExited),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFake()
			d, clock := newDriver(t, f)
			p, sub := place(t, d, "a1")
			f.mu.Lock()
			delete(f.queue, "101")
			if tc.listed != nil {
				f.queue["101"] = *tc.listed
			}
			f.mu.Unlock()
			writeRecords(t, sub, tc.r)
			st, err := d.Check(t.Context(), testMember, p)
			if st.State == backend.Unknown {
				// Records that a network filesystem might not show yet are
				// waited for.
				if err == nil {
					t.Error("an Unknown check without why")
				}
				clock.advance(defaultTiming.grace)
				st, err = d.Check(t.Context(), testMember, p)
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.problem != nil {
				kindtest.Want(t, st.Problem, tc.problem)
				st.Problem = nil
			} else if st.Problem != nil {
				t.Errorf("the status has the problem %v", st.Problem)
			}
			if st != tc.want {
				t.Errorf("the status is %+v, want %+v", st, tc.want)
			}
		})
	}
}

// TestCheckGrace checks that a job the scheduler no longer lists, whose
// records don't say how it ended, is Unknown until two minutes after a
// check first found it so, for a record NFS hasn't shown yet; and that one
// whose record shows meanwhile is concluded from it.
func TestCheckGrace(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, clock := newDriver(t, f)
	p, sub := place(t, d, "a1")
	delete(f.queue, "101")
	st, err := d.Check(t.Context(), testMember, p)
	if st.State != backend.Unknown || err == nil {
		t.Fatalf("a job gone without records: %+v, %v", st, err)
	}
	clock.advance(defaultTiming.grace - time.Second)
	if st, err := d.Check(t.Context(), testMember, p); st.State != backend.Unknown || err == nil {
		t.Fatalf("a second before its grace ends: %+v, %v", st, err)
	}
	writeRecords(t, sub, records{exit: &Exit{Status: 0, At: time.Now()}})
	if st, err := d.Check(t.Context(), testMember, p); err != nil || st != (backend.Status{State: backend.Dead, End: backend.EndExited}) {
		t.Fatalf("once its record shows: %+v, %v", st, err)
	}
}

// TestCheckAccounting checks that a job the queue no longer lists is
// asked of accounting, where the cluster keeps it, but for one whose exit
// record says how it ended.
func TestCheckAccounting(t *testing.T) {
	t.Parallel()
	f := newFake()
	f.info.Accounting = true
	d, _ := newDriver(t, f)
	p1, _ := place(t, d, "a1")
	p2, sub2 := place(t, d, "a2")
	writeRecords(t, sub2, records{exit: &Exit{At: time.Now()}})
	f.mu.Lock()
	clear(f.queue)
	f.acct["101"] = JobStatus{State: backend.Dead, End: backend.EndNodeFailed}
	f.mu.Unlock()
	if st, err := d.Check(t.Context(), testMember, p1); err != nil || st != (backend.Status{State: backend.Dead, End: backend.EndNodeFailed}) {
		t.Errorf("the job accounting has: %+v, %v", st, err)
	}
	if st, err := d.Check(t.Context(), testMember, p2); err != nil || st != (backend.Status{State: backend.Dead, End: backend.EndExited}) {
		t.Errorf("the job whose record says: %+v, %v", st, err)
	}
	if want := [][]string{{"101"}}; !slices.EqualFunc(f.accounting, want, slices.Equal) {
		t.Errorf("accounting was asked about %v, want %v", f.accounting, want)
	}
}

// TestCheckSignalled checks a job the queue no longer lists whose records
// say its worker exited once the job was signalled: one signalled at a
// time limit shortened as it ran, which term.json's end says, is timed
// out without accounting; where the cluster keeps it, accounting's
// timeout, out of memory, node failure or preemption wins over the
// records' exit, and its plain end, or a cancel, doesn't; and accounting
// isn't asked of a job whose records don't say it was signalled, or say
// why its worker didn't start.
func TestCheckSignalled(t *testing.T) {
	t.Parallel()
	start := time.Unix(1_800_000_000, 0)
	started := &Started{Job: "101", Node: "n1", Start: start, End: start.Add(time.Hour)}
	term := &Term{At: start.Add(2 * time.Minute), Signal: 15}
	exited := &Exit{Status: 0, At: start.Add(2 * time.Minute)}
	unreachable := &Exit{Status: 2, At: start, Problem: Record(problems.SchedulerRelayUnreachable.Problem(problems.Params{"node": "n1", "addresses": `"10.0.0.1:4000"`}))}
	dead := func(end backend.End) backend.Status { return backend.Status{State: backend.Dead, End: end} }
	for _, tc := range []struct {
		name       string
		accounting bool
		// acct is what accounting has of the job, or nil for nothing; and
		// acctErr what it fails with, or nil.
		acct    *JobStatus
		acctErr error
		r       records
		want    backend.Status
		problem *problems.Kind
		// asked says whether accounting is asked of it.
		asked bool
	}{
		{
			name: "a limit shortened", r: records{started: started, term: &Term{At: term.At, Signal: 15, End: start.Add(2 * time.Minute)}, exit: exited},
			want: dead(backend.EndTimedOut),
		},
		{name: "signalled, no accounting", r: records{started: started, term: term, exit: exited}, want: dead(backend.EndExited)},
		{
			name: "accounting's timeout", accounting: true, acct: &JobStatus{State: backend.Dead, End: backend.EndTimedOut},
			r: records{started: started, term: term, exit: exited}, want: dead(backend.EndTimedOut), asked: true,
		},
		{
			name: "accounting's out of memory", accounting: true, acct: &JobStatus{State: backend.Dead, End: backend.EndOutOfMemory},
			r: records{started: started, term: term, exit: exited}, want: dead(backend.EndOutOfMemory), asked: true,
		},
		{
			name: "accounting's node failure", accounting: true, acct: &JobStatus{State: backend.Dead, End: backend.EndNodeFailed},
			r: records{started: started, term: term, exit: exited}, want: dead(backend.EndNodeFailed), asked: true,
		},
		{
			name: "accounting's preemption", accounting: true, acct: &JobStatus{State: backend.Dead, End: backend.EndPreempted},
			r: records{started: started, term: term, exit: exited}, want: dead(backend.EndPreempted), asked: true,
		},
		{
			name: "accounting's exit", accounting: true, acct: &JobStatus{State: backend.Dead, End: backend.EndExited},
			r: records{started: started, term: term, exit: exited}, want: dead(backend.EndExited), asked: true,
		},
		{
			name: "accounting's cancel", accounting: true, acct: &JobStatus{State: backend.Dead, End: backend.EndExited, Cancelled: true},
			r: records{started: started, term: term, exit: &Exit{Status: -1, Signal: 9, OOMKills: 1, At: term.At}}, want: dead(backend.EndOutOfMemory), asked: true,
		},
		{
			// Its records decide, as before accounting was asked of it.
			name: "accounting that can't answer", accounting: true, acctErr: errors.New("test: slurmdbd doesn't answer"),
			r: records{started: started, term: term, exit: exited}, want: dead(backend.EndExited), asked: true,
		},
		{
			name: "not signalled", accounting: true, acct: &JobStatus{State: backend.Dead, End: backend.EndTimedOut},
			r: records{started: started, exit: exited}, want: dead(backend.EndExited),
		},
		{
			name: "not started", accounting: true, acct: &JobStatus{State: backend.Dead, End: backend.EndTimedOut},
			r: records{started: started, term: term, exit: unreachable}, want: backend.Status{State: backend.Dead}, problem: problems.SchedulerRelayUnreachable,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFake()
			f.info.Accounting = tc.accounting
			d, _ := newDriver(t, f)
			p, sub := place(t, d, "a1")
			f.mu.Lock()
			delete(f.queue, "101")
			if tc.acct != nil {
				f.acct["101"] = *tc.acct
			}
			f.acctErr = tc.acctErr
			f.mu.Unlock()
			writeRecords(t, sub, tc.r)
			st, err := d.Check(t.Context(), testMember, p)
			if err != nil {
				t.Fatal(err)
			}
			if tc.problem != nil {
				kindtest.Want(t, st.Problem, tc.problem)
				st.Problem = nil
			}
			if st != tc.want {
				t.Errorf("the status is %+v, want %+v", st, tc.want)
			}
			var want [][]string
			if tc.asked {
				want = [][]string{{"101"}}
			}
			if !slices.EqualFunc(f.accounting, want, slices.Equal) {
				t.Errorf("accounting was asked about %v, want %v", f.accounting, want)
			}
		})
	}
}

// TestCheckCannotStart checks that a job pending for a reason that won't
// clear, for two minutes, is withdrawn, its token removed, and Dead with
// scheduler_job_cannot_start, which a check after its cancel says too.
func TestCheckCannotStart(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, clock := newDriver(t, f)
	p, sub := place(t, d, "a1")
	f.set("101", JobStatus{State: backend.Queued, Reason: "PartitionTimeLimit", Stuck: true})
	// A scheduler can say such a reason for a while of a job it then runs.
	if st, err := d.Check(t.Context(), testMember, p); err != nil || st.State != backend.Queued || len(f.cancelled) > 0 {
		t.Fatalf("a job first found stuck: %+v, %v, cancelled %v", st, err, f.cancelled)
	}
	clock.advance(defaultTiming.stuck)
	for i := range 2 {
		st, err := d.Check(t.Context(), testMember, p)
		if err != nil || st.State != backend.Dead {
			t.Fatalf("check %d: %+v, %v", i, st, err)
		}
		if got := kindtest.Want(t, st.Problem, problems.SchedulerJobCannotStart); got.Params["id"] != "101" || got.Params["reason"] != "PartitionTimeLimit" {
			t.Errorf("check %d's params are %v", i, got.Params)
		}
		fresh(d)
	}
	if !slices.Equal(f.cancelled, []string{"101"}) {
		t.Errorf("cancelled %v", f.cancelled)
	}
	if _, err := os.Lstat(filepath.Join(sub, TokenFile)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the token's file: %v", err)
	}
}

// TestPoll checks that checks share the scheduler's answers: many at once
// make one call, which covers every job watched, in chunks of 500; one
// within 15 seconds of it makes none; and one after makes another.
func TestPoll(t *testing.T) {
	t.Parallel()
	t.Run("one at a time", func(t *testing.T) {
		t.Parallel()
		f := newFake()
		d, _ := newDriver(t, f)
		var ps []backend.Placement
		for i := range 50 {
			p, _ := place(t, d, "a"+strconv.Itoa(i))
			ps = append(ps, p)
		}
		f.hold = make(chan struct{})
		var wg sync.WaitGroup
		for _, p := range ps {
			wg.Go(func() {
				if st, err := d.Check(t.Context(), testMember, p); err != nil || st.State != backend.Queued {
					t.Errorf("%s: %+v, %v", p.Attempt, st, err)
				}
			})
		}
		waitFor(t, func() bool { return f.calls() == 1 })
		close(f.hold)
		wg.Wait()
		if f.calls() != 1 || len(f.statuses[0]) != 50 {
			t.Errorf("50 checks at once asked the queue %d times, about %d jobs", f.calls(), len(f.statuses[0]))
		}
		if _, err := d.Check(t.Context(), testMember, ps[0]); err != nil || f.calls() != 1 {
			t.Errorf("a check within 15 seconds asked again: %d calls, %v", f.calls(), err)
		}
		d.timing.poll = time.Nanosecond
		if _, err := d.Check(t.Context(), testMember, ps[0]); err != nil || f.calls() != 2 {
			t.Errorf("a check after the snapshot is old: %d calls, %v", f.calls(), err)
		}
	})
	t.Run("chunks", func(t *testing.T) {
		t.Parallel()
		f := newFake()
		d, _ := newDriver(t, f)
		var p backend.Placement
		for i := range 1201 {
			id := strconv.Itoa(1000 + i)
			d.init()
			d.poll.watch(id, "")
			f.set(id, JobStatus{State: backend.Running})
		}
		p, _ = place(t, d, "a1")
		if _, err := d.Check(t.Context(), testMember, p); err != nil {
			t.Fatal(err)
		}
		var sizes []int
		for _, ids := range f.statuses {
			sizes = append(sizes, len(ids))
		}
		if !slices.Equal(sizes, []int{500, 500, 202}) {
			t.Errorf("the queue was asked in chunks of %v", sizes)
		}
	})
}

// waitFor waits until cond holds.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		runtime.Gosched()
	}
}

func TestFind(t *testing.T) {
	t.Parallel()
	t.Run("recorded", func(t *testing.T) {
		t.Parallel()
		f := newFake()
		d, _ := newDriver(t, f)
		placed, _ := place(t, d, "a1")
		p, found, err := d.Find(t.Context(), testMember, "a1")
		if err != nil || !found || p != placed {
			t.Errorf("Find: %+v, %v, %v; placed %+v", p, found, err, placed)
		}
	})
	t.Run("started only", func(t *testing.T) {
		t.Parallel()
		f := newFake()
		d, _ := newDriver(t, f)
		placed, sub := place(t, d, "a1")
		if err := os.Remove(filepath.Join(sub, JobFile)); err != nil {
			t.Fatal(err)
		}
		writeRecords(t, sub, records{started: &Started{Job: "101", Start: time.Now()}})
		p, found, err := d.Find(t.Context(), testMember, "a1")
		if err != nil || !found || p != placed {
			t.Errorf("Find: %+v, %v, %v; placed %+v", p, found, err, placed)
		}
		if data, err := os.ReadFile(filepath.Join(sub, JobFile)); err != nil || string(data) != "101\n" {
			t.Errorf("the job file: %q, %v", data, err)
		}
	})
	t.Run("by name", func(t *testing.T) {
		t.Parallel()
		f := newFake()
		d, _ := newDriver(t, f)
		placed, sub := place(t, d, "a1")
		// A coordinator stopped after the scheduler took the job, before
		// the driver recorded its ID.
		if err := os.Remove(filepath.Join(sub, JobFile)); err != nil {
			t.Fatal(err)
		}
		f.named["meridian-a1-1"] = []string{"101"}
		p, found, err := d.Find(t.Context(), testMember, "a1")
		if err != nil || !found || p != placed {
			t.Errorf("Find: %+v, %v, %v; placed %+v", p, found, err, placed)
		}
		if recordedJob(sub) != "101" {
			t.Error("Find didn't record the job it found")
		}
	})
	t.Run("several", func(t *testing.T) {
		t.Parallel()
		f := newFake()
		d, _ := newDriver(t, f)
		_, sub1 := place(t, d, "a1")
		placed, err := d.Place(t.Context(), testMember, backend.PlaceRequest{Attempt: "a1", BootstrapToken: "second"})
		if err != nil {
			t.Fatal(err)
		}
		p, found, err := d.Find(t.Context(), testMember, "a1")
		if err != nil || !found || p.ID != placed.ID {
			t.Errorf("Find: %+v, %v, %v; placed %+v", p, found, err, placed)
		}
		if !slices.Equal(f.cancelled, []string{"101"}) {
			t.Errorf("cancelled %v, want the older job", f.cancelled)
		}
		if r := readRecords(sub1); r.withdrawn == nil {
			t.Error("the older job isn't recorded as withdrawn")
		}
	})
	t.Run("none", func(t *testing.T) {
		t.Parallel()
		f := newFake()
		d, _ := newDriver(t, f)
		for _, attempt := range []string{"a1", "../x"} {
			if p, found, err := d.Find(t.Context(), testMember, attempt); err != nil || found {
				t.Errorf("Find(%q): %+v, %v, %v", attempt, p, found, err)
			}
		}
		// A submission whose job the scheduler never had.
		sub, _, err := d.newSubmission("a2")
		if err != nil {
			t.Fatal(err)
		}
		if p, found, err := d.Find(t.Context(), testMember, "a2"); err != nil || found {
			t.Errorf("Find with a submission without its job: %+v, %v, %v (%s)", p, found, err, sub)
		}
	})
}

func TestCancelForget(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	p, sub := place(t, d, "a1")
	f.set("101", JobStatus{State: backend.Running})
	if err := d.Forget(t.Context(), testMember, p); err == nil {
		t.Error("Forget of a running job")
	}
	if err := d.Cancel(t.Context(), testMember, p); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.cancelled, []string{"101"}) {
		t.Errorf("cancelled %v", f.cancelled)
	}
	if _, err := os.Lstat(filepath.Join(sub, TokenFile)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("after Cancel, the token's file: %v", err)
	}
	fresh(d)
	if st, err := d.Check(t.Context(), testMember, p); err != nil || st != (backend.Status{State: backend.Dead, End: backend.EndWithdrawn}) {
		t.Errorf("the cancelled job: %+v, %v", st, err)
	}
	if err := d.Forget(t.Context(), testMember, p); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(d.Dir, "a1")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("after Forget, the attempt's directory: %v", err)
	}

	// Forget removes the token of a job that ended without taking it.
	p, sub = place(t, d, "a2")
	f.set("102", JobStatus{State: backend.Dead, End: backend.EndNodeFailed})
	fresh(d)
	if err := d.Forget(t.Context(), testMember, p); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(sub); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("after Forget, the submission: %v", err)
	}
}

// TestForcedSnapshots checks that callers that force a snapshot, as
// Forget does, get one made since they asked, but no sooner than
// timing.forced after the last, so that many that end at once, as a
// matrix's attempts do, share them.
func TestForcedSnapshots(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	d.timing.forced = 300 * time.Millisecond
	p, sub := place(t, d, "a1")
	f.set("101", JobStatus{State: backend.Running})
	fresh(d)
	if _, err := d.Check(t.Context(), testMember, p); err != nil {
		t.Fatal(err)
	}
	// Each snapshot's own time: the gap counts from it, not from when a
	// caller came.
	at := func() time.Time {
		d.poll.mu.Lock()
		defer d.poll.mu.Unlock()
		return d.poll.snap.at
	}
	calls := f.calls()
	before := at()
	for range 2 {
		asked := time.Now()
		if _, _, err := d.poll.status(t.Context(), "101", sub, asked); err != nil {
			t.Fatal(err)
		}
		made := at()
		if made.Before(asked) {
			t.Error("a forced snapshot was made before it was asked for")
		}
		if gap := made.Sub(before); gap < d.timing.forced {
			t.Errorf("a forced snapshot was made %v after the one before it, less than the gap, %v", gap, d.timing.forced)
		}
		before = made
	}
	if got := f.calls() - calls; got != 2 {
		t.Errorf("two forced snapshots asked the queue %d times", got)
	}
}

// TestForgetEnded checks that Forget takes a job to have ended where its
// records say so, as meridian batch's exit record does, though a snapshot
// of the queue made before still says it runs; and that, without records,
// it asks the scheduler again rather than go by a snapshot made before it
// was asked, which can predate the attempt's end.
func TestForgetEnded(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	p, sub := place(t, d, "a1")
	f.set("101", JobStatus{State: backend.Running})
	if st, err := d.Check(t.Context(), testMember, p); err != nil || st.State != backend.Running {
		t.Fatalf("the job is %+v, %v", st, err)
	}
	calls := f.calls()
	writeRecords(t, sub, records{exit: &Exit{Status: 0, At: time.Now()}})
	if err := d.Forget(t.Context(), testMember, p); err != nil {
		t.Fatalf("Forget of a job whose worker exited: %v", err)
	}
	if _, err := os.Lstat(sub); !errors.Is(err, fs.ErrNotExist) || f.calls() != calls {
		t.Errorf("the submission: %v; the queue asked %d times more", err, f.calls()-calls)
	}

	d.timing.forced = 0
	p, sub = place(t, d, "a2")
	f.set("102", JobStatus{State: backend.Running})
	fresh(d)
	if st, err := d.Check(t.Context(), testMember, p); err != nil || st.State != backend.Running {
		t.Fatalf("the job is %+v, %v", st, err)
	}
	f.set("102", JobStatus{State: backend.Dead, End: backend.EndExited})
	if err := d.Forget(t.Context(), testMember, p); err != nil {
		t.Fatalf("Forget of a job that ended since the snapshot: %v", err)
	}
	if _, err := os.Lstat(sub); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the submission: %v", err)
	}
}

// TestOtherCluster checks that a placement made on another cluster isn't
// taken for one of this cluster's jobs, whose IDs it may share.
func TestOtherCluster(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	p, _ := place(t, d, "a1")
	other, _ := newDriver(t, f)
	other.Dir = d.Dir
	st, err := other.Check(t.Context(), testMember, p)
	if kindtest.Want(t, err, problems.SchedulerPlacementElsewhere); st.State != backend.Unknown {
		t.Errorf("a check with another key: %+v, %v", st, err)
	}
	err = other.Cancel(t.Context(), testMember, p)
	if kindtest.Want(t, err, problems.SchedulerPlacementElsewhere); len(f.cancelled) > 0 {
		t.Errorf("a cancel with another key cancelled %v", f.cancelled)
	}
}

func TestSweep(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	_, ended := place(t, d, "a1")
	_, running := place(t, d, "a2")
	_, abandoned := place(t, d, "a4")
	_, withdrawn := place(t, d, "a5")
	// A job whose allocation ended a day ago, without its exit record, as
	// one its time limit killed; and one whose allocation runs on, quietly,
	// past 30 days.
	_, endedQuietly := place(t, d, "a6")
	_, long := place(t, d, "a7")
	writeRecords(t, endedQuietly, records{started: &Started{Job: "106", Start: time.Now().Add(-26 * time.Hour), End: time.Now().Add(-25 * time.Hour)}})
	writeRecords(t, long, records{started: &Started{Job: "107", Start: time.Now().Add(-40 * 24 * time.Hour), End: time.Now().Add(time.Hour)}})
	writeRecords(t, ended, records{exit: &Exit{At: time.Now()}})
	writeRecords(t, withdrawn, records{withdrawn: &Withdrawn{At: time.Now()}})
	age := func(d time.Duration, paths ...string) {
		t.Helper()
		old := time.Now().Add(-d)
		for _, path := range paths {
			if err := os.Chtimes(path, old, old); err != nil {
				t.Fatal(err)
			}
		}
	}
	age(25*time.Hour, filepath.Join(ended, ExitFile), running, filepath.Join(withdrawn, WithdrawnFile))
	// A job killed without its exit record, as at its time limit, whose
	// submission nothing has changed for a month.
	entries, err := os.ReadDir(abandoned)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		age(31*24*time.Hour, filepath.Join(abandoned, e.Name()))
	}
	age(31*24*time.Hour, abandoned)
	for _, sub := range []string{long, endedQuietly} {
		entries, err := os.ReadDir(sub)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			age(31*24*time.Hour, filepath.Join(sub, e.Name()))
		}
		age(31*24*time.Hour, sub)
	}
	// A fresh driver sweeps as it first places a job.
	d2, _ := newDriver(t, f)
	d2.Dir, d2.Key = d.Dir, d.Key
	place(t, d2, "a3")
	for _, gone := range []string{"a1", "a4", "a5", "a6"} {
		if _, err := os.Lstat(filepath.Join(d.Dir, gone)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the attempt %s: %v", gone, err)
		}
	}
	for _, kept := range []string{running, long} {
		if _, err := os.Lstat(kept); err != nil {
			t.Errorf("the attempt whose job may run: %v", err)
		}
	}
}

// TestSweepAgain checks that a driver that runs on sweeps again as it
// places a job once a day has passed since it last swept, and not before.
func TestSweepAgain(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	place(t, d, "a1")
	_, ended := place(t, d, "a2")
	writeRecords(t, ended, records{exit: &Exit{At: time.Now()}})
	old := time.Now().Add(-25 * time.Hour)
	if err := os.Chtimes(filepath.Join(ended, ExitFile), old, old); err != nil {
		t.Fatal(err)
	}
	place(t, d, "a3")
	if _, err := os.Lstat(ended); err != nil {
		t.Errorf("within a day of the last sweep, the stale attempt: %v", err)
	}
	d.sweepMu.Lock()
	d.swept = d.swept.Add(-sweepEvery)
	d.sweepMu.Unlock()
	place(t, d, "a4")
	if _, err := os.Lstat(filepath.Join(d.Dir, "a2")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a day after the last sweep, the stale attempt: %v", err)
	}
}

func TestSaid(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"sbatch: error: Batch job submission failed: Invalid qos specification\n": "sbatch: error: Batch job submission failed: Invalid qos specification",
		"a\x1b[31mred\tb":                `a\x1b[31mred\tb`,
		strings.Repeat("é", 300):         strings.Repeat("é", 256),
		"/bin/sh: 1: exec: x: not found": "/bin/sh: 1: exec: x: not found",
	} {
		if got := Said(in); got != want {
			t.Errorf("Said(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestLastLine(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	out := strings.Repeat("noise\n", 2000) + "/bin/sh: 2: exec: /home/u/.cache/meridian/bin/x/meridian: Permission denied\n\n"
	if err := os.WriteFile(filepath.Join(dir, OutFile), []byte(out), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, want := lastLine(dir), "/bin/sh: 2: exec: /home/u/.cache/meridian/bin/x/meridian: Permission denied"; got != want {
		t.Errorf("lastLine = %q, want %q", got, want)
	}
	if got := lastLine(t.TempDir()); got != "" {
		t.Errorf("lastLine without output = %q", got)
	}
}

func TestPlacementID(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		id     string
		tag, j string
		ok     bool
	}{
		{"job:abc/123", "abc", "123", true},
		{"job:abc/123.server", "abc", "123.server", true},
		{"login:abc/123", "", "", false},
		{"job:/123", "", "", false},
		{"job:abc/", "", "", false},
		{"12:34", "", "", false},
	} {
		tag, j, ok := parseID(tc.id)
		if tag != tc.tag || j != tc.j || ok != tc.ok {
			t.Errorf("parseID(%q) = %q, %q, %v", tc.id, tag, j, ok)
		}
	}
	if id := placementID("abc", "9"); id != "job:abc/9" {
		t.Errorf("placementID = %q", id)
	}
}

// TestCheckStuckAgain checks that a job found pending for a reason that
// won't clear, and then for one that will, as 23.11 says InvalidAccount
// of a job waiting for nodes, waits the whole time again once it is found
// stuck again.
func TestCheckStuckAgain(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, clock := newDriver(t, f)
	p, _ := place(t, d, "a1")
	check := func(st JobStatus) backend.Status {
		t.Helper()
		f.set("101", st)
		fresh(d)
		got, err := d.Check(t.Context(), testMember, p)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	stuck := JobStatus{State: backend.Queued, Reason: "InvalidAccount", Stuck: true}
	check(stuck)
	clock.advance(defaultTiming.stuck - time.Second)
	check(JobStatus{State: backend.Queued, Reason: "Resources"})
	clock.advance(time.Hour)
	if st := check(stuck); st.State != backend.Queued {
		t.Fatalf("found stuck again: %+v", st)
	}
	clock.advance(defaultTiming.stuck - time.Second)
	if st := check(stuck); st.State != backend.Queued || len(f.cancelled) > 0 {
		t.Fatalf("a second before its time again: %+v, cancelled %v", st, f.cancelled)
	}
	clock.advance(time.Second)
	if st := check(stuck); st.State != backend.Dead {
		t.Fatalf("its time again: %+v", st)
	}
}

// TestCheckSaid checks that what a scheduler said of a job is shown on one
// line, its control characters escaped.
func TestCheckSaid(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, clock := newDriver(t, f)
	p, _ := place(t, d, "a1")
	f.set("101", JobStatus{State: backend.Queued, Reason: "Bad\x1b[31m\nConstraints", Stuck: true})
	if _, err := d.Check(t.Context(), testMember, p); err != nil {
		t.Fatal(err)
	}
	clock.advance(defaultTiming.stuck)
	fresh(d)
	st, err := d.Check(t.Context(), testMember, p)
	if err != nil {
		t.Fatal(err)
	}
	if got := kindtest.Want(t, st.Problem, problems.SchedulerJobCannotStart); strings.ContainsAny(got.Params["reason"].(string), "\x1b\n") {
		t.Errorf("the reason is %q", got.Params["reason"])
	}
}

// TestInfoCached checks that the scheduler's Info is kept, and a failure
// for a while: one that passes gives the last good Info, a problem itself;
// and one caller at a time asks.
func TestInfoCached(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	d.timing.facts = time.Nanosecond
	if _, err := d.info(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.infoErr = errors.New("Unable to contact slurm controller (connect failure)")
	f.mu.Unlock()
	infos := func() int {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.infos
	}
	if info, err := d.info(t.Context()); err != nil || info.Cluster != "test" {
		t.Errorf("with the controller down: %+v, %v", info, err)
	}
	waitFor(t, func() bool { return infos() == 2 })
	for range 3 {
		if info, err := d.info(t.Context()); err != nil || info.Cluster != "test" {
			t.Errorf("with the controller down: %+v, %v", info, err)
		}
	}
	if infos() != 2 {
		t.Errorf("Info was asked %d times, want 2: the failure is kept", infos())
	}
	// While a fetch hangs, a caller gets the last good Info at once.
	d.timing.failed = time.Nanosecond
	f.mu.Lock()
	f.infoHold = make(chan struct{})
	f.mu.Unlock()
	if info, err := d.info(t.Context()); err != nil || info.Cluster != "test" {
		t.Errorf("as a fetch hangs: %+v, %v", info, err)
	}
	f.mu.Lock()
	close(f.infoHold)
	f.infoHold = nil
	f.mu.Unlock()
	d2, _ := newDriver(t, f)
	f.mu.Lock()
	f.infoErr = problems.WorkerBinaryUnsafe.Problem(problems.Params{"path": "/usr/bin/sbatch", "code": "file_changeable"})
	f.mu.Unlock()
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			_, err := d2.info(t.Context())
			kindtest.Want(t, err, problems.WorkerBinaryUnsafe)
		})
	}
	wg.Wait()
	if n := infos(); n > 5 {
		t.Errorf("20 callers at once asked %d times", n-3)
	}
}

// TestForgetUnknown checks that Forget keeps a job the scheduler can't
// say of.
func TestForgetUnknown(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	p, sub := place(t, d, "a1")
	f.set("101", JobStatus{State: backend.Unknown, Reason: "WEIRD"})
	if err := d.Forget(t.Context(), testMember, p); err == nil {
		t.Error("Forget of a job in a state the driver doesn't know")
	}
	if _, err := os.Lstat(sub); err != nil {
		t.Errorf("the submission: %v", err)
	}
}

// TestAccountingOpen checks that accounting's pending or running record
// of a job the queue no longer lists is taken for none: one a controller
// that stopped never closed.
func TestAccountingOpen(t *testing.T) {
	t.Parallel()
	f := newFake()
	f.info.Accounting = true
	d, clock := newDriver(t, f)
	p, _ := place(t, d, "a1")
	f.mu.Lock()
	clear(f.queue)
	f.acct["101"] = JobStatus{State: backend.Running}
	f.mu.Unlock()
	if st, err := d.Check(t.Context(), testMember, p); st.State != backend.Unknown || err == nil {
		t.Fatalf("%+v, %v", st, err)
	}
	clock.advance(defaultTiming.grace)
	st, err := d.Check(t.Context(), testMember, p)
	if err != nil {
		t.Fatal(err)
	}
	kindtest.Want(t, st.Problem, problems.SchedulerWorkerNotStarted)
}

// TestGoneProblemFirst checks that a gone job's exit record's problem wins
// over its withdrawal, as for a job the scheduler still lists.
func TestGoneProblemFirst(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	p, sub := place(t, d, "a1")
	delete(f.queue, "101")
	writeRecords(t, sub, records{
		withdrawn: &Withdrawn{At: time.Now()},
		exit:      &Exit{Status: -1, At: time.Now(), Problem: Record(problems.WorkerBinaryUnsafe.Problem(problems.Params{"path": "/x", "code": "file_changeable"}))},
	})
	st, err := d.Check(t.Context(), testMember, p)
	if err != nil {
		t.Fatal(err)
	}
	kindtest.Want(t, st.Problem, problems.WorkerBinaryUnsafe)
}

// TestForgetCheckEnded checks that a Forget that waits for a snapshot made
// since it asked gets one, though a check of the same job, which found it
// ended as the refresh it waited for ended, stops watching it.
func TestForgetCheckEnded(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	d.timing.forced = 0
	p, sub := place(t, d, "a1")
	f.set("101", JobStatus{State: backend.Running})
	fresh(d)
	f.mu.Lock()
	hold := make(chan struct{})
	f.hold = hold
	f.mu.Unlock()
	checked := make(chan error, 1)
	go func() {
		_, err := d.Check(t.Context(), testMember, p)
		checked <- err
	}()
	waitFor(t, func() bool { return f.calls() == 1 })
	// Forget asks as the check's refresh runs: it needs a newer one.
	asking := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	forgot := make(chan error, 1)
	go func() { forgot <- d.Forget(ctx, testMember, p) }()
	waitFor(t, func() bool {
		d.poll.mu.Lock()
		defer d.poll.mu.Unlock()
		w := d.poll.live["101"]
		return w != nil && !w.asked.Before(asking)
	})
	// An end of the scheduler's own: the check finds it Dead, and stops
	// watching it.
	f.set("101", JobStatus{State: backend.Dead, End: backend.EndNodeFailed})
	f.mu.Lock()
	f.hold = nil
	f.mu.Unlock()
	close(hold)
	if err := <-checked; err != nil {
		t.Fatal(err)
	}
	if err := <-forgot; err != nil {
		t.Fatalf("Forget: %v", err)
	}
	if _, err := os.Lstat(sub); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the submission: %v", err)
	}
}

// TestForgetWithdrawn checks that a withdrawal isn't taken for the job's
// end: the scheduler signals a cancelled job and kills it only its KillWait
// later, so Forget keeps its submission while the queue lists it running.
func TestForgetWithdrawn(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	d.timing.forced = 0
	p, sub := place(t, d, "a1")
	if err := d.Cancel(t.Context(), testMember, p); err != nil {
		t.Fatal(err)
	}
	// scancel signalled it, and it runs on until its KillWait.
	f.set("101", JobStatus{State: backend.Running})
	if err := d.Forget(t.Context(), testMember, p); err == nil {
		t.Error("Forget of a withdrawn job that still runs")
	}
	if _, err := os.Lstat(sub); err != nil {
		t.Errorf("the submission of a job that still runs: %v", err)
	}
	f.set("101", JobStatus{State: backend.Dead, End: backend.EndExited, Cancelled: true})
	if err := d.Forget(t.Context(), testMember, p); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(sub); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the submission: %v", err)
	}
}

// TestFindSeveralNewest checks that where the scheduler has two jobs of the
// newest submission's name, Find cancels the older, and keeps the
// submission, whose token and records are the placement's.
func TestFindSeveralNewest(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	_, sub := place(t, d, "a1")
	if err := os.Remove(filepath.Join(sub, JobFile)); err != nil {
		t.Fatal(err)
	}
	f.named["meridian-a1-1"] = []string{"101", "102"}
	p, found, err := d.Find(t.Context(), testMember, "a1")
	if err != nil || !found || !strings.HasSuffix(p.ID, "/102") {
		t.Fatalf("Find: %+v, %v, %v", p, found, err)
	}
	if !slices.Equal(f.cancelled, []string{"101"}) {
		t.Errorf("cancelled %v, want the older job", f.cancelled)
	}
	if r := readRecords(sub); r.withdrawn != nil {
		t.Error("the placement's submission is recorded as withdrawn")
	}
	// Recorded, so that the older job's meridian batch, as it starts,
	// finds it isn't the placement.
	if id := recordedJob(sub); id != "102" {
		t.Errorf("the submission records job %q", id)
	}
	if _, err := os.Lstat(filepath.Join(sub, TokenFile)); err != nil {
		t.Errorf("the placement's token: %v", err)
	}
}

// TestInfoProblemKept checks that a problem that came after a good Info,
// as a command of the scheduler's that became unsafe, isn't hidden by the
// good Info as the next fetch starts.
func TestInfoProblemKept(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	if _, err := d.info(t.Context()); err != nil {
		t.Fatal(err)
	}
	d.timing.facts = time.Nanosecond
	d.timing.failed = time.Nanosecond
	f.mu.Lock()
	f.infoErr = problems.WorkerBinaryUnsafe.Problem(problems.Params{"path": "/usr/bin/sbatch", "code": "file_changeable"})
	f.mu.Unlock()
	_, _ = d.info(t.Context())
	waitFor(t, func() bool {
		d.infos.mu.Lock()
		defer d.infos.mu.Unlock()
		return d.infos.err != nil && d.infos.running == nil
	})
	_, err := d.info(t.Context())
	kindtest.Want(t, err, problems.WorkerBinaryUnsafe)
}

// TestPlaceNoSlot checks that a placement that gives up waiting for a
// submit slot leaves no submission, and no token, behind.
func TestPlaceNoSlot(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	place(t, d, "a1")
	for range maxSubmits {
		d.submits <- struct{}{}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := d.Place(ctx, testMember, backend.PlaceRequest{Attempt: "a2", BootstrapToken: "token-a2", RunDir: "/runs/1"})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Place: %v", err)
	}
	if subs, err := d.submissions("a2"); err != nil || len(subs) != 0 {
		t.Errorf("a placement that got no slot left submissions %v, %v", subs, err)
	}
}

// TestPollSlowRefresh checks that a check that joins a refresh slower than
// timing.poll takes its snapshot, rather than ask the scheduler again.
func TestPollSlowRefresh(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	d.timing.poll = 50 * time.Millisecond
	p1, _ := place(t, d, "a1")
	p2, _ := place(t, d, "a2")
	fresh(d)
	f.mu.Lock()
	hold := make(chan struct{})
	f.hold = hold
	f.mu.Unlock()
	var wg sync.WaitGroup
	check := func(p backend.Placement) {
		if _, err := d.Check(t.Context(), testMember, p); err != nil {
			t.Error(err)
		}
	}
	wg.Go(func() { check(p1) })
	waitFor(t, func() bool { return f.calls() == 1 })
	started := time.Now()
	asking := time.Now()
	wg.Go(func() { check(p2) })
	waitFor(t, func() bool {
		d.poll.mu.Lock()
		defer d.poll.mu.Unlock()
		w := d.poll.live["102"]
		return w != nil && !w.asked.Before(asking) && time.Since(started) > 2*d.timing.poll
	})
	close(hold)
	wg.Wait()
	if n := f.calls(); n != 1 {
		t.Errorf("a check that joined a slow refresh asked the queue again: %d calls", n)
	}
}
