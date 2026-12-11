package batch

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io/fs"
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
	"github.com/parallelworks/meridian/internal/kindtest"
	"github.com/parallelworks/meridian/problems"
)

// A sessionLogin is a Login whose every call is a session of its own, as
// meridian host's are over SSH: a Driver made for the call, with no key,
// over the fake's cluster and a directory the sessions share, given the
// member's settings without its host. It records each call, by its
// operation, and every Ref it was given, as JSON.
type sessionLogin struct {
	f     *fakeScheduler
	dir   string
	clock *fakeClock

	mu    sync.Mutex
	calls map[string]int
	given []string
}

func newSessionLogin(t *testing.T, f *fakeScheduler) (*sessionLogin, *Remote) {
	t.Helper()
	l := &sessionLogin{f: f, dir: filepath.Join(t.TempDir(), "batch"), clock: &fakeClock{t: time.Unix(1_800_000_000, 0)}, calls: map[string]int{}}
	key := make([]byte, MinKeyLen)
	_, _ = rand.Read(key)
	r := &Remote{Login: l, Settings: f.Settings, IDs: &IDs{Scheduler: f.Name(), Key: key}}
	return l, r
}

// session counts a call of op, with what it was given, and returns the
// Driver it runs with.
func (l *sessionLogin) session(op string, given any) *Driver {
	data, _ := jsonv2.Marshal(given)
	l.mu.Lock()
	l.calls[op]++
	l.given = append(l.given, string(data))
	l.mu.Unlock()
	d := &Driver{
		Scheduler: l.f, Dir: l.dir,
		Binary:  func() (string, string, error) { return "/opt/meridian/bin/meridian", testDigest, nil },
		Environ: []string{"PATH=/usr/bin"},
	}
	d.timing = defaultTiming
	d.timing.now = l.clock.now
	d.interfaces = func() ([]netip.Prefix, error) { return []netip.Prefix{netip.MustParsePrefix("10.9.0.5/16")}, nil }
	return d
}

func (l *sessionLogin) count(op string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.calls[op]
}

// member is m as the login node is given it: its settings without its
// host.
func (l *sessionLogin) member(m *backend.Member) *backend.Member {
	var keys map[string]jsontext.Value
	_ = jsonv2.Unmarshal(m.Settings, &keys)
	delete(keys, "host")
	settings, _ := jsonv2.Marshal(keys, jsonv2.Deterministic(true))
	out := *m
	out.Settings = settings
	return &out
}

func (l *sessionLogin) MemberKey(m *backend.Member) (string, error) {
	s, err := l.f.Settings(m.Name, m.Settings)
	if err != nil {
		return "", err
	}
	return "batch-" + s.Host, nil
}

func (l *sessionLogin) Probe(ctx context.Context, m *backend.Member, demand backend.Demand) (backend.Fit, error) {
	return l.session("probe", demand).Probe(ctx, l.member(m), demand)
}

func (l *sessionLogin) PlaceJob(ctx context.Context, m *backend.Member, req backend.PlaceRequest) (Placed, error) {
	return l.session("place", req.Attempt).PlaceJob(ctx, l.member(m), req)
}

func (l *sessionLogin) FindJob(ctx context.Context, m *backend.Member, attempt string) (Placed, bool, error) {
	return l.session("find", attempt).FindJob(ctx, l.member(m), attempt)
}

func (l *sessionLogin) CancelJob(ctx context.Context, m *backend.Member, r Ref) error {
	return l.session("cancel", r).CancelJob(ctx, l.member(m), r)
}

func (l *sessionLogin) ForgetJob(ctx context.Context, m *backend.Member, r Ref) error {
	return l.session("forget", r).ForgetJob(ctx, l.member(m), r)
}

func (l *sessionLogin) Scope(ctx context.Context, _ *backend.Member) (string, error) {
	return l.session("scope", nil).Scope(ctx)
}

func (l *sessionLogin) Statuses(ctx context.Context, _ *backend.Member, jobs []Watched) ([]Checked, error) {
	return l.session("status", jobs).Statuses(ctx, jobs)
}

var remoteMember = &backend.Member{Name: "far", Backend: "slurm", Settings: jsontext.Value(`{"host":"login1","partition":"debug"}`)}

// remotePlace places the attempt through r, and returns its placement.
func remotePlace(t *testing.T, r *Remote, attempt string) backend.Placement {
	t.Helper()
	p, err := r.Place(t.Context(), remoteMember, backend.PlaceRequest{
		Attempt: attempt, BootstrapToken: "token-" + attempt, TimeoutSeconds: 600, RunDir: "/runs/1",
		Coordinator: backend.Endpoint{Address: "/run/meridian.sock"},
	})
	if err != nil {
		t.Fatalf("Place(%s): %v", attempt, err)
	}
	return p
}

// remoteFresh has r's next check of remoteMember's login node ask it again.
func remoteFresh(t *testing.T, r *Remote) {
	t.Helper()
	n, err := r.login(remoteMember)
	if err != nil {
		t.Fatal(err)
	}
	n.poll.mu.Lock()
	defer n.poll.mu.Unlock()
	n.poll.snap = snapshotOf[Checked]{}
}

// TestRemote checks a Remote's placement from start to end, each call a
// session of the login node's own: Place submits a job there, whose
// placement's ID tags its cluster by the Remote's key, which the login
// node is never given, and Find finds it; Check says it is queued, then
// running; Cancel withdraws it, which Check then says; and Forget removes
// its submission.
func TestRemote(t *testing.T) {
	t.Parallel()
	f := newFake()
	l, r := newSessionLogin(t, f)
	p := remotePlace(t, r, "a1")
	tag, err := r.IDs.Tag("test")
	if err != nil {
		t.Fatal(err)
	}
	if p.ID != "job:"+tag+"/101" || p.WorkerDigest != testDigest || p.RunDir != "/runs/1" {
		t.Errorf("the placement is %+v", p)
	}
	found, ok, err := r.Find(t.Context(), remoteMember, "a1")
	if err != nil || !ok || found != p {
		t.Errorf("Find gives %+v, %v, %v, want %+v", found, ok, err, p)
	}
	if st, err := r.Check(t.Context(), remoteMember, p); err != nil || st.State != backend.Queued {
		t.Errorf("a queued job: %+v, %v", st, err)
	}
	f.set("101", JobStatus{State: backend.Running})
	remoteFresh(t, r)
	if st, err := r.Check(t.Context(), remoteMember, p); err != nil || st.State != backend.Running {
		t.Errorf("a running job: %+v, %v", st, err)
	}
	if err := r.Forget(t.Context(), remoteMember, p); err == nil {
		t.Error("Forget forgot a job that runs")
	}
	if err := r.Cancel(t.Context(), remoteMember, p); err != nil {
		t.Fatal(err)
	}
	remoteFresh(t, r)
	if st, err := r.Check(t.Context(), remoteMember, p); err != nil || st != (backend.Status{State: backend.Dead, End: backend.EndWithdrawn}) {
		t.Errorf("a withdrawn job: %+v, %v", st, err)
	}
	if err := r.Forget(t.Context(), remoteMember, p); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(l.dir, "a1")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the attempt's submissions: %v", err)
	}
	keyHex := hex.EncodeToString(r.IDs.Key)
	for _, g := range l.given {
		if strings.Contains(g, keyHex) || strings.Contains(g, tag) || bytes.Contains([]byte(g), r.IDs.Key) {
			t.Errorf("the login node was given the key, or a tag of it: %s", g)
		}
	}
}

// TestRemoteSessions checks that many checks at once, of attempts on one
// login node, ask it in one session, which asks the queue once, about
// them all; and that a check within 15 seconds asks nothing.
func TestRemoteSessions(t *testing.T) {
	t.Parallel()
	f := newFake()
	l, r := newSessionLogin(t, f)
	var ps []backend.Placement
	for i := range 40 {
		ps = append(ps, remotePlace(t, r, "a"+strconv.Itoa(i)))
	}
	statuses, queue := l.count("status"), f.calls()
	var wg sync.WaitGroup
	for _, p := range ps {
		wg.Go(func() {
			if st, err := r.Check(t.Context(), remoteMember, p); err != nil || st.State != backend.Queued {
				t.Errorf("%s: %+v, %v", p.Attempt, st, err)
			}
		})
	}
	wg.Wait()
	if got := l.count("status") - statuses; got != 1 {
		t.Errorf("40 checks at once made %d sessions", got)
	}
	if got := f.calls() - queue; got != 1 || len(f.statuses[len(f.statuses)-1]) != 40 {
		t.Errorf("40 checks at once asked the queue %d times, last about %d jobs", got, len(f.statuses[len(f.statuses)-1]))
	}
	if _, err := r.Check(t.Context(), remoteMember, ps[0]); err != nil || l.count("status")-statuses != 1 {
		t.Errorf("a check within 15 seconds: %d sessions, %v", l.count("status")-statuses, err)
	}
}

// TestRemoteGrace checks that what a check's grace and a job's wait to be
// withdrawn count from outlasts the login node's sessions, each a process
// of its own, which the Remote carries from one to the next: a job gone
// without records is Unknown, and then, two minutes on, Dead; and one
// pending for a reason that won't clear is withdrawn two minutes on.
func TestRemoteGrace(t *testing.T) {
	t.Parallel()
	f := newFake()
	l, r := newSessionLogin(t, f)
	gone := remotePlace(t, r, "a1")
	stuck := remotePlace(t, r, "a2")
	delete(f.queue, "101")
	f.set("102", JobStatus{State: backend.Queued, Reason: "PartitionTimeLimit", Stuck: true})
	if st, err := r.Check(t.Context(), remoteMember, gone); st.State != backend.Unknown || err == nil {
		t.Fatalf("a job gone without records: %+v, %v", st, err)
	}
	if st, err := r.Check(t.Context(), remoteMember, stuck); err != nil || st.State != backend.Queued {
		t.Fatalf("a job first found stuck: %+v, %v", st, err)
	}
	l.clock.advance(defaultTiming.grace)
	remoteFresh(t, r)
	st, err := r.Check(t.Context(), remoteMember, gone)
	if err != nil || st.State != backend.Dead {
		t.Fatalf("a job gone without records, its grace over: %+v, %v", st, err)
	}
	kindtest.Want(t, st.Problem, problems.SchedulerWorkerNotStarted)
	st, err = r.Check(t.Context(), remoteMember, stuck)
	if err != nil || st.State != backend.Dead || !slices.Equal(f.cancelled, []string{"102"}) {
		t.Fatalf("a job stuck for two minutes: %+v, %v, cancelled %v", st, err, f.cancelled)
	}
	kindtest.Want(t, st.Problem, problems.SchedulerJobCannotStart)
}

// TestRemoteGraceKept checks that a session that can't check a job, as
// one that can't read its attempt's directory, as an NFS hiccup has it,
// leaves what the Remote keeps of when checks first found it gone: the
// grace counts on from the first, and the job is Dead once it is over.
func TestRemoteGraceKept(t *testing.T) {
	t.Parallel()
	if os.Getuid() == 0 {
		t.Skip("root reads a directory whatever its mode")
	}
	f := newFake()
	l, r := newSessionLogin(t, f)
	p := remotePlace(t, r, "a1")
	delete(f.queue, "101")
	if st, err := r.Check(t.Context(), remoteMember, p); st.State != backend.Unknown || err == nil {
		t.Fatalf("a job gone without records: %+v, %v", st, err)
	}
	attempt := filepath.Join(l.dir, "a1")
	if err := os.Chmod(attempt, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(attempt, 0o700) })
	l.clock.advance(time.Minute)
	remoteFresh(t, r)
	if st, err := r.Check(t.Context(), remoteMember, p); st.State != backend.Unknown || err == nil || !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("a job whose attempt can't be read: %+v, %v", st, err)
	}
	if err := os.Chmod(attempt, 0o700); err != nil {
		t.Fatal(err)
	}
	l.clock.advance(defaultTiming.grace - time.Minute)
	remoteFresh(t, r)
	st, err := r.Check(t.Context(), remoteMember, p)
	if err != nil || st.State != backend.Dead {
		t.Fatalf("its grace over, counted from the first check: %+v, %v", st, err)
	}
	kindtest.Want(t, st.Problem, problems.SchedulerWorkerNotStarted)
}

// A mangledLogin is a Login whose Statuses' answers mangle changes.
type mangledLogin struct {
	Login
	mangle func([]Checked) []Checked
}

func (l mangledLogin) Statuses(ctx context.Context, m *backend.Member, jobs []Watched) ([]Checked, error) {
	got, err := l.Login.Statuses(ctx, m, jobs)
	return l.mangle(got), err
}

// TestRemoteAnswers checks that a login node's answers are taken only as
// the answers of the jobs asked about, each in its place: answers out of
// order, or fewer than the jobs, are none, an error that isn't a problem,
// to be asked again, and Check says Unknown.
func TestRemoteAnswers(t *testing.T) {
	t.Parallel()
	for name, mangle := range map[string]func([]Checked) []Checked{
		"swapped": func(c []Checked) []Checked { c[0], c[1] = c[1], c[0]; return c },
		"short":   func(c []Checked) []Checked { return c[:1] },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFake()
			_, r := newSessionLogin(t, f)
			p1, p2 := remotePlace(t, r, "a1"), remotePlace(t, r, "a2")
			f.set("101", JobStatus{State: backend.Running})
			r.Login = mangledLogin{Login: r.Login, mangle: mangle}
			for _, p := range []backend.Placement{p1, p2} {
				st, err := r.Check(t.Context(), remoteMember, p)
				if st.State != backend.Unknown || err == nil || problems.IsProblem(err) {
					t.Errorf("%s: %+v, %v", p.Attempt, st, err)
				}
			}
		})
	}
}

// A placingLogin is a Login whose PlaceJob and FindJob give placed.
type placingLogin struct {
	Login
	placed Placed
}

func (l placingLogin) PlaceJob(context.Context, *backend.Member, backend.PlaceRequest) (Placed, error) {
	return l.placed, nil
}

func (l placingLogin) FindJob(context.Context, *backend.Member, string) (Placed, bool, error) {
	return l.placed, true, nil
}

// TestRemoteJobIDs checks that a login node's placement is named only
// where it has a job's ID and a cluster: an empty ID would make a
// placement's ID that nothing could parse, whose job could never be
// checked or cancelled; such an answer is an error, and no placement.
func TestRemoteJobIDs(t *testing.T) {
	t.Parallel()
	f := newFake()
	_, r := newSessionLogin(t, f)
	for _, placed := range []Placed{
		{Placement: backend.Placement{Attempt: "a1", ID: ""}, Scope: "test"},
		{Placement: backend.Placement{Attempt: "a1", ID: "--all"}, Scope: "test"},
		{Placement: backend.Placement{Attempt: "a1", ID: "7"}, Scope: ""},
	} {
		r.Login = placingLogin{Login: r.Login, placed: placed}
		if p, err := r.Place(t.Context(), remoteMember, backend.PlaceRequest{Attempt: "a1"}); err == nil {
			t.Errorf("%+v placed %+v", placed, p)
		}
		if p, ok, err := r.Find(t.Context(), remoteMember, "a1"); err == nil || ok {
			t.Errorf("%+v found %+v, %v", placed, p, ok)
		}
		if id, err := r.IDs.Of(placed.Scope, placed.Placement.ID); err == nil {
			t.Errorf("%+v is named %s", placed, id)
		}
	}
}

// TestRemoteElsewhere checks a login node whose scheduler now reaches
// another cluster than a job's: Check gives Unknown, with
// scheduler_placement_elsewhere, which names the member's login node, and
// asks the login node nothing of the job; Cancel and Forget give the
// problem, and withdraw nothing. Back on the job's cluster, all is as it
// was.
func TestRemoteElsewhere(t *testing.T) {
	t.Parallel()
	f := newFake()
	l, r := newSessionLogin(t, f)
	p := remotePlace(t, r, "a1")
	f.mu.Lock()
	f.info.Cluster = "other"
	f.mu.Unlock()
	statuses := l.count("status")
	st, err := r.Check(t.Context(), remoteMember, p)
	if got := kindtest.Want(t, err, problems.SchedulerPlacementElsewhere); st.State != backend.Unknown || got.Params["host"] != "login1" {
		t.Errorf("on another cluster, Check gives %+v, %v", st, err)
	}
	if l.count("status") != statuses {
		t.Error("the login node was asked about a job on another cluster")
	}
	kindtest.Want(t, r.Cancel(t.Context(), remoteMember, p), problems.SchedulerPlacementElsewhere)
	kindtest.Want(t, r.Forget(t.Context(), remoteMember, p), problems.SchedulerPlacementElsewhere)
	if len(f.cancelled) > 0 || l.count("cancel") > 0 || l.count("forget") > 0 {
		t.Errorf("on another cluster, cancelled %v", f.cancelled)
	}
	f.mu.Lock()
	f.info.Cluster = "test"
	f.mu.Unlock()
	remoteFresh(t, r)
	if st, err := r.Check(t.Context(), remoteMember, p); err != nil || st.State != backend.Queued {
		t.Errorf("back on its cluster: %+v, %v", st, err)
	}
}

// TestStatuses checks a Driver's Statuses: one answer for each job, in
// order, from one call of the queue about them all, but those that can't
// be asked about, as a job on another cluster, or an ID no scheduler
// gives, which have their own errors, and don't keep the others from
// theirs; and the times its checks first found a job gone without
// records, which another Statuses, of another process, takes on.
func TestStatuses(t *testing.T) {
	t.Parallel()
	f := newFake()
	placer, clock := newDriver(t, f)
	_, _ = place(t, placer, "a1")
	_, _ = place(t, placer, "a2")
	f.set("101", JobStatus{State: backend.Running})
	delete(f.queue, "102")
	// Another process's driver, as each of meridian host's sessions is,
	// which watches nothing yet.
	session := func(now func() time.Time) *Driver {
		d, _ := newDriver(t, f)
		d.Dir = placer.Dir
		d.timing.now = now
		return d
	}
	calls := f.calls()
	got, err := session(clock.now).Statuses(t.Context(), []Watched{
		{Attempt: "a1", Scope: "test", ID: "101"},
		{Attempt: "a1", Scope: "other", ID: "101", Ended: clock.now().Add(-time.Minute), Stuck: clock.now().Add(-time.Second)},
		{Attempt: "a2", Scope: "test", ID: "--all"},
		{Attempt: "a2", Scope: "test", ID: "102"},
	})
	if err != nil || len(got) != 4 {
		t.Fatalf("Statuses gives %+v, %v", got, err)
	}
	if got[0].Err != nil || got[0].Status.State != backend.Running {
		t.Errorf("a running job: %+v", got[0])
	}
	kindtest.Want(t, got[1].Err, problems.SchedulerPlacementElsewhere)
	// What couldn't be checked keeps the times it was given.
	if !got[1].Ended.Equal(clock.now().Add(-time.Minute)) || !got[1].Stuck.Equal(clock.now().Add(-time.Second)) {
		t.Errorf("a job on another cluster gave back %v and %v", got[1].Ended, got[1].Stuck)
	}
	if got[2].Err == nil || problems.IsProblem(got[2].Err) || got[2].Status.State != backend.Unknown {
		t.Errorf("an ID no scheduler gives: %+v", got[2])
	}
	if got[3].Err == nil || got[3].Status.State != backend.Unknown || !got[3].Ended.Equal(clock.now()) {
		t.Errorf("a job gone without records: %+v", got[3])
	}
	if f.calls()-calls != 1 || !slices.Equal(f.statuses[len(f.statuses)-1], []string{"101", "102"}) {
		t.Errorf("the queue was asked %d times, last about %v", f.calls()-calls, f.statuses[len(f.statuses)-1])
	}

	// Another, given when the first found it gone.
	again, err := session(func() time.Time { return clock.now().Add(defaultTiming.grace) }).Statuses(t.Context(), []Watched{{Attempt: "a2", Scope: "test", ID: "102", Ended: got[3].Ended}})
	if err != nil || again[0].Err != nil || again[0].Status.State != backend.Dead {
		t.Fatalf("its grace over, in another process: %+v, %v", again, err)
	}
	kindtest.Want(t, again[0].Status.Problem, problems.SchedulerWorkerNotStarted)
}

// TestPlaceNoCluster checks that a scheduler that names no cluster gets no
// job: one that no placement could name, whose token it would hold, and
// that Find could never find. Nothing is submitted, and no submission is
// left.
func TestPlaceNoCluster(t *testing.T) {
	t.Parallel()
	f := newFake()
	f.info.Cluster = ""
	d, _ := newDriver(t, f)
	if p, err := d.Place(t.Context(), testMember, backend.PlaceRequest{Attempt: "a1", BootstrapToken: "t", RunDir: "/runs/1"}); err == nil {
		t.Errorf("a cluster of no name placed %+v", p)
	}
	if len(f.submitted) != 0 {
		t.Errorf("submitted %+v", f.submitted)
	}
	if _, err := os.Lstat(filepath.Join(d.Dir, "a1")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the attempt's submissions: %v", err)
	}
}
