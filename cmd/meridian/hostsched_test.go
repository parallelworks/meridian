//go:build linux || darwin || freebsd

package main

import (
	"encoding/json/jsontext"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/backend/hostproto"
	"github.com/parallelworks/meridian/backend/slurm"
	"github.com/parallelworks/meridian/cmd/meridian/internal/local"
	"github.com/parallelworks/meridian/internal/schedtest"
	"github.com/parallelworks/meridian/problems"
)

// onLogin is a member of the slurm backend whose login node the host is,
// as the coordinator gives it to meridian host: without its host setting.
var onLogin = &backend.Member{Name: "cluster", Backend: "slurm", Isolation: "host", Settings: jsontext.Value(`{"partition":"debug"}`)}

// hostSchedDo runs meridian host op with the request r, as hostDo does,
// with the slurm backend's commands those of the fake cluster c.
func hostSchedDo(t *testing.T, env map[string]string, sys *hostSystem, c *schedtest.Cluster, op string, r hostproto.Request) (hostproto.Message, int) {
	t.Helper()
	var stdout, stderr lockedBuffer
	cl := &cli{
		stdin: strings.NewReader(hostRequest(t, r)), stdout: &stdout, stderr: &stderr, host: sys,
		lookupEnv: func(name string) (string, bool) { v, ok := env[name]; return v, ok },
		schedulers: func(d *batch.Driver) {
			d.Scheduler = &slurm.Scheduler{Environ: c.Env(nil)}
			d.Environ = c.Env(nil)
		},
	}
	code := run(t.Context(), cl, []string{"host", op})
	msgs := hostMessages(t, stdout.String())
	if len(msgs) != 2 || !msgs[0].Ready || msgs[1].Protocol != hostproto.Version || stderr.String() != "" {
		t.Fatalf("meridian host %s wrote %+v, and %q", op, msgs, stderr.String())
	}
	return msgs[1], code
}

// TestHostScheduler checks meridian host for a member of the slurm
// backend whose login node the host is, on a login node where a worker
// wouldn't outlive its session, which a scheduler's member, whose jobs
// start their workers on compute nodes, doesn't need: hello says so, and
// doesn't fail; probe says the member can run a job; place submits it, in
// the home the cluster's nodes share, and says its job's own ID, and the
// cluster; find finds it; check, cancel and forget, given the cluster,
// check, withdraw and forget it; and status checks many at once, from one
// call of the queue, each with what is its own, a placement it can't ask
// about among those it can, and a cluster it doesn't reach.
func TestHostScheduler(t *testing.T) {
	parallel(t)
	needPrivateAddress(t)
	env, sys := runEnv(t), testHost(t)
	sys.loginctl = loginctlSays(nil, map[string]string{"KillUserProcesses": "KillUserProcesses=yes\n", "Linger": "Linger=no\n"})
	c := schedtest.New(t, func(s *schedtest.State) { s.Hold = true })
	if h := hostHello(t, env, sys); h.DetachProblem == nil || h.Paths.Batch != filepath.Join(env["HOME"], ".local", "state", "meridian", "batch") {
		t.Errorf("meridian host hello said %+v", h)
	}
	do := func(op string, r hostproto.Request, want int) hostproto.Message {
		t.Helper()
		m, code := hostSchedDo(t, env, sys, c, op, r)
		if code != want {
			t.Fatalf("meridian host %s = %+v, %d", op, m, code)
		}
		return m
	}

	m := do(hostproto.OpProbe, hostproto.Request{Member: onLogin, Demand: &hostproto.Demand{}}, exitOK)
	if m.Fit == nil || m.Fit.Problem != nil || !m.Fit.Batch || m.Fit.Availability != int(backend.StartsNow) {
		t.Fatalf("probe = %+v", m.Fit)
	}
	m = do(hostproto.OpPlace, hostproto.Request{Member: onLogin, Place: &hostproto.Place{
		Attempt: "a1", BootstrapToken: "token-a1", Run: "run1", Store: "store1", TimeoutSeconds: 600,
		Coordinator: hostproto.Endpoint{Address: "/run/meridian.sock"},
	}}, exitOK)
	runs := filepath.Join(env["HOME"], ".local", "state", "meridian", "runs")
	// The probe's estimate took a job's ID, as Slurm's does.
	if p := m.Placement; p == nil || p.ID != "3" || p.Attempt != "a1" || m.Scope != "fixture" || filepath.Dir(m.RunDir) != runs || p.RunDir != m.RunDir {
		t.Fatalf("place = %+v, %+v", m, m.Placement)
	}
	sub := filepath.Join(env["HOME"], ".local", "state", "meridian", "batch", "a1", "1")
	if _, err := os.Stat(filepath.Join(sub, batch.TokenFile)); err != nil {
		t.Errorf("the job's token: %v", err)
	}
	m = do(hostproto.OpFind, hostproto.Request{Member: onLogin, Attempt: "a1"}, exitOK)
	if !m.Found || m.Placement == nil || m.Placement.ID != "3" || m.Scope != "fixture" {
		t.Errorf("find = %+v", m)
	}

	calls := len(c.Calls(t, "squeue"))
	m = do(hostproto.OpStatus, hostproto.Request{Member: onLogin, Scope: "fixture", Placements: []hostproto.Job{
		{Attempt: "a1", ID: "3"}, {Attempt: "a1", ID: "--all"}, {Attempt: "a9", ID: "99"},
	}}, exitOK)
	if m.Scope != "fixture" || len(m.Statuses) != 3 {
		t.Fatalf("status = %+v", m)
	}
	for i, id := range []string{"3", "--all", "99"} {
		if m.Statuses[i].ID != id {
			t.Errorf("status %d is of %q, not of the job asked about, %q", i, m.Statuses[i].ID, id)
		}
	}
	if s := m.Statuses[0]; s.Status == nil || s.Status.State != "queued" || s.Problem != nil || s.Error != "" {
		t.Errorf("a queued job's status is %+v", s)
	}
	if s := m.Statuses[1]; s.Error == "" || s.Problem != nil {
		t.Errorf("an ID no scheduler gives has the status %+v", s)
	}
	if s := m.Statuses[2]; s.Status == nil || s.Status.State != "unknown" || s.Error == "" || s.Ended.IsZero() {
		t.Errorf("a job gone without records has the status %+v", s)
	}
	if got := len(c.Calls(t, "squeue")) - calls; got != 1 {
		t.Errorf("a status of three placements ran squeue %d times", got)
	}
	m = do(hostproto.OpStatus, hostproto.Request{Member: onLogin, Scope: "other", Placements: []hostproto.Job{{Attempt: "a1", ID: "3"}}}, exitOK)
	if len(m.Statuses) != 1 || m.Statuses[0].Problem == nil || m.Statuses[0].Problem.Code != problems.SchedulerPlacementElsewhere.Code() || m.Scope != "fixture" {
		t.Errorf("a status of a job on another cluster = %+v", m)
	}
	if m = do(hostproto.OpStatus, hostproto.Request{Member: onLogin}, exitOK); m.Scope != "fixture" || len(m.Statuses) != 0 {
		t.Errorf("a status of no placements = %+v", m)
	}

	p := &backend.Placement{Attempt: "a1", ID: "3"}
	// A scheduler's placements are checked with status, never check.
	if m = do(hostproto.OpCheck, hostproto.Request{Member: onLogin, Placement: p, Scope: "fixture"}, exitError); m.Error == "" || m.Status != nil {
		t.Errorf("check = %+v", m)
	}
	if m = do(hostproto.OpCancel, hostproto.Request{Member: onLogin, Placement: p, Scope: "other"}, exitError); m.Problem == nil || m.Problem.Code != problems.SchedulerPlacementElsewhere.Code() {
		t.Errorf("cancel of a job on another cluster = %+v", m)
	}
	if got := c.Calls(t, "scancel"); len(got) != 0 {
		t.Errorf("a job on another cluster was cancelled: %q", got)
	}
	do(hostproto.OpCancel, hostproto.Request{Member: onLogin, Placement: p, Scope: "fixture"}, exitOK)
	m = do(hostproto.OpStatus, hostproto.Request{Member: onLogin, Scope: "fixture", Placements: []hostproto.Job{{Attempt: "a1", ID: p.ID}}}, exitOK)
	if len(m.Statuses) != 1 || m.Statuses[0].Status == nil || m.Statuses[0].Status.State != "dead" || m.Statuses[0].Status.End != backend.EndWithdrawn {
		t.Errorf("status of a withdrawn job = %+v", m)
	}
	do(hostproto.OpForget, hostproto.Request{Member: onLogin, Placement: p, Scope: "fixture"}, exitOK)
	if _, err := os.Lstat(sub); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the forgotten job's submission: %v", err)
	}
}

// TestHostSchedulerRefuses checks what meridian host refuses of a
// scheduler's member: a request without the cluster its placement is on,
// or of more placements than a status takes; status of another backend's
// member; and a member of a backend it doesn't drive.
func TestHostSchedulerRefuses(t *testing.T) {
	parallel(t)
	env, sys := runEnv(t), testHost(t)
	if err := os.MkdirAll(env[local.EnvStateDir], 0o700); err != nil {
		t.Fatal(err)
	}
	c := schedtest.New(t)
	many := make([]hostproto.Job, hostproto.MaxPlacements+1)
	for i := range many {
		many[i] = hostproto.Job{Attempt: "a1", ID: "2"}
	}
	for what, tc := range map[string]struct {
		op string
		r  hostproto.Request
	}{
		"a cancel without its cluster":   {hostproto.OpCancel, hostproto.Request{Member: onLogin, Placement: &backend.Placement{Attempt: "a1", ID: "2"}}},
		"a status without its cluster":   {hostproto.OpStatus, hostproto.Request{Member: onLogin, Placements: many[:1]}},
		"a status of too many":           {hostproto.OpStatus, hostproto.Request{Member: onLogin, Scope: "fixture", Placements: many}},
		"a status of an ssh member":      {hostproto.OpStatus, hostproto.Request{Member: onHost}},
		"a member of another backend":    {hostproto.OpProbe, hostproto.Request{Member: &backend.Member{Name: "k", Backend: "kubernetes"}, Demand: &hostproto.Demand{}}},
		"a place without its run, store": {hostproto.OpPlace, hostproto.Request{Member: onLogin, Place: &hostproto.Place{Attempt: "a1", BootstrapToken: "t"}}},
	} {
		if m, code := hostSchedDo(t, env, sys, c, tc.op, tc.r); code != exitError || m.Error == "" || m.Problem != nil {
			t.Errorf("%s = %+v, %d", what, m, code)
		}
	}
	if got := c.State(t).Calls; len(got) != 0 {
		t.Errorf("what was refused ran %+v", got)
	}
}

// TestHostSchedulerSettings checks that meridian host refuses a scheduler's
// member whose settings or isolation it can't use, as the coordinator's
// own driver does, whatever the coordinator checked: probe says so of the
// member, and place refuses, before any of the scheduler's commands runs.
func TestHostSchedulerSettings(t *testing.T) {
	parallel(t)
	env, sys := runEnv(t), testHost(t)
	c := schedtest.New(t)
	for _, tc := range []struct {
		name, settings, isolation string
		want                      *problems.Kind
	}{
		{"a host", `{"host":"login1","partition":"debug"}`, "host", problems.BackendNotBuilt},
		{"a key it doesn't take", `{"bogus":1}`, "host", problems.MemberSettingInvalid},
		{"a directive it refuses", `{"directives":["--wrap=true"]}`, "host", problems.SchedulerDirectiveRefused},
		{"a container", `{"partition":"debug"}`, "docker", problems.IsolationNotBuilt},
	} {
		m := &backend.Member{Name: "cluster", Backend: "slurm", Isolation: tc.isolation, Settings: jsontext.Value(tc.settings)}
		msg, code := hostSchedDo(t, env, sys, c, hostproto.OpProbe, hostproto.Request{Member: m, Demand: &hostproto.Demand{}})
		if code != exitOK || msg.Fit == nil || msg.Fit.Problem == nil || msg.Fit.Problem.Code != tc.want.Code() || !msg.Fit.Batch {
			t.Errorf("%s: probe = %+v, %d; want %s", tc.name, msg.Fit, code, tc.want.Code())
		}
		msg, code = hostSchedDo(t, env, sys, c, hostproto.OpPlace, hostproto.Request{Member: m, Place: &hostproto.Place{
			Attempt: "a1", BootstrapToken: "t", Run: "run1", Store: "store1", Coordinator: hostproto.Endpoint{Address: "/run/c.sock"},
		}})
		if code != exitError || msg.Problem == nil || msg.Problem.Code != tc.want.Code() {
			t.Errorf("%s: place = %+v, %d; want %s", tc.name, msg, code, tc.want.Code())
		}
	}
	if got := c.State(t).Calls; len(got) != 0 {
		t.Errorf("members the host refuses ran %+v", got)
	}
}
