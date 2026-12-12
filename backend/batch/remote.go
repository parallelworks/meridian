package batch

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/problems"
)

// A Login is a cluster's login node that a Remote drives from another
// machine, as the ssh backend drives one through meridian host: a Driver
// there, of the member's own settings but its host, which speaks of jobs
// by the scheduler's own IDs and the cluster's name (Ref), and never holds
// the key that names them in placements' IDs. An error that is a problem
// is the member's, as a Driver's is.
type Login interface {
	// MemberKey returns the key of m, which names its login node, and the
	// same for every member whose login node is the same.
	MemberKey(m *backend.Member) (string, error)
	// Probe is the Driver's Probe there.
	Probe(ctx context.Context, m *backend.Member, demand backend.Demand) (backend.Fit, error)
	// PlaceJob, FindJob, CancelJob and ForgetJob are the Driver's there.
	PlaceJob(ctx context.Context, m *backend.Member, req backend.PlaceRequest) (Placed, error)
	FindJob(ctx context.Context, m *backend.Member, attempt string) (Placed, bool, error)
	CancelJob(ctx context.Context, m *backend.Member, r Ref) error
	ForgetJob(ctx context.Context, m *backend.Member, r Ref) error
	// Scope says which cluster the scheduler's commands on m's login node
	// reach now, as the Driver's Scope there does.
	Scope(ctx context.Context, m *backend.Member) (string, error)
	// Statuses is the Driver's Statuses there, of jobs that can be any
	// members' whose login node is m's, all of one cluster, as Scope said
	// it: one answer for each, in order, each with the job's ID.
	Statuses(ctx context.Context, m *backend.Member, jobs []Watched) ([]Checked, error)
}

// A Remote is a backend.Driver for members whose login node is another
// machine, which its Login reaches: it names their placements by its IDs,
// as a Driver does its own, and keeps, for each login node, a snapshot of
// every job it watches there, as a Driver does of its scheduler's queue,
// so that however many attempts the coordinator checks, each login node is
// asked at most once each 15 seconds, by one caller at a time, about every
// job at once (Login.Statuses), and keeps for them, between its sessions,
// when checks first found each gone without its records, or pending for a
// reason that won't clear (Watched). A placement whose job is on another
// cluster than the login node's scheduler reaches now is
// problems.SchedulerPlacementElsewhere, as a Driver's is: job IDs are a
// cluster's, so a login node of the same cluster, as another a name
// reaches after a reconnect, checks, cancels and forgets the job as the
// first would.
type Remote struct {
	Login Login
	// Settings decodes a member's settings, as its Scheduler's Settings
	// does: a member without a host isn't one of the Remote's.
	Settings func(member string, raw jsontext.Value) (*Settings, error)
	// IDs name the placements.
	IDs *IDs

	once   sync.Once
	timing timing
	mu     sync.Mutex
	// logins are the login nodes, by the key of their members.
	logins map[string]*loginNode
}

var (
	_ backend.Driver    = (*Remote)(nil)
	_ backend.EndWaiter = (*Remote)(nil)
)

// A loginNode is a login node a Remote watches jobs on.
type loginNode struct {
	// poll watches the jobs there, by their placements' IDs, each with
	// its attempt, and says what Login.Statuses says of them.
	poll *pollerOf[string, Checked]

	mu sync.Mutex
	// m is the member that asks about them all: the one asked about last,
	// whose settings name the login node, as every one's there does.
	m *backend.Member
}

func (r *Remote) init() {
	r.once.Do(func() {
		if r.timing.poll == 0 {
			r.timing = defaultTiming
		}
		r.logins = map[string]*loginNode{}
	})
}

// EndWait is how long a check can take to see how a job ended: a job's
// grace, which counts from the first session that finds it gone without
// its records; before that session, up to a snapshot's age, and the time
// of the session in flight, which asks the scheduler once, as one
// snapshot's age is taken to hold; and as much again after the grace, for
// the snapshot that sees the job's end. The Driver on the login node adds
// no snapshot of its own: each session is a process of its own, which
// asks the scheduler afresh.
func (r *Remote) EndWait() time.Duration {
	r.init()
	return r.timing.grace + 2*r.timing.poll + 2*r.timing.poll
}

// settings decodes m's settings, which must name its login node, and
// returns why m can't run a job, as a problem: isolation other than the
// host's.
func (r *Remote) settings(m *backend.Member) (*Settings, error) {
	s, err := r.Settings(m.Name, m.Settings)
	if err != nil {
		return nil, err
	}
	if s.Host == "" {
		return nil, fmt.Errorf("batch: %s names no login node", m.Name)
	}
	if err := hostIsolation(m); err != nil {
		return nil, err
	}
	return s, nil
}

// login returns the login node of m, which asks about its jobs as m from
// now on.
func (r *Remote) login(m *backend.Member) (*loginNode, error) {
	r.init()
	key, err := r.Login.MemberKey(m)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	n := r.logins[key]
	if n == nil {
		n = &loginNode{}
		n.poll = &pollerOf[string, Checked]{t: &r.timing, collect: r.collect(n), live: map[string]*watchOf[string]{}}
		r.logins[key] = n
	}
	r.mu.Unlock()
	n.mu.Lock()
	n.m = m
	n.mu.Unlock()
	return n, nil
}

// collect is the collect of the login node n's poller: what Login.Statuses
// says of each job live, once Login.Scope has said which cluster the
// scheduler there reaches, given when checks first found each gone without
// its records, or pending for a reason that won't clear, as the poller
// keeps them, which it keeps as the login node says them next. A job on
// another cluster is problems.SchedulerPlacementElsewhere, which isn't
// asked about.
func (r *Remote) collect(n *loginNode) func(context.Context, map[string]string) (map[string]Checked, error) {
	return func(ctx context.Context, live map[string]string) (map[string]Checked, error) {
		n.mu.Lock()
		m := n.m
		n.mu.Unlock()
		s, err := r.settings(m)
		if err != nil {
			return nil, err
		}
		scope, err := r.Login.Scope(ctx, m)
		if err != nil {
			return nil, err
		}
		out := make(map[string]Checked, len(live))
		var (
			ask []Watched
			ids []string
		)
		for _, pid := range slices.Sorted(maps.Keys(live)) {
			id, err := r.IDs.Job(backend.Placement{ID: pid}, scope, s.Host)
			if err != nil {
				out[pid] = Checked{Status: backend.Status{State: backend.Unknown}, Err: err}
				continue
			}
			ended, stuck := n.poll.since(pid)
			ask = append(ask, Watched{Attempt: live[pid], Scope: scope, ID: id, Ended: ended, Stuck: stuck})
			ids = append(ids, pid)
		}
		if len(ask) == 0 {
			return out, nil
		}
		got, err := r.Login.Statuses(ctx, m, ask)
		switch {
		case err != nil:
			return nil, err
		case len(got) != len(ask):
			return nil, fmt.Errorf("batch: asked about %d jobs, the login node said %d", len(ask), len(got))
		}
		// An answer that isn't of the job asked about, in its place, is no
		// answer: of which job, nothing says.
		for i := range got {
			if got[i].ID != ask[i].ID {
				return nil, fmt.Errorf("batch: asked about job %s, the login node said %q in its place", ask[i].ID, got[i].ID)
			}
		}
		for i, pid := range ids {
			out[pid] = got[i]
			n.poll.keep(pid, got[i].Ended, got[i].Stuck)
		}
		return out, nil
	}
}

// Probe says whether m can run a job that asks for demand, as the Driver
// on its login node says; every Fit says that m is a batch scheduler's
// member (backend.Fit.Batch).
func (r *Remote) Probe(ctx context.Context, m *backend.Member, demand backend.Demand) (backend.Fit, error) {
	fit, err := r.probe(ctx, m, demand)
	fit.Batch = true
	return fit, err
}

// probe is Probe, but for the Fit's Batch.
func (r *Remote) probe(ctx context.Context, m *backend.Member, demand backend.Demand) (backend.Fit, error) {
	if _, err := r.settings(m); err != nil {
		return fitOf(err)
	}
	return r.Login.Probe(ctx, m, demand)
}

// Connect isn't the Remote's: a member's workers on its cluster's compute
// nodes reach the coordinator through a relay on the login node, which
// the driver that reaches the login node keeps, as a backend.Forwarder,
// as ssh's Batch does. The Remote alone is no backend.Forwarder.
func (r *Remote) Connect(context.Context, *backend.Member, backend.Endpoint) (backend.Endpoint, io.Closer, error) {
	return backend.Endpoint{}, nil, errors.New("batch: a member whose login node is another machine reaches the coordinator through its login node's driver")
}

// Place submits a job for req's attempt on m's login node, and returns its
// placement, named by the Remote's IDs, whose job it watches from then on.
func (r *Remote) Place(ctx context.Context, m *backend.Member, req backend.PlaceRequest) (backend.Placement, error) {
	if _, err := r.settings(m); err != nil {
		return backend.Placement{}, err
	}
	if err := r.IDs.Check(); err != nil {
		return backend.Placement{}, err
	}
	n, err := r.login(m)
	if err != nil {
		return backend.Placement{}, err
	}
	pl, err := r.Login.PlaceJob(ctx, m, req)
	if err != nil {
		return backend.Placement{}, err
	}
	p, err := r.IDs.Placement(pl.Scope, pl.Placement)
	if err != nil {
		return backend.Placement{}, err
	}
	n.poll.watch(p.ID, p.Attempt)
	return p, nil
}

// Find returns the attempt's placement on m's login node, as the Driver
// there finds it, named by the Remote's IDs.
func (r *Remote) Find(ctx context.Context, m *backend.Member, attempt string) (backend.Placement, bool, error) {
	if _, err := r.settings(m); err != nil {
		return backend.Placement{}, false, err
	}
	if err := r.IDs.Check(); err != nil {
		return backend.Placement{}, false, err
	}
	n, err := r.login(m)
	if err != nil {
		return backend.Placement{}, false, err
	}
	pl, found, err := r.Login.FindJob(ctx, m, attempt)
	if err != nil || !found {
		return backend.Placement{}, false, err
	}
	p, err := r.IDs.Placement(pl.Scope, pl.Placement)
	if err != nil {
		return backend.Placement{}, false, err
	}
	n.poll.watch(p.ID, p.Attempt)
	return p, true, nil
}

// Check says what has become of a placement's job, from the snapshot of
// m's login node, at most 15 seconds old: as the Driver there says, or
// Unknown with the error that says why it can't, as one on another
// cluster than the scheduler there reaches now
// (problems.SchedulerPlacementElsewhere). A job that is Dead is no longer
// watched.
func (r *Remote) Check(ctx context.Context, m *backend.Member, p backend.Placement) (backend.Status, error) {
	unknown := backend.Status{State: backend.Unknown}
	if _, err := r.settings(m); err != nil {
		return unknown, err
	}
	if _, _, ok := parseID(p.ID); !ok {
		return unknown, fmt.Errorf("batch: %q isn't the ID of a batch job's placement", p.ID)
	}
	n, err := r.login(m)
	if err != nil {
		return unknown, err
	}
	c, ok, err := n.poll.status(ctx, p.ID, p.Attempt, time.Time{})
	switch {
	case err != nil:
		return unknown, err
	case !ok:
		return unknown, fmt.Errorf("batch: the login node said nothing of %s", p.ID)
	case c.Err == nil && c.Status.State == backend.Dead:
		n.poll.forget(p.ID)
	}
	return c.Status, c.Err
}

// ref returns the job of p, a placement on the cluster m's login node's
// scheduler reaches now: on another, problems.SchedulerPlacementElsewhere.
func (r *Remote) ref(ctx context.Context, m *backend.Member, p backend.Placement) (Ref, error) {
	s, err := r.settings(m)
	if err != nil {
		return Ref{}, err
	}
	if _, _, ok := parseID(p.ID); !ok {
		return Ref{}, fmt.Errorf("batch: %q isn't the ID of a batch job's placement", p.ID)
	}
	scope, err := r.Login.Scope(ctx, m)
	if err != nil {
		return Ref{}, err
	}
	id, err := r.IDs.Job(p, scope, s.Host)
	if err != nil {
		return Ref{}, err
	}
	return Ref{Attempt: p.Attempt, Scope: scope, ID: id}, nil
}

// Cancel withdraws a placement, as the Driver on m's login node does.
func (r *Remote) Cancel(ctx context.Context, m *backend.Member, p backend.Placement) error {
	ref, err := r.ref(ctx, m, p)
	if err != nil {
		return err
	}
	return r.Login.CancelJob(ctx, m, ref)
}

// Forget removes what the Driver on m's login node keeps of a placement
// whose job has ended, as it does, and stops watching it.
func (r *Remote) Forget(ctx context.Context, m *backend.Member, p backend.Placement) error {
	ref, err := r.ref(ctx, m, p)
	if err != nil {
		return err
	}
	if err := r.Login.ForgetJob(ctx, m, ref); err != nil {
		return err
	}
	n, err := r.login(m)
	if err != nil {
		return err
	}
	n.poll.forget(p.ID)
	return nil
}

// hostIsolation returns isolation_not_built for a member that names
// isolation other than the host's, which a scheduler's members run jobs
// with, as the user, by default.
func hostIsolation(m *backend.Member) error {
	if m.Isolation != "" && m.Isolation != "host" {
		return problems.IsolationNotBuilt.Problem(problems.Params{"member": m.Name, "isolation": m.Isolation, "has_isolation": true})
	}
	return nil
}
