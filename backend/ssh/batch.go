package ssh

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/backend/hostproto"
	"github.com/parallelworks/meridian/backend/ssh/internal/sshconn"
	"github.com/parallelworks/meridian/internal/lru"
	"github.com/parallelworks/meridian/problems"
)

// A Batch is the coordinator's driver of a scheduler's members whose login
// node is another host, as a member's host setting names it: a
// batch.Remote, whose Login is meridian host on the login node, which runs
// the scheduler's Driver there (backend/batch), and which the Batch reaches
// as the Driver reaches a host, over the Driver's connections, with its
// binaries, its tries and its handling of what goes wrong, from which it
// differs only in what it asks meridian host. The login node is reached
// as its host setting alone says, as ssh would reach it: a user, a port or
// a jump host is the user's ssh_config's.
//
// A login node is known by the keyed hash of its host (Driver.Key), never
// the host in the clear, the same for every member of the same login node,
// of whichever partition, so that one snapshot of a login node's jobs
// serves them all. meridian host is given a member's settings, but its
// host, which is the coordinator's to know; it speaks of jobs by the
// scheduler's own IDs, and the cluster's name, which the Remote names
// placements by with its key, which the login node is never given.
//
// A member's workers, on its cluster's compute nodes, reach the
// coordinator through a relay on its login node (Forward): meridian host
// relay, which passes their connections on to a socket the coordinator
// forwards there. A member's key (MemberKey), which names its relay, its
// socket and its address file, is batch- and the keyed hash of its host
// and of where its relay listens, so that the members of one login node
// that listen alike share one relay, and one whose relay listens
// elsewhere has its own, as the members of a batch.Driver's own login node
// share its listeners.
type Batch struct {
	*batch.Remote
	ssh *Driver
	// fits keeps what meridian host's probes said, for fitKeep.
	fits *fitCache
	// relays are the keys of the relays that run on each connection.
	relays relaySet
}

// NewBatch returns the Batch of the scheduler scheduler, slurm, whose
// members' settings settings decodes, as the scheduler's own Settings
// does, which reaches login nodes through d, and names placements by
// key, as a batch.Driver of the coordinator's own login node does: at
// least batch.MinKeyLen bytes, the same for every replica, and kept.
func NewBatch(d *Driver, scheduler string, key []byte, settings func(member string, raw jsontext.Value) (*batch.Settings, error)) *Batch {
	b := &Batch{ssh: d, fits: &fitCache{}}
	b.Remote = &batch.Remote{Login: batchLogin{b}, Settings: settings, IDs: &batch.IDs{Scheduler: scheduler, Key: key}}
	return b
}

// target returns the host m's host setting names, which only the user's
// ssh_config says how to reach.
func (b *Batch) target(m *backend.Member) (sshconn.Target, error) {
	s, err := b.Settings(m.Name, m.Settings)
	if err != nil {
		return sshconn.Target{}, err
	}
	if s.Host == "" {
		return sshconn.Target{}, fmt.Errorf("ssh: %s names no login node", m.Name)
	}
	return sshconn.Target{Host: s.Host}, nil
}

// MemberKey returns m's key: batch- and the keyed hash of its login node
// and of where its relay listens, its network and its ports, which says
// nothing of them in the clear, the same for every member of the same
// login node that listens alike.
func (b *Batch) MemberKey(m *backend.Member) (string, error) {
	t, err := b.target(m)
	if err != nil {
		return "", err
	}
	s, err := b.Settings(m.Name, m.Settings)
	if err != nil {
		return "", err
	}
	network := ""
	if s.Relay.Network.IsValid() {
		network = s.Relay.Network.String()
	}
	h, err := b.ssh.hash("batch relay", fmt.Sprintf("%s\x00%s\x00%d-%d", t.Host, network, s.Relay.FirstPort, s.Relay.LastPort))
	if err != nil {
		return "", err
	}
	return "batch-" + h, nil
}

// loginKey returns the key of m's login node: login- and the keyed hash of
// its host, the same for every member of the same login node, by which
// the Remote keeps one snapshot of its jobs.
func (b *Batch) loginKey(m *backend.Member) (string, error) {
	t, err := b.target(m)
	if err != nil {
		return "", err
	}
	h, err := b.ssh.hash("batch", t.Host)
	if err != nil {
		return "", err
	}
	return "login-" + h, nil
}

// schedulerMember is what meridian host is given of m, a scheduler's
// member: what an ssh member gives of itself (hostMember), and its
// settings, but its host setting, which names the login node, and which
// the scheduler's Driver there, whose own login node it is, must not see
// as another's.
func schedulerMember(m *backend.Member) (*backend.Member, error) {
	out := hostMember(m)
	if len(m.Settings) == 0 {
		return out, nil
	}
	var keys map[string]jsontext.Value
	if err := jsonv2.Unmarshal(m.Settings, &keys); err != nil {
		return nil, fmt.Errorf("ssh: the member's settings aren't a mapping: %w", err)
	}
	delete(keys, "host")
	settings, err := jsonv2.Marshal(keys, jsonv2.Deterministic(true))
	if err != nil {
		return nil, err
	}
	out.Settings = settings
	return out, nil
}

// A batchLogin is a Batch's batch.Login: meridian host on a member's
// login node, an exec session for each call.
type batchLogin struct{ b *Batch }

func (l batchLogin) MemberKey(m *backend.Member) (string, error) { return l.b.loginKey(m) }

// request returns what meridian host is asked of m, with what more adds.
func request(m *backend.Member, more func(*hostproto.Request)) func(*host) (*hostproto.Request, error) {
	return func(*host) (*hostproto.Request, error) {
		hm, err := schedulerMember(m)
		if err != nil {
			return nil, err
		}
		req := &hostproto.Request{Member: hm}
		if more != nil {
			more(req)
		}
		return req, nil
	}
}

// Probe asks the scheduler's Driver on m's login node whether m can run
// the job, as the Driver's Probe does for an ssh member's host, with its
// tries; but what it said of the same member and demand within fitKeep, it
// says again, without a session: the coordinator probes a member as it
// ranks it, and again as it places the job, each a session, a process of
// its own, whose Driver keeps nothing for the next, which would have the
// scheduler estimate the job twice, each estimate taking a job's ID and
// running the site's job_submit plugin, as a submission does.
//
// A member whose relay would be one more than the connection to its login
// node runs (sshconn.MaxHeld), as one of a third relay setting there, its
// Fit says can't run the job (relaysProblem), so that placement takes
// another member of its group: so it does once its relay could run, as
// one of the others has let its own go.
func (l batchLogin) Probe(ctx context.Context, m *backend.Member, demand backend.Demand) (backend.Fit, error) {
	t, err := l.b.target(m)
	if err != nil {
		return fitOf(err)
	}
	hm, err := schedulerMember(m)
	if err != nil {
		return backend.Fit{}, err
	}
	key, err := l.b.MemberKey(m)
	if err != nil {
		return backend.Fit{}, err
	}
	fit, err := l.b.ssh.probe(ctx, t, &hostproto.Request{Member: hm, Demand: hostproto.DemandOf(demand)}, demand.Tries, l.b.fits)
	if err != nil || fit.Problem != nil {
		return fit, err
	}
	// The probe has reached the login node: its connection is the pool's.
	if conn, err := l.b.ssh.connect(ctx, t); err == nil && !l.b.relays.room(conn, key) {
		return fitOf(relaysProblem(m))
	}
	return fit, nil
}

// PlaceJob submits the attempt's job on m's login node, through meridian
// host, which chooses the run's directory, in the home the cluster's nodes
// share, and is given the bootstrap token once it has hardened itself, as
// the Driver's Place gives a host's; the job's worker reaches the
// coordinator through the relay whose address file the endpoint names
// (Endpoint).
func (l batchLogin) PlaceJob(ctx context.Context, m *backend.Member, req backend.PlaceRequest) (batch.Placed, error) {
	t, err := l.b.target(m)
	if err != nil {
		return batch.Placed{}, err
	}
	msg, h, err := l.b.ssh.run(ctx, t, nil, hostproto.OpPlace, request(m, func(r *hostproto.Request) {
		r.Place = &hostproto.Place{
			Attempt: req.Attempt, Name: req.Name,
			Coordinator:    hostproto.Endpoint{Address: req.Coordinator.Address, AddressFile: req.Coordinator.AddressFile, KeyHash: req.Coordinator.KeyHash},
			BootstrapToken: req.BootstrapToken, TimeoutSeconds: req.TimeoutSeconds, Resources: req.Resources,
			TraceParent: req.TraceParent, Run: req.Run, Store: l.b.ssh.Store, Root: req.Root, Path: req.Path,
		}
	}))
	if err != nil {
		return batch.Placed{}, err
	}
	placed, err := placedOf(msg, req.Attempt)
	if err != nil {
		return batch.Placed{}, err
	}
	l.b.ssh.setScope(h, msg.Scope)
	return placed, nil
}

// placedOf returns the placement of the attempt that msg, meridian host's
// place or find, gives: one of the attempt, of a job's ID, on a cluster,
// or else none, an error, as a placement of an ID that isn't a job's
// could never be checked or cancelled.
func placedOf(msg *hostproto.Message, attempt string) (batch.Placed, error) {
	if msg.Placement == nil || msg.Placement.Attempt != attempt || !batch.ValidJob(msg.Placement.ID) || msg.Scope == "" {
		return batch.Placed{}, errors.New("ssh: meridian host gave no placement of the attempt, no job's ID, or no cluster")
	}
	return batch.Placed{Placement: *msg.Placement, Scope: msg.Scope}, nil
}

// FindJob returns the attempt's placement on m's login node, as the
// scheduler's Driver there finds it: the cluster's job IDs, and the
// submissions in the home its nodes share, are the same from each of its
// login nodes.
func (l batchLogin) FindJob(ctx context.Context, m *backend.Member, attempt string) (batch.Placed, bool, error) {
	t, err := l.b.target(m)
	if err != nil {
		return batch.Placed{}, false, err
	}
	msg, h, err := l.b.ssh.run(ctx, t, nil, hostproto.OpFind, request(m, func(r *hostproto.Request) { r.Attempt = attempt }))
	if err != nil || !msg.Found {
		return batch.Placed{}, false, err
	}
	placed, err := placedOf(msg, attempt)
	if err != nil {
		return batch.Placed{}, false, err
	}
	l.b.ssh.setScope(h, msg.Scope)
	return placed, true, nil
}

// Scope says which cluster the scheduler on m's login node reaches, as
// meridian host said it over the connection that reaches it now within
// scopeKeep, as each status says it; or else as a status that asks about
// no job says it: once for each connection, whose host can be another
// than the last's, and again once what it said is older, or a call found
// it changed.
func (l batchLogin) Scope(ctx context.Context, m *backend.Member) (string, error) {
	t, err := l.b.target(m)
	if err != nil {
		return "", err
	}
	conn, h, err := l.b.ssh.learned(ctx, t)
	if err != nil {
		return "", err
	}
	if scope := l.b.ssh.scopeOf(h); scope != "" {
		return scope, nil
	}
	msg, h, err := l.b.ssh.run(ctx, t, conn, hostproto.OpStatus, request(m, nil))
	if err != nil {
		return "", err
	}
	if msg.Scope == "" {
		return "", errors.New("ssh: meridian host's status said no cluster")
	}
	l.b.ssh.setScope(h, msg.Scope)
	return msg.Scope, nil
}

// Statuses asks the scheduler's Driver on m's login node what has become
// of jobs, in a session for each hostproto.MaxPlacements of them, which
// asks the scheduler about them all at once. What each says of a job is
// the job's own: a problem, or an error, of one leaves the others be.
func (l batchLogin) Statuses(ctx context.Context, m *backend.Member, jobs []batch.Watched) ([]batch.Checked, error) {
	// A status names one cluster, which its placements are all on.
	if len(jobs) > 0 && slices.ContainsFunc(jobs, func(j batch.Watched) bool { return j.Scope != jobs[0].Scope }) {
		return nil, errors.New("ssh: a status of jobs on more than one cluster")
	}
	t, err := l.b.target(m)
	if err != nil {
		return nil, err
	}
	out := make([]batch.Checked, 0, len(jobs))
	for chunk := range slices.Chunk(jobs, hostproto.MaxPlacements) {
		msg, h, err := l.b.ssh.run(ctx, t, nil, hostproto.OpStatus, request(m, func(r *hostproto.Request) {
			r.Scope = chunk[0].Scope
			for _, j := range chunk {
				r.Placements = append(r.Placements, hostproto.Job{Attempt: j.Attempt, ID: j.ID, Ended: j.Ended, Stuck: j.Stuck})
			}
		}))
		if err != nil {
			return nil, err
		}
		got, err := checkedOf(chunk, msg)
		if err != nil {
			return nil, err
		}
		for i := range got {
			got[i].Err = elsewhere(got[i].Err, t)
		}
		l.b.ssh.setScope(h, msg.Scope)
		out = append(out, got...)
	}
	return out, nil
}

// checkedOf returns what msg, meridian host's status, says of each of
// jobs, which it was asked about: one answer for each, in order, each of
// the job asked about in its place, or else none, an error, since which
// job an answer is of nothing says.
func checkedOf(jobs []batch.Watched, msg *hostproto.Message) ([]batch.Checked, error) {
	if len(msg.Statuses) != len(jobs) {
		return nil, fmt.Errorf("ssh: meridian host's status said %d statuses of %d placements", len(msg.Statuses), len(jobs))
	}
	out := make([]batch.Checked, len(jobs))
	for i, s := range msg.Statuses {
		if s.ID != jobs[i].ID {
			return nil, fmt.Errorf("ssh: meridian host's status said %q in the place of job %s", s.ID, jobs[i].ID)
		}
		c := batch.Checked{ID: s.ID, Status: backend.Status{State: backend.Unknown}, Ended: s.Ended, Stuck: s.Stuck}
		if s.Status != nil {
			c.Status = s.Status.Status()
		}
		switch {
		case s.Problem != nil:
			c.Err = s.Problem
		case s.Error != "":
			c.Err = fmt.Errorf("ssh: meridian host status: %s", problems.EscapeControl(s.Error))
		case s.Status == nil:
			c.Err = errors.New("ssh: meridian host's status gave no status of a placement")
		}
		out[i] = c
	}
	return out, nil
}

// CancelJob withdraws the job r on m's login node, as the scheduler's
// Driver there does.
func (l batchLogin) CancelJob(ctx context.Context, m *backend.Member, r batch.Ref) error {
	return l.end(ctx, m, r, hostproto.OpCancel)
}

// ForgetJob removes what the scheduler's Driver on m's login node keeps of
// the job r, once it has ended, as it does.
func (l batchLogin) ForgetJob(ctx context.Context, m *backend.Member, r batch.Ref) error {
	return l.end(ctx, m, r, hostproto.OpForget)
}

// end does op, cancel or forget, to the job r on m's login node. One the
// login node says is on another cluster than its scheduler reaches has
// the Batch learn which it reaches again.
func (l batchLogin) end(ctx context.Context, m *backend.Member, r batch.Ref, op string) error {
	t, err := l.b.target(m)
	if err != nil {
		return err
	}
	_, h, err := l.b.ssh.run(ctx, t, nil, op, request(m, func(req *hostproto.Request) {
		req.Placement = &backend.Placement{Attempt: r.Attempt, ID: r.ID}
		req.Scope = r.Scope
	}))
	if p := asProblem(err); p != nil && p.Code == problems.SchedulerPlacementElsewhere.Code() {
		l.b.ssh.setScope(h, "")
	}
	return elsewhere(err, t)
}

// elsewhere returns err, but for meridian host's
// problems.SchedulerPlacementElsewhere, which names the login node by its
// own name, the same of the host the member names, t's, as the Remote's
// own is: a member's host is how the user knows its login node.
func elsewhere(err error, t sshconn.Target) error {
	if p := asProblem(err); p != nil && p.Code == problems.SchedulerPlacementElsewhere.Code() {
		return problems.SchedulerPlacementElsewhere.Problem(problems.Params{"host": t.Host})
	}
	return err
}

// scopeKeep is how long what meridian host said of the cluster its
// scheduler reaches is taken for it: as long as a snapshot of the login
// node's jobs is, each of whose refreshes says it again, so that a cluster
// that changed on a connection, as where the user's SLURM_CONF did, is
// learned again by the next, though the jobs it takes to be on another
// cluster ask the login node nothing.
const scopeKeep = 15 * time.Second

// scopeOf returns the cluster the scheduler on the host h reaches, as its
// meridian host said it within scopeKeep, or "" where it hasn't.
func (d *Driver) scopeOf(h *host) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if time.Since(h.scopeAt) >= scopeKeep {
		return ""
	}
	return h.scope
}

// setScope keeps scope as the cluster the scheduler on the host h reaches,
// or forgets it for "".
func (d *Driver) setScope(h *host, scope string) {
	if h == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	h.scope, h.scopeAt = scope, time.Now()
}

// fitKeep is how long a Batch keeps what meridian host's probe said of a
// member and a demand: as long as the scheduler's Driver keeps its
// estimate of when the scheduler would start a job.
const fitKeep = 30 * time.Second

// maxFits is how many probes' answers a fitCache keeps: past it, it
// forgets the one it kept longest ago.
const maxFits = 1024

// A fitCache keeps what meridian host's probes said, by the host and what
// was asked, for fitKeep. A nil one keeps nothing.
type fitCache struct {
	mu   sync.Mutex
	fits lru.Cache[string, keptFit]
}

type keptFit struct {
	fit backend.Fit
	at  time.Time
}

// key is what keeps the answer to req on t's host apart from others: all
// it asks, but the attempts parked, which a scheduler's member ignores.
func (c *fitCache) key(t sshconn.Target, req *hostproto.Request) (string, bool) {
	r := *req
	if r.Demand != nil {
		d := *r.Demand
		d.Parked = nil
		r.Demand = &d
	}
	data, err := jsonv2.Marshal(&r, jsonv2.Deterministic(true))
	if err != nil {
		return "", false
	}
	return identity(t) + "\x00" + string(data), true
}

// get returns what was said of req on t's host within fitKeep.
func (c *fitCache) get(t sshconn.Target, req *hostproto.Request) (backend.Fit, bool) {
	if c == nil {
		return backend.Fit{}, false
	}
	key, ok := c.key(t, req)
	if !ok {
		return backend.Fit{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	k, ok := c.fits.Get(key)
	if !ok || time.Since(k.at) >= fitKeep {
		return backend.Fit{}, false
	}
	return k.fit, true
}

// put keeps fit, what was said of req on t's host.
func (c *fitCache) put(t sshconn.Target, req *hostproto.Request, fit backend.Fit) {
	if c == nil {
		return
	}
	key, ok := c.key(t, req)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fits.Put(key, keptFit{fit: fit, at: time.Now()})
	for c.fits.Len() > maxFits {
		c.fits.RemoveOldest()
	}
}
