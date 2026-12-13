package batch

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/parallelworks/foundation/problem"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/problems"
)

// maxEstimates is the most estimates the driver keeps: past it, those
// that are past their while go, and then the oldest, but those in flight.
const maxEstimates = 256

// estimates are the scheduler's estimates of when it would start a job, by
// what decides one (estimateKey): each kept for timing.estimate, or a
// failure to get one for timing.failed, and asked by one caller at a time,
// whose answer the others wait for. The coordinator probes a member as it
// ranks a job's members, and again as it places the job, which the
// first's estimate answers.
type estimates struct {
	mu sync.Mutex
	m  map[string]*estimateEntry
}

// An estimateEntry is an estimate, or the try in flight for one.
type estimateEntry struct {
	// done is closed once the try ends, with start, or err, at at.
	done  chan struct{}
	start time.Time
	err   error
	at    time.Time
}

// get returns the estimate key keys, kept for keep, or a failure to get
// one, kept for failed, or else what fetch, which one caller at a time
// runs, bounded by bound, and which a caller that stops waiting doesn't
// cancel, gives. A refusal (*Rejected), or a problem, is kept as an
// estimate is.
func (e *estimates) get(ctx context.Context, key string, now func() time.Time, keep, failed, bound time.Duration, fetch func(context.Context) (time.Time, error)) (time.Time, error) {
	e.mu.Lock()
	entry := e.m[key]
	if entry != nil {
		select {
		case <-entry.done:
			if now().Sub(entry.at) >= entry.keep(keep, failed) {
				entry = nil
			}
		default:
		}
	}
	if entry == nil {
		e.evict(now(), keep, failed)
		entry = &estimateEntry{done: make(chan struct{})}
		e.m[key] = entry
		go func() {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
			defer cancel()
			start, err := fetch(ctx)
			e.mu.Lock()
			entry.start, entry.err, entry.at = start, err, now()
			e.mu.Unlock()
			close(entry.done)
		}()
	}
	e.mu.Unlock()
	select {
	case <-entry.done:
	case <-ctx.Done():
		return time.Time{}, ctx.Err()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return entry.start, entry.err
}

// evict makes room for an estimate, where maxEstimates are kept: those
// past their while, at now, go, and then the oldest, until there is room;
// none in flight goes, as its callers wait for it. Its caller holds the
// lock.
func (e *estimates) evict(now time.Time, keep, failed time.Duration) {
	if len(e.m) < maxEstimates {
		return
	}
	type ended struct {
		key string
		at  time.Time
	}
	var done []ended
	for k, entry := range e.m {
		select {
		case <-entry.done:
			if now.Sub(entry.at) >= entry.keep(keep, failed) {
				delete(e.m, k)
			} else {
				done = append(done, ended{k, entry.at})
			}
		default:
		}
	}
	slices.SortFunc(done, func(a, b ended) int { return a.at.Compare(b.at) })
	for _, old := range done {
		if len(e.m) < maxEstimates {
			return
		}
		delete(e.m, old.key)
	}
}

// keep is how long the entry, which has ended, is kept: keep for an
// estimate, a refusal or a problem, which another try won't change soon,
// and failed for a failure that passes. Its caller holds the lock.
func (entry *estimateEntry) keep(keep, failed time.Duration) time.Duration {
	if _, ok := errors.AsType[*Rejected](entry.err); entry.err == nil || ok {
		return keep
	}
	if _, ok := errors.AsType[*problem.Problem](entry.err); ok {
		return keep
	}
	return failed
}

// estimateKey is what decides the scheduler's estimate of when it would
// start job, of a member's settings s: what it submits the job with,
// which its settings, its directives, its resources and its walltime, as
// it is asked for, rounded up to unit seconds, are, and nothing that
// differs from one of a member's jobs to another, as its name and its
// directory.
func estimateKey(job *Job, unit int64) string {
	s, r := job.Settings, job.Resources
	unit = max(unit, 1)
	parts := []string{
		s.Partition, s.Account, s.QOS, s.Reservation, strconv.Itoa(s.Nodes), strconv.FormatBool(s.Exclusive), strconv.FormatBool(s.Oversubscribe), strconv.Itoa(s.CPUsPerTask), s.GPUType,
		strconv.FormatInt((job.WalltimeSeconds+unit-1)/unit, 10), strconv.FormatInt(r.MilliCPU, 10), strconv.FormatInt(r.Memory, 10), strconv.Itoa(r.GPU),
	}
	for _, d := range s.Directives {
		parts = append(parts, strings.Join(d.Args, "\x01"))
	}
	return strings.Join(parts, "\x00")
}

// estimate returns when the scheduler would start job, as it says, kept
// for a while (estimates).
func (d *Driver) estimate(ctx context.Context, job *Job) (time.Time, error) {
	d.init()
	return d.estimates.get(ctx, estimateKey(job, d.Scheduler.WalltimeUnit()), d.timing.now, d.timing.estimate, d.timing.failed, d.timing.refresh, func(ctx context.Context) (time.Time, error) {
		return d.Scheduler.Estimate(ctx, job)
	})
}

// partitionNodes returns what the partition p's nodes have, kept for a
// while, by its name, as its partition is.
func (d *Driver) partitionNodes(ctx context.Context, p Partition) ([]Node, error) {
	d.init()
	d.partsMu.Lock()
	c := d.nodes[p.Name]
	if c == nil {
		c = new(cached[[]Node])
		d.nodes[p.Name] = c
	}
	d.partsMu.Unlock()
	return c.get(ctx, d.timing.facts, d.timing.failed, d.timing.refresh, func(ctx context.Context) ([]Node, error) {
		return d.Scheduler.Nodes(ctx, p)
	})
}

// resourceNames are a job's resources, as resources_exceed_member names
// them, in the order nodeProblem takes them.
var resourceNames = [3]string{"cpu", "memory", "gpu"}

// nodeProblem returns resources_exceed_member, of m, where no node of the
// partition p, of nodes, offers a job of m's settings s all that asks
// asks of a node, of CPUs in thousandths, memory and GPUs, 0 for what it
// doesn't ask, as a job's resources are each node's; or nil where one
// does. A node offers its CPUs, but for MaxCPUsPerNode, its memory, but
// for what it keeps for the system where the partition gives jobs memory
// (memory), for MaxMemPerNode, and for MaxMemPerCPU of each CPU it
// offers, and its GPUs of s's type, or of any where it names none; what
// it doesn't say is unknown, and the scheduler decides it, as it does of
// a partition of no nodes. A drained or down node counts, as one that
// comes back.
//
// The problem names a resource and an offer a node makes that the job
// can't take: the first, of cpu, memory and gpu, that no node has enough
// of, with the most any node has; or else, where each fits some node but
// none holds them all, the first that some node holding all the job's
// other asks has any of, with the most such a node has, as of a job of
// much memory and a GPU, where the nodes of GPUs have little memory: the
// memory a node with the GPU offers.
func nodeProblem(m *backend.Member, s *Settings, p Partition, nodes []Node, memory bool, asks [3]int64) *problem.Problem {
	if len(nodes) == 0 {
		return nil
	}
	capped := func(v, limit int64) int64 {
		if limit > 0 {
			return min(v, limit)
		}
		return v
	}
	type offer struct {
		value [3]int64
		known [3]bool
	}
	offers := make([]offer, len(nodes))
	for i, n := range nodes {
		cpus := capped(n.CPUs, p.MaxCPUsPerNode)
		mem := n.Memory
		if memory {
			mem -= n.MemSpec
		}
		mem = capped(mem, p.MaxMemPerNode)
		if p.MaxMemPerCPU > 0 {
			mem = min(mem, cpus*p.MaxMemPerCPU)
		}
		var gpus int64
		for typ, c := range n.GPUs {
			if s.GPUType == "" || typ == s.GPUType {
				gpus += c
			}
		}
		offers[i] = offer{
			value: [3]int64{cpus * 1000, mem, gpus},
			known: [3]bool{n.KnownCPUs, n.KnownMemory && (p.MaxMemPerCPU == 0 || n.KnownCPUs), n.KnownGPUs},
		}
	}
	fits := func(o offer, r int) bool { return asks[r] == 0 || !o.known[r] || o.value[r] >= asks[r] }
	holds := func(o offer, but int) bool {
		for r := range asks {
			if r != but && !fits(o, r) {
				return false
			}
		}
		return true
	}
	for _, o := range offers {
		if holds(o, -1) {
			return nil
		}
	}
	exceeds := func(r int, most int64) *problem.Problem {
		return problems.ResourcesExceedMember.Problem(problems.Params{"member": m.Name, "resource": resourceNames[r], "asks": asks[r], "offers": most})
	}
	for r := range asks {
		if asks[r] > 0 && !slices.ContainsFunc(offers, func(o offer) bool { return fits(o, r) }) {
			var most int64
			for _, o := range offers {
				most = max(most, o.value[r])
			}
			return exceeds(r, most)
		}
	}
	first := -1
	for r := range asks {
		if asks[r] == 0 {
			continue
		}
		var most int64
		for _, o := range offers {
			if holds(o, r) {
				most = max(most, o.value[r])
			}
		}
		if most > 0 {
			return exceeds(r, most)
		}
		if first < 0 {
			first = r
		}
	}
	return exceeds(first, 0)
}

// estimateJob returns the job Place would submit for demand on m, of the
// settings s, with the Fit fit, to the cluster info names, whose script
// runs the binary at path: but in the driver's directory, as its working
// directory and its output's, which sbatch --test-only doesn't check, in
// place of a submission's, which Place makes only as it submits.
func (d *Driver) estimateJob(m *backend.Member, s *Settings, fit backend.Fit, demand backend.Demand, info *Info, path string) *Job {
	return &Job{
		Name: "meridian-estimate", Dir: d.Dir, Script: Script(path, d.Dir), Environ: d.environ(),
		WalltimeSeconds: walltime(m, s, cmp.Or(demand.TimeoutSeconds, fit.DefaultTimeoutSeconds)),
		Resources:       demand.Resources, Settings: s, Cluster: info.Cluster,
	}
}
