package batch

import (
	"cmp"
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/parallelworks/foundation/problem"

	"github.com/parallelworks/meridian/backend"
)

// maxEstimates is the most estimates the driver keeps: past it, those it
// has, but those in flight, go.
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
		if len(e.m) >= maxEstimates {
			for k, old := range e.m {
				select {
				case <-old.done:
					delete(e.m, k)
				default:
				}
			}
		}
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
// which its settings, its directives, its resources and its walltime
// are, and nothing that differs from one of a member's jobs to another,
// as its name and its directory.
func estimateKey(job *Job) string {
	s, r := job.Settings, job.Resources
	parts := []string{
		s.Partition, s.Account, s.QOS, s.Reservation, strconv.Itoa(s.Nodes), strconv.FormatBool(s.Exclusive), s.GPUType,
		strconv.FormatInt(job.WalltimeSeconds, 10), strconv.FormatInt(r.MilliCPU, 10), strconv.FormatInt(r.Memory, 10), strconv.Itoa(r.GPU),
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
	return d.estimates.get(ctx, estimateKey(job), d.timing.now, d.timing.estimate, d.timing.failed, d.timing.refresh, func(ctx context.Context) (time.Time, error) {
		return d.Scheduler.Estimate(ctx, job)
	})
}

// partitionNodes returns what the partition named's nodes have, kept for a
// while, as its partition is.
func (d *Driver) partitionNodes(ctx context.Context, name string) ([]Node, error) {
	d.init()
	d.partsMu.Lock()
	c := d.nodes[name]
	if c == nil {
		c = new(cached[[]Node])
		d.nodes[name] = c
	}
	d.partsMu.Unlock()
	return c.get(ctx, d.timing.facts, d.timing.failed, d.timing.refresh, func(ctx context.Context) ([]Node, error) {
		return d.Scheduler.Nodes(ctx, name)
	})
}

// An offer is what a member offers a job of a resource, and whether it
// is known: one that isn't, the scheduler decides.
type offer struct {
	value int64
	known bool
}

// nodeOffers returns what the partition p's nodes offer a job of m, with
// the settings s, of each resource, a node, as a job's cpu, memory and gpu
// are a node's: the most any of them has, of CPUs as MilliCPU, of memory,
// and of GPUs of s's GPU type, or of any where it names none, but for
// what p allows a job of a node, MaxCPUsPerNode, MaxMemPerNode, and
// MaxMemPerCPU of each CPU it allows. A resource a node doesn't say is
// one the scheduler decides, as it is of a partition of no nodes.
func nodeOffers(s *Settings, p Partition, nodes []Node) (cpu, memory, gpu offer) {
	cpu, memory, gpu = offer{known: len(nodes) > 0}, offer{known: len(nodes) > 0}, offer{known: len(nodes) > 0}
	capped := func(v, limit int64) int64 {
		if limit > 0 {
			return min(v, limit)
		}
		return v
	}
	for _, n := range nodes {
		cpus := capped(n.CPUs, p.MaxCPUsPerNode)
		cpu.known = cpu.known && n.KnownCPUs
		cpu.value = max(cpu.value, cpus*1000)
		mem := capped(n.Memory, p.MaxMemPerNode)
		if p.MaxMemPerCPU > 0 {
			mem = min(mem, cpus*p.MaxMemPerCPU)
		}
		memory.known = memory.known && n.KnownMemory && (p.MaxMemPerCPU == 0 || n.KnownCPUs)
		memory.value = max(memory.value, mem)
		var gpus int64
		for typ, count := range n.GPUs {
			if s.GPUType == "" || typ == s.GPUType {
				gpus += count
			}
		}
		gpu.known = gpu.known && n.KnownGPUs
		gpu.value = max(gpu.value, gpus)
	}
	return cpu, memory, gpu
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
