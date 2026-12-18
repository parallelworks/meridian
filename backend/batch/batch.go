// Package batch is what the slurm and pbs backends share: a
// backend.Driver over a batch scheduler's commands on the login node that
// Meridian runs on (Scheduler). For each attempt it submits a job whose
// script runs meridian batch, from a directory of its own in the home the
// cluster's nodes share, and it learns how each job went from the
// scheduler and from the records meridian batch keeps there. A Remote is
// the coordinator's backend.Driver of a login node it drives from another
// machine, through a Driver there (Login), as the ssh backend's meridian
// host runs one.
//
// # Submissions
//
// An attempt's submissions are Driver.Dir's <attempt>/<n>/, n counting
// them from 1, each made with mkdir, which is atomic on NFS too. Each
// holds what Place writes before it submits (spec.json, and the bootstrap
// token in token, which only the user can read), the job's ID once the
// scheduler has given it (job), whether Cancel withdrew it (withdrawn),
// what meridian batch records on the compute node (started.json,
// term.json, exit.json), and the job's output (out). The token is never in
// the job's script or its environment, which the scheduler keeps.
//
// # Placements
//
// A placement's ID is <kind>:<scope tag>/<id>: the kind job for a batch
// job; the tag a keyed hash of the cluster the job is on, whose IDs are
// the same from each of its login nodes; and the scheduler's job ID. Later
// kinds, as a worker on the login node itself, route by the kind. The
// Driver's PlaceJob, FindJob, Statuses, CancelJob and ForgetJob speak of a
// job by the scheduler's own ID and its cluster's name (Ref), with no key;
// IDs name them in placements' IDs, with the coordinator's, over the
// Driver of this machine's login node (Place, Find, Check, Cancel,
// Forget), and over a Remote of another's, whose Driver runs there, in
// meridian host, and never holds the key.
//
// # Asking the scheduler
//
// The coordinator checks every unclaimed or lapsed attempt each heartbeat
// period. So Check reads a snapshot of the cluster at most 15 seconds old
// (Driver.poll), which one command, made by one caller at a time, gives
// for every job the driver watches, in chunks of 500; then the records of
// those the scheduler no longer lists; then the scheduler's accounting,
// where the cluster keeps it, for those whose records don't say how they
// ended, or say only that the worker exited once the job was signalled,
// which the scheduler may have done at its time limit, for its memory, or
// as its node failed. A job that is gone, whose records don't say how it
// ended, is Unknown for two minutes, the time NFS can take to show a new
// file.
package batch

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/parallelworks/foundation/problem"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/problems"
)

// defaultMarginSeconds is a scheduler member's margin unless it sets one:
// time to start the worker, run cleanups and report, before the
// allocation ends.
const defaultMarginSeconds = 300

// MinKeyLen is the shortest Driver.Key, in bytes.
const MinKeyLen = 32

// A Scheduler is a batch scheduler's commands on one cluster's login node.
// An error that is a problem says what is wrong with the cluster or the
// member; any other error is one that passes, as a busy controller, and
// is tried again.
type Scheduler interface {
	// Name is the backend's name: slurm.
	Name() string
	// Settings decodes a member's settings, refusing a key or a value it
	// doesn't take (problems.MemberSettingInvalid).
	Settings(member string, raw jsontext.Value) (*Settings, error)
	// Info says which release and cluster the commands reach. A command
	// that is missing, isn't safe to run, or is of a release it doesn't
	// support is a problem.
	Info(ctx context.Context) (*Info, error)
	// Partition returns the partition named, or the cluster's default for
	// "", and false where there is none.
	Partition(ctx context.Context, name string) (Partition, bool, error)
	// Nodes returns what each node of the partition p has, which Probe
	// offers a job where its member doesn't declare what it offers; or
	// none where it can't tell them, as of a partition of too many nodes
	// to read, which leaves what a job may ask to the scheduler.
	Nodes(ctx context.Context, p Partition) ([]Node, error)
	// Submit submits job, and returns its ID. A refusal that submitting
	// again won't change is a *Rejected.
	Submit(ctx context.Context, job *Job) (string, error)
	// Estimate says when the scheduler would start job, were Submit to
	// submit it now, as Submit would, without submitting it; or the zero
	// time where it gives no estimate of a job Submit would have it take,
	// as one whose nodes are drained. A refusal that Submit would get
	// too, for the same job, is a *Rejected.
	Estimate(ctx context.Context, job *Job) (time.Time, error)
	// Statuses says what the scheduler lists of the jobs ids, on a cluster
	// that keeps accounting or not: one it no longer lists is missing.
	Statuses(ctx context.Context, ids []string, accounting bool) (map[string]JobStatus, error)
	// Accounting says what the cluster's accounting has of the jobs ids,
	// where Info says it keeps it: one it doesn't have is missing.
	Accounting(ctx context.Context, ids []string) (map[string]JobStatus, error)
	// Named returns the IDs of the user's jobs of each name, as the queue
	// lists them, and as accounting has them where accounting is on.
	Named(ctx context.Context, names []string, accounting bool) (map[string][]string, error)
	// Cancel cancels a job. One that has ended, or that the scheduler no
	// longer knows, is no error.
	Cancel(ctx context.Context, id string) error
	// Allocation says which job the process runs in, and when its
	// allocation ends, as the job's environment, getenv, says or the
	// scheduler does: End is zero where neither says.
	Allocation(ctx context.Context, getenv func(string) string) (Allocation, error)
	// LimitEnd says when the job's allocation ends by its time limit as
	// the scheduler holds it now, which can be another than when the job
	// started, as an administrator can shorten a job's limit as it runs;
	// or zero for a job without one. Neither a cancel nor its node's
	// failure changes it.
	LimitEnd(ctx context.Context, job string) (time.Time, error)
	// WalltimeUnit is the seconds the scheduler keeps walltimes in whole
	// of, as Slurm keeps minutes, to which it rounds up the walltime a job
	// asks for.
	WalltimeUnit() int64
	// Config says which cluster the commands reach as this machine knows
	// it without asking the cluster's controller, as the path of Slurm's
	// config file does: what keeps what one cluster said apart from
	// another's, in a home two clusters' login nodes share.
	Config() string
}

// Settings are a member's settings, as its scheduler decodes them.
type Settings struct {
	// Host is the login node, an ssh alias or a host name, which a Remote
	// drives from the coordinator, as the ssh backend's Batch does over
	// SSH; "" for this machine.
	Host string
	// Partition is the partition, or a PBS queue, or "" for the cluster's
	// default.
	Partition string
	// Account, QOS and Reservation are submitted with, where set.
	Account, QOS, Reservation string
	// Nodes is how many nodes a job asks for, or 0 for the scheduler's
	// default.
	Nodes int
	// Exclusive asks for whole nodes, and Oversubscribe asks to share a
	// node's CPUs with other jobs, where the partition lets it; never both,
	// which Slurm's sbatch won't take together.
	Exclusive, Oversubscribe bool
	// CPUsPerTask fixes the CPUs of each of a job's tasks, or is 0: a job
	// whose resources: declare cpu conflicts with it. TasksPerNode is the
	// most tasks a node of a job runs, as the member's directives set them,
	// or 0 for one: a node of the job holds CPUsPerTask times it.
	CPUsPerTask, TasksPerNode int
	// GPUType is the type of GPU a job's gpu resource asks for, or "".
	GPUType string
	// WalltimeSeconds fixes the walltime asked for, or is 0.
	WalltimeSeconds int64
	// Relay is where the member's workers reach the coordinator on the
	// login node.
	Relay Relay
	// Directives are the member's own options of the submit command, in
	// the order it gives them.
	Directives []Directive
}

// A Directive is one of a member's own options of the submit command, as
// its scheduler read it. The submit command is given its Args before the
// driver's own options, so that where the two set the same thing, the
// driver's, which the command reads last, wins.
type Directive struct {
	// Text is the directive as the member gives it.
	Text string
	// Args are the submit command's arguments for it.
	Args []string
	// Sets are the resources of a job's resources: it sets, cpu, memory or
	// gpu: a job that declares one of them conflicts with it.
	Sets []string
}

// A Relay is where a member's workers reach the coordinator on the login
// node: on its private addresses in Network, or on any where Network is
// the zero Prefix; at a port from FirstPort to LastPort, or, where they
// are 0, in the scheduler's range, or any.
type Relay struct {
	Network             netip.Prefix
	FirstPort, LastPort int
}

// Info is what a cluster's scheduler says of itself.
type Info struct {
	// Version is its release, as 23.11.4.
	Version string
	// Cluster names the cluster, whose job IDs are its own.
	Cluster string
	// Accounting says whether the cluster keeps accounting, which knows
	// jobs that the queue has forgotten.
	Accounting bool
	// Controllers are the hosts of the cluster's controllers, as
	// addresses or names, whose networks the compute nodes reach.
	Controllers []string
	// FirstPort and LastPort are the ports the cluster's compute nodes
	// connect to its login nodes at, as Slurm's SrunPortRange says, which
	// a site's firewall opens; or 0 for any.
	FirstPort, LastPort int
	// MemoryConsumable says whether the scheduler gives jobs a node's
	// memory, as it gives them its CPUs, and so keeps from them what a
	// node keeps for the system (Node.MemSpec), but in a partition that
	// says otherwise (Partition.OwnSelect), where PartitionSelect says a
	// partition's own counts.
	MemoryConsumable, PartitionSelect bool
}

// A Partition is a partition, or a PBS queue.
type Partition struct {
	Name string
	// State is the scheduler's word for it, and Up whether it takes jobs.
	State string
	Up    bool
	// MaxSeconds and DefaultSeconds are its longest walltime and the one a
	// job that asks for none gets, or 0 for none.
	MaxSeconds, DefaultSeconds int64
	// MaxCPUsPerNode is the most CPUs a job gets of each node, and
	// MaxMemPerNode the most memory, in bytes, or MaxMemPerCPU the most
	// for each CPU it gets there; each 0 for no limit.
	MaxCPUsPerNode, MaxMemPerNode, MaxMemPerCPU int64
	// Nodes names its nodes, as its scheduler names a list of them, as
	// n[1-4], or "" for none.
	Nodes string
	// OwnSelect says whether the partition says itself whether its jobs
	// are given memory, which MemoryConsumable then says, in place of the
	// cluster's (Info.MemoryConsumable), where the cluster's lets it
	// (Info.PartitionSelect).
	OwnSelect, MemoryConsumable bool
}

// GivesMemory reports whether the scheduler gives jobs of p, on a cluster
// info describes, its nodes' memory: as the partition says, where it says
// and the cluster lets it, or else as the cluster says.
func (p Partition) GivesMemory(info *Info) bool {
	if p.OwnSelect && info.PartitionSelect {
		return p.MemoryConsumable
	}
	return info.MemoryConsumable
}

// A Node is what one of a partition's nodes has: its CPUs, but those it
// keeps for the system, its memory, and of it, MemSpec, what it keeps for
// the system, which its jobs are kept from only where they are given
// memory (Info.MemoryConsumable), each in bytes, and its GPUs, by their
// type, "" for those without one; each known only where its Known says.
type Node struct {
	CPUs, Memory, MemSpec int64
	GPUs                  map[string]int64
	// KnownCPUs, KnownMemory and KnownGPUs say which of them the scheduler
	// said, or could be read.
	KnownCPUs, KnownMemory, KnownGPUs bool
}

// A Job is what the driver submits.
type Job struct {
	// Name is meridian-<attempt>-<n>, by which Find finds it.
	Name string
	// Dir is its submission's directory: its working directory, where its
	// output goes.
	Dir string
	// Script is its batch script, which runs meridian batch.
	Script []byte
	// Environ is the environment it is submitted with.
	Environ []string
	// WalltimeSeconds is the walltime it asks for, or 0 for the
	// partition's default.
	WalltimeSeconds int64
	// Resources are what its job's resources: asks for.
	Resources backend.Resources
	Settings  *Settings
	// Cluster is the cluster the scheduler's commands reach, as Info said,
	// to which the job goes, and to no other.
	Cluster string
}

// A Rejected is a job the scheduler refused, for a cause that submitting
// it again won't change. Said is what it said.
type Rejected struct{ Said string }

func (r *Rejected) Error() string { return "batch: the scheduler refused the job: " + r.Said }

// A JobStatus is what a scheduler says of a job.
type JobStatus struct {
	// State is backend.Queued, Running or Dead.
	State backend.State
	// End is why a Dead job ended: backend.EndExited for one that exited,
	// or that was cancelled (Cancelled).
	End       backend.End
	Cancelled bool
	// Reason is why a Queued job waits, as the scheduler says it, and
	// Stuck whether it is one that won't change by itself.
	Reason string
	Stuck  bool
}

// An Allocation is the job a process runs in: when it started and when
// it ends, each zero where the scheduler doesn't say.
type Allocation struct {
	Job        string
	Start, End time.Time
}

// A Driver is a backend.Driver over a Scheduler, for members whose login
// node is this machine.
type Driver struct {
	Scheduler Scheduler
	// Dir is where submissions are kept: in the home the cluster's nodes
	// share, as ${XDG_STATE_HOME:-$HOME/.local/state}/meridian/batch.
	Dir string
	// Binary returns the meridian binary a job runs, at a path the compute
	// nodes see, once it has checked it, and its digest.
	Binary func() (path, digest string, err error)
	// Environ is the environment jobs are submitted with, but GODEBUG,
	// every MERIDIAN_ variable and those Withhold names: os.Environ() for
	// nil. The scheduler keeps a job's environment, and may archive it.
	Environ  []string
	Withhold []string
	// Key keys the hash that names a cluster in a placement's ID, and the
	// members' key: at least MinKeyLen bytes, the same for every replica,
	// and kept.
	Key []byte
	// RunDir chooses the run's directory for req, in the home the
	// cluster's nodes share, where the compute nodes see it, and makes
	// what of it needs making; nil takes req.RunDir as it is.
	RunDir func(req backend.PlaceRequest) (string, error)

	// interfaces are this machine's addresses (InterfaceAddresses for
	// nil), which a test gives.
	interfaces func() ([]netip.Prefix, error)

	once    sync.Once
	timing  timing
	poll    *poller
	infos   cached[*Info]
	partsMu sync.Mutex
	parts   map[string]*cached[partitionFact]
	// nodes are what each partition's nodes have, by its name, which
	// partsMu guards too.
	nodes map[string]*cached[[]Node]
	// estimates are the scheduler's estimates of when it would start a job
	// (estimate).
	estimates estimates
	// ids name the driver's placements, by its Key.
	ids     *IDs
	submits chan struct{}
	// swept is when the driver last swept (sweep), which sweepMu guards.
	sweepMu sync.Mutex
	swept   time.Time
}

var _ backend.Driver = (*Driver)(nil)

// timing is how long the driver waits for what.
type timing struct {
	// poll is the oldest snapshot Check reads (the package's Asking the
	// scheduler).
	poll time.Duration
	// grace is how long a job that is gone, whose records don't say how
	// it ended, is Unknown: NFS's attribute cache holds a directory up to
	// acdirmax, 60 seconds by default, besides the time to write.
	grace time.Duration
	// stuck is how long a job pends for a reason that won't clear before
	// it is withdrawn: a scheduler can give one for a while of a job it
	// then runs.
	stuck time.Duration
	// facts is how long Info, partitions and their nodes are kept, and
	// failed how long a failure to get them, or an estimate, is.
	facts, failed time.Duration
	// estimate is how long the scheduler's estimate of when it would start
	// a job is kept, and startsNow how soon an estimate is of a job that
	// starts now.
	estimate, startsNow time.Duration
	// idle is how long a job nobody asks about stays watched.
	idle time.Duration
	// refresh bounds one snapshot's commands.
	refresh time.Duration
	// touch is how often a member's listener writes its address file
	// again: a reader takes one written within a few minutes for one whose
	// listener is up.
	touch time.Duration
	// forced is the least time between snapshots that a caller forces,
	// as Forget does, so that many attempts that end at once, as a
	// matrix's, don't run the status command back to back.
	forced time.Duration
	// now is the clock grace is counted by.
	now func() time.Time
}

var defaultTiming = timing{
	poll: 15 * time.Second, grace: 2 * time.Minute, stuck: 2 * time.Minute, facts: time.Minute, failed: 15 * time.Second,
	estimate: 30 * time.Second, startsNow: 10 * time.Second,
	idle: 10 * time.Minute, refresh: 2 * time.Minute, touch: 30 * time.Second, forced: 5 * time.Second, now: time.Now,
}

// EndWait is how long a check can take to see how a job ended: the grace
// a gone job's records are waited for, which counts from a check that
// finds it gone, and two snapshots' age, one of which can be in flight.
func (d *Driver) EndWait() time.Duration {
	d.init()
	return d.timing.grace + 2*d.timing.poll
}

var _ backend.EndWaiter = (*Driver)(nil)

// chunk is the most job IDs one status command names.
const chunk = 500

// maxSubmits is how many submissions to a cluster run at once.
const maxSubmits = 4

func (d *Driver) init() {
	d.once.Do(func() {
		if d.timing.poll == 0 {
			d.timing = defaultTiming
		}
		d.poll = &poller{t: &d.timing, collect: d.collectJobs, live: map[string]*watchOf[string]{}}
		d.ids = &IDs{Scheduler: d.Scheduler.Name(), Key: d.Key}
		d.parts = map[string]*cached[partitionFact]{}
		d.nodes = map[string]*cached[[]Node]{}
		d.estimates.m = map[string]*estimateEntry{}
		d.submits = make(chan struct{}, maxSubmits)
	})
}

// attemptPattern is an attempt's ID, which names its directory and its
// jobs.
var attemptPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// validAttempt reports whether attempt is an ID that can name its
// directory: not RelaysDir, which holds the listeners' address files.
func validAttempt(attempt string) bool {
	return attemptPattern.MatchString(attempt) && attempt != RelaysDir
}

// kindJob is the kind of a placement that is a batch job.
const kindJob = "job"

// placementID returns the ID of the job id on the cluster tagged tag.
func placementID(tag, id string) string { return kindJob + ":" + tag + "/" + id }

// parseID returns the cluster's tag and the job's ID of a placement's ID,
// and false for one that isn't a batch job's.
func parseID(s string) (tag, id string, ok bool) {
	kind, rest, ok := strings.Cut(s, ":")
	if !ok || kind != kindJob {
		return "", "", false
	}
	tag, id, ok = strings.Cut(rest, "/")
	if !ok || tag == "" || id == "" {
		return "", "", false
	}
	return tag, id, true
}

// jobPattern is a scheduler's job ID, as a Ref may give it: letters,
// digits, ., _, + and -, not first, so nothing a command could read as an
// option. Slurm's are digits, an array task's with _ and a heterogeneous
// job's component's with +; a PBS job's ID with its server's name after a
// dot fits too, but not a PBS array's, whose [ and ] it leaves out:
// Meridian submits no arrays, and has no PBS driver yet.
var jobPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$`)

// ValidJob reports whether id can be a scheduler's job's ID (jobPattern).
func ValidJob(id string) bool { return jobPattern.MatchString(id) }

// hash returns the keyed hash of what, which names it without saying it.
func (d *Driver) hash(what string) (string, error) { return keyedHash(d.Key, what) }

// A cached is what the scheduler said of something, kept for a while: its
// last good value, and a failure to get it for timing.failed, so that a
// controller that doesn't answer is asked at most that often. One caller
// at a time asks, and the others wait for its answer, none of them
// holding the lock while the command runs.
type cached[T any] struct {
	mu   sync.Mutex
	val  T
	good time.Time
	err  error
	// failed is when the last try failed, with err.
	failed time.Time
	// running is closed once the try in flight ends, or nil.
	running chan struct{}
}

// get returns the value, kept for keep, or the failure, kept for retry,
// or else what fetch, which one caller at a time runs, gives. While fetch
// runs, a caller gets the last good value at once, if there is one and no
// problem has been kept since it, rather than wait for a fetch that may be
// failing; and a failure that isn't a problem, as a busy controller, gives
// the last good value, however old.
func (c *cached[T]) get(ctx context.Context, keep, retry, bound time.Duration, fetch func(context.Context) (T, error)) (T, error) {
	c.mu.Lock()
	switch {
	case !c.good.IsZero() && time.Since(c.good) < keep:
		defer c.mu.Unlock()
		return c.val, nil
	case !c.failed.IsZero() && c.failed.After(c.good) && time.Since(c.failed) < retry:
		defer c.mu.Unlock()
		return c.result()
	}
	wait := c.running
	if wait == nil {
		wait = make(chan struct{})
		c.running = wait
		go c.fetch(ctx, bound, wait, fetch)
	}
	if !c.good.IsZero() {
		// A problem kept since the last good value isn't hidden by it.
		defer c.mu.Unlock()
		return c.result()
	}
	c.mu.Unlock()
	select {
	case <-wait:
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.result()
}

// fetch runs fetch, which a caller that stops waiting doesn't cancel, and
// keeps what it gives.
func (c *cached[T]) fetch(ctx context.Context, bound time.Duration, done chan struct{}, fetch func(context.Context) (T, error)) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
	defer cancel()
	v, err := fetch(ctx)
	c.mu.Lock()
	if err == nil {
		c.val, c.good, c.err = v, time.Now(), nil
	} else {
		c.err, c.failed = err, time.Now()
	}
	c.running = nil
	c.mu.Unlock()
	close(done)
}

// result is the last try's answer: its value, or its failure, but for the
// last good value for a failure that isn't a problem. Its caller holds
// mu.
func (c *cached[T]) result() (T, error) {
	if c.err == nil || c.good.After(c.failed) {
		return c.val, nil
	}
	if _, ok := errors.AsType[*problem.Problem](c.err); !ok && !c.good.IsZero() {
		return c.val, nil
	}
	var zero T
	return zero, c.err
}

type partitionFact struct {
	p     Partition
	found bool
}

// info returns the scheduler's Info, kept for a while.
func (d *Driver) info(ctx context.Context) (*Info, error) {
	d.init()
	return d.infos.get(ctx, d.timing.facts, d.timing.failed, d.timing.refresh, d.Scheduler.Info)
}

// partition returns a partition, kept for a while.
func (d *Driver) partition(ctx context.Context, name string) (Partition, bool, error) {
	d.init()
	d.partsMu.Lock()
	c := d.parts[name]
	if c == nil {
		c = new(cached[partitionFact])
		d.parts[name] = c
	}
	d.partsMu.Unlock()
	f, err := c.get(ctx, d.timing.facts, d.timing.failed, d.timing.refresh, func(ctx context.Context) (partitionFact, error) {
		p, found, err := d.Scheduler.Partition(ctx, name)
		return partitionFact{p, found}, err
	})
	return f.p, f.found, err
}

// settings decodes m's settings, and returns why m can't run a job, as a
// problem: a host, another login node than this machine, which a Remote
// drives, or isolation other than the host's.
func (d *Driver) settings(m *backend.Member) (*Settings, error) {
	s, err := d.Scheduler.Settings(m.Name, m.Settings)
	if err != nil {
		return nil, err
	}
	if s.Host != "" {
		return nil, problems.BackendNotBuilt.Problem(problems.Params{"member": m.Name, "backend": m.Backend})
	}
	if err := hostIsolation(m); err != nil {
		return nil, err
	}
	return s, nil
}

// margin is m's margin.
func margin(m *backend.Member) int64 {
	if m.MarginSeconds > 0 {
		return m.MarginSeconds
	}
	return defaultMarginSeconds
}

// limits returns m's Fit but for its availability: its longest walltime,
// its margin and its default timeout, from m, its settings s and its
// partition p, and the unit, in seconds, its scheduler keeps walltimes in;
// or the problem with them, a member that allows more than its partition.
func limits(m *backend.Member, s *Settings, p Partition, unit int64) (backend.Fit, *problem.Problem) {
	fit := backend.Fit{MaxWalltimeSeconds: p.MaxSeconds, MarginSeconds: margin(m), DefaultTimeoutSeconds: m.DefaultTimeoutSeconds, WalltimeUnitSeconds: unit}
	over := func(key string) *problem.Problem {
		return problems.MemberSettingInvalid.Problem(problems.Params{"member": m.Name, "key": key, "reason": "partition"})
	}
	if m.MaxWalltimeSeconds > 0 {
		if p.MaxSeconds > 0 && m.MaxWalltimeSeconds > p.MaxSeconds {
			return fit, over("max-walltime")
		}
		fit.MaxWalltimeSeconds = m.MaxWalltimeSeconds
	}
	if s.WalltimeSeconds > 0 && fit.MaxWalltimeSeconds > 0 && s.WalltimeSeconds > fit.MaxWalltimeSeconds {
		return fit, over("walltime")
	}
	// A job asks for the fixed walltime whatever its timeout, rounded up to
	// the scheduler's unit as it is asked for, and the scheduler stops it
	// there.
	if s.WalltimeSeconds > 0 {
		fit.MaxWalltimeSeconds = s.WalltimeSeconds
		if unit > 1 {
			fit.MaxWalltimeSeconds = (s.WalltimeSeconds + unit - 1) / unit * unit
		}
	}
	// A job without a timeout: gets the allocation less the margin.
	if alloc := cmp.Or(s.WalltimeSeconds, p.DefaultSeconds); fit.DefaultTimeoutSeconds == 0 && alloc > fit.MarginSeconds {
		fit.DefaultTimeoutSeconds = alloc - fit.MarginSeconds
	}
	return fit, nil
}

// walltime is what a job of m asks for, for a timeout of timeout seconds:
// the member's fixed walltime, or the timeout and the margin, or 0 for
// the partition's default.
func walltime(m *backend.Member, s *Settings, timeout int64) int64 {
	switch {
	case s.WalltimeSeconds > 0:
		return s.WalltimeSeconds
	case timeout > 0:
		return timeout + margin(m)
	}
	return 0
}

// member returns m's settings and its partition, or the problem that
// keeps m from running a job.
func (d *Driver) member(ctx context.Context, m *backend.Member) (*Settings, Partition, error) {
	s, err := d.settings(m)
	if err != nil {
		return nil, Partition{}, err
	}
	if _, err := d.info(ctx); err != nil {
		return nil, Partition{}, err
	}
	p, found, err := d.partition(ctx, s.Partition)
	switch {
	case err != nil:
		return nil, Partition{}, err
	case !found && s.Partition == "":
		return nil, Partition{}, problems.MemberSettingInvalid.Problem(problems.Params{"member": m.Name, "key": "partition", "reason": "required"})
	case !found:
		return nil, Partition{}, problems.SchedulerPartitionUnknown.Problem(problems.Params{"member": m.Name, "partition": s.Partition})
	case !p.Up:
		return nil, Partition{}, problems.SchedulerPartitionDown.Problem(problems.Params{"member": m.Name, "partition": p.Name, "state": p.State})
	}
	return s, p, nil
}

// Probe says whether m can run a job that asks for demand: whether its
// scheduler's commands are there, safe to run and of a release the driver
// supports, its partition is there and up, its walltimes fit the
// partition's, it offers what the job asks for, as it declares it or
// else as its partition's nodes have it, its directives set nothing the
// job's resources: do, and this machine has an address its workers can
// reach it at; and how soon the job would start, as the scheduler
// estimates it: within startsNow, it starts now, and otherwise it would
// queue, as does a job it gives no estimate of, but would take. A job the
// scheduler refuses as it would refuse its submission, as of an account
// the member can't use, is scheduler_rejected, before anything is
// submitted. Every Fit says that m is a batch scheduler's member
// (backend.Fit.Batch), on which the coordinator places no job that calls
// a workflow, whose run it would hold its allocation for. Demand.Parked is
// ignored: an allocation can't lend what it holds.
func (d *Driver) Probe(ctx context.Context, m *backend.Member, demand backend.Demand) (backend.Fit, error) {
	fit, err := d.probe(ctx, m, demand)
	fit.Batch = true
	return fit, err
}

// probe is Probe, but for the Fit's Batch.
func (d *Driver) probe(ctx context.Context, m *backend.Member, demand backend.Demand) (backend.Fit, error) {
	d.init()
	s, p, err := d.member(ctx, m)
	if err != nil {
		return fitOf(err)
	}
	fit, prob := limits(m, s, p, d.Scheduler.WalltimeUnit())
	if prob != nil {
		return backend.Fit{Problem: prob}, nil //nolint:nilerr // what is wrong with the member is the Fit's, not the call's
	}
	// A conflict first: of a job that declares what the member sets, the
	// member's own ask, as its cpus-per-task, isn't the job's.
	prob = conflict(m, s, demand.Resources)
	if prob == nil {
		if prob, err = d.offers(ctx, m, s, p, demand.Resources); err != nil {
			return fitOf(err)
		}
	}
	if prob != nil {
		fit.Problem = prob
		return fit, nil //nolint:nilerr // what is wrong with the member is the Fit's, not the call's
	}
	// Without an address the compute nodes can reach, its workers would
	// never reach the coordinator.
	if _, err := d.addresses(ctx, m, s, nil); err != nil {
		return fitOf(err)
	}
	if err := ensureDir(d.Dir); err != nil {
		return fitOf(err)
	}
	path, _, err := d.Binary()
	if err != nil {
		return fitOf(err)
	}
	info, err := d.info(ctx)
	if err != nil {
		return fitOf(err)
	}
	job := d.estimateJob(m, s, fit, demand, info, path)
	// A walltime longer than the member allows, the coordinator refuses
	// (walltime_exceeds_member), rather than the scheduler.
	if unit := max(fit.WalltimeUnitSeconds, 1); fit.MaxWalltimeSeconds > 0 && (job.WalltimeSeconds+unit-1)/unit*unit > fit.MaxWalltimeSeconds {
		fit.Availability = backend.WouldQueue
		return fit, nil
	}
	start, err := d.estimate(ctx, job)
	if r, ok := errors.AsType[*Rejected](err); ok {
		fit.Problem = problems.SchedulerRejected.Problem(problems.Params{"member": m.Name, "reason": r.Said})
		return fit, nil
	}
	if err != nil {
		return fitOf(err)
	}
	// The estimate is of the controller's clock, and now this machine's:
	// Slurm's authentication needs the two within minutes of each other,
	// and an NTP-kept cluster's are much nearer than startsNow.
	fit.Availability = backend.WouldQueue
	if !start.IsZero() && start.Sub(d.timing.now()) <= d.timing.startsNow {
		fit.Availability = backend.StartsNow
	}
	return fit, nil
}

// offers returns resources_exceed_member where a job that asks for r, its
// CPUs of a node at least the member's cpus-per-task times the tasks a node
// runs (Settings.TasksPerNode), asks for more of a resource than m offers
// a node: what m declares, or
// else what one node of its partition p offers of all the job asks of
// what m doesn't declare (nodeProblem), which it asks the scheduler for
// only where the job asks for what m doesn't declare; or nil where it
// doesn't.
func (d *Driver) offers(ctx context.Context, m *backend.Member, s *Settings, p Partition, r backend.Resources) (*problem.Problem, error) {
	// A member's CPUs of a task ask a node for them, as many times as it
	// runs tasks, as the job's own cpu would.
	asks := [3]int64{max(r.MilliCPU, int64(s.CPUsPerTask)*int64(max(s.TasksPerNode, 1))*1000), r.Memory, int64(r.GPU)}
	declared := [3]int64{m.Resources.MilliCPU, m.Resources.Memory, int64(m.Resources.GPU)}
	var undeclared [3]int64
	for i := range asks {
		switch {
		case declared[i] > 0 && asks[i] > declared[i]:
			return problems.ResourcesExceedMember.Problem(problems.Params{"member": m.Name, "resource": resourceNames[i], "asks": asks[i], "offers": declared[i]}), nil
		case declared[i] == 0:
			undeclared[i] = asks[i]
		}
	}
	if undeclared == ([3]int64{}) {
		return nil, nil
	}
	info, err := d.info(ctx)
	if err != nil {
		return nil, err
	}
	nodes, err := d.partitionNodes(ctx, p)
	if err != nil {
		return nil, err
	}
	return nodeProblem(m, s, p, nodes, p.GivesMemory(info), undeclared), nil
}

// conflict returns scheduler_directive_conflict for the first of m's
// directives, its settings s's, that sets a resource r, a job's
// resources:, declares, or else scheduler_setting_conflict, of
// cpus-per-task, where s fixes the CPUs of a task and r declares cpu; or
// nil for none: the driver's own option, which the submit command reads
// last, would win over what the member says.
func conflict(m *backend.Member, s *Settings, r backend.Resources) *problem.Problem {
	declared := map[string]bool{"cpu": r.MilliCPU > 0, "memory": r.Memory > 0, "gpu": r.GPU > 0}
	for _, d := range s.Directives {
		for _, resource := range d.Sets {
			if declared[resource] {
				return problems.SchedulerDirectiveConflict.Problem(problems.Params{"member": m.Name, "directive": Said(d.Text), "resource": resource})
			}
		}
	}
	if s.CPUsPerTask > 0 && declared["cpu"] {
		return problems.SchedulerSettingConflict.Problem(problems.Params{"member": m.Name, "key": "cpus-per-task", "resource": "cpu"})
	}
	return nil
}

// fitOf returns the Fit of a member that err keeps from running a job, for
// a problem, or err.
func fitOf(err error) (backend.Fit, error) {
	if p, ok := errors.AsType[*problem.Problem](err); ok {
		return backend.Fit{Problem: p}, nil
	}
	return backend.Fit{}, err
}

// A Ref is a batch job by the scheduler's own ID: the attempt it was
// submitted for, the cluster it is on, as the scheduler's Info names it,
// its scope, whose job IDs are the same from each of its login nodes, and
// its ID there.
type Ref struct {
	Attempt, Scope, ID string
}

// A Placed is a job's placement whose ID is the scheduler's own, with the
// cluster it is on: what PlaceJob and FindJob give, which IDs name.
type Placed struct {
	Placement backend.Placement
	Scope     string
}

// Place submits a job that runs meridian batch for req's attempt, as
// PlaceJob does, and returns its placement, named by the driver's IDs.
func (d *Driver) Place(ctx context.Context, m *backend.Member, req backend.PlaceRequest) (backend.Placement, error) {
	d.init()
	if err := d.ids.Check(); err != nil {
		return backend.Placement{}, err
	}
	pl, err := d.PlaceJob(ctx, m, req)
	if err != nil {
		return backend.Placement{}, err
	}
	return d.ids.Placement(pl.Scope, pl.Placement)
}

// PlaceJob submits a job that runs meridian batch for req's attempt, in a
// new submission's directory, which holds the attempt's spec, with where
// its worker reaches the coordinator and the run's directory RunDir
// chooses, and its token; and returns once the scheduler has the job, with
// the job's own ID, and the cluster it is on.
func (d *Driver) PlaceJob(ctx context.Context, m *backend.Member, req backend.PlaceRequest) (Placed, error) {
	d.init()
	if !validAttempt(req.Attempt) {
		return Placed{}, fmt.Errorf("batch: an attempt's ID that can't name a job: %q", req.Attempt)
	}
	s, _, err := d.member(ctx, m)
	if err != nil {
		return Placed{}, err
	}
	if p := conflict(m, s, req.Resources); p != nil {
		return Placed{}, p
	}
	info, err := d.info(ctx)
	if err != nil {
		return Placed{}, err
	}
	// A job on a cluster of no name is one no placement can name (IDs.Of),
	// whose token a running job would hold, that Find never finds: none is
	// submitted. Slurm requires a cluster's name, so this is a config no
	// release Meridian supports has, and an error rather than a problem
	// of its own.
	if info.Cluster == "" {
		return Placed{}, errors.New("batch: the scheduler names no cluster, which a job's placement is named by")
	}
	binary, digest, err := d.Binary()
	if err != nil {
		return Placed{}, err
	}
	runDir := req.RunDir
	if d.RunDir != nil {
		if runDir, err = d.RunDir(req); err != nil {
			return Placed{}, err
		}
	}
	d.sweep()
	// The slot comes first: a placement that gives up waiting for one
	// leaves no submission, and no token, behind.
	select {
	case d.submits <- struct{}{}:
	case <-ctx.Done():
		return Placed{}, ctx.Err()
	}
	defer func() { <-d.submits }()
	sub, n, err := d.newSubmission(req.Attempt)
	if err != nil {
		return Placed{}, err
	}
	co := req.Coordinator
	spec := &Spec{
		Attempt: req.Attempt, Submission: n, Scheduler: d.Scheduler.Name(), Digest: digest,
		Coordinator:   Coordinator{Address: co.Address, AddressFile: co.AddressFile, KeyHash: co.KeyHash},
		MarginSeconds: margin(m), WalltimeSeconds: walltime(m, s, req.TimeoutSeconds), RunDir: runDir,
	}
	if err := writeJSON(sub, SpecFile, spec); err != nil {
		return Placed{}, err
	}
	if err := writeFile(sub, TokenFile, []byte(req.BootstrapToken)); err != nil {
		return Placed{}, err
	}
	job := &Job{
		Name: jobName(req.Attempt, n), Dir: sub, Script: Script(binary, sub), Environ: d.environ(),
		WalltimeSeconds: spec.WalltimeSeconds, Resources: req.Resources, Settings: s, Cluster: info.Cluster,
	}
	id, err := d.Scheduler.Submit(ctx, job)
	if r, ok := errors.AsType[*Rejected](err); ok {
		// No job will read the token: the submission goes, with it.
		_ = d.removeSubmission(req.Attempt, n)
		return Placed{}, problems.SchedulerRejected.Problem(problems.Params{"member": m.Name, "reason": r.Said})
	}
	if err != nil {
		// The job may be there all the same, as one whose command timed
		// out after the scheduler took it: Find finds it by its name.
		return Placed{}, err
	}
	if err := writeFile(sub, JobFile, []byte(id+"\n")); err != nil {
		return Placed{}, err
	}
	d.poll.watch(id, sub)
	return Placed{Placement: backend.Placement{Attempt: req.Attempt, ID: id, WorkerDigest: digest, RunDir: runDir}, Scope: info.Cluster}, nil
}

// jobName is the name of the attempt's nth job.
func jobName(attempt string, n int) string {
	return "meridian-" + attempt + "-" + strconv.Itoa(n)
}

// Script returns the batch script that runs meridian batch, the binary at
// path, for the submission dir: two lines, the paths quoted for the shell.
// Every option of the job is an argument of the submit command, never a
// line here.
func Script(path, dir string) []byte {
	return []byte("#!/bin/sh\nexec " + shellQuote(path) + " batch " + shellQuote(dir) + "\n")
}

// shellQuote quotes s for sh: in single quotes, each one of its own
// ending them, escaped, and starting them again.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// environ returns the environment jobs are submitted with.
func (d *Driver) environ() []string {
	return Environ(d.Environ, d.Withhold)
}

// Find returns the attempt's placement, as FindJob finds it, named by the
// driver's IDs.
func (d *Driver) Find(ctx context.Context, m *backend.Member, attempt string) (backend.Placement, bool, error) {
	d.init()
	if err := d.ids.Check(); err != nil {
		return backend.Placement{}, false, err
	}
	pl, found, err := d.FindJob(ctx, m, attempt)
	if err != nil || !found {
		return backend.Placement{}, false, err
	}
	p, err := d.ids.Placement(pl.Scope, pl.Placement)
	return p, err == nil, err
}

// FindJob returns the attempt's placement, with its job's own ID, and the
// cluster it is on: its newest submission whose job is known, by its
// records, by the queue, or by accounting. Older ones whose jobs are
// there, as one submitted again after a coordinator stopped between
// submitting it and recording its ID, are cancelled.
func (d *Driver) FindJob(ctx context.Context, m *backend.Member, attempt string) (Placed, bool, error) {
	d.init()
	if !validAttempt(attempt) {
		return Placed{}, false, nil
	}
	if _, err := d.settings(m); err != nil {
		return Placed{}, false, err
	}
	info, err := d.info(ctx)
	if err != nil {
		return Placed{}, false, err
	}
	subs, err := d.submissions(attempt)
	if err != nil {
		return Placed{}, false, err
	}
	type found struct {
		n   int
		sub string
		ids []string
	}
	var known []found
	unnamed := map[string]found{}
	for _, n := range subs {
		sub := d.submissionDir(attempt, n)
		if id := recordedJob(sub); id != "" {
			known = append(known, found{n, sub, []string{id}})
		} else {
			unnamed[jobName(attempt, n)] = found{n: n, sub: sub}
		}
	}
	if len(unnamed) > 0 {
		names := make([]string, 0, len(unnamed))
		for name := range unnamed {
			names = append(names, name)
		}
		byName, err := d.Scheduler.Named(ctx, names, info.Accounting)
		if err != nil {
			return Placed{}, false, err
		}
		for name, f := range unnamed {
			if ids := byName[name]; len(ids) > 0 {
				f.ids = ids
				known = append(known, f)
			}
		}
	}
	if len(known) == 0 {
		return Placed{}, false, nil
	}
	newest := known[0]
	for _, f := range known[1:] {
		if f.n > newest.n {
			newest = f
		}
	}
	// The newest job of the newest submission is the placement; any other
	// holds a token that is no longer the attempt's. Another job of the
	// newest submission is only cancelled: the submission, its token and
	// its records, are the placement's, which it records first, so that
	// meridian batch of the other, as it starts, finds it isn't.
	id := newestID(newest.ids)
	// The job file itself: an ID recordedJob read from started.json, which
	// a job writes as it starts, isn't one meridian batch compares with.
	if _, err := os.Lstat(filepath.Join(newest.sub, JobFile)); errors.Is(err, fs.ErrNotExist) {
		if err := writeFile(newest.sub, JobFile, []byte(id+"\n")); err != nil {
			return Placed{}, false, err
		}
	}
	for _, f := range known {
		for _, other := range f.ids {
			sub := f.sub
			if f.n == newest.n {
				if other == id {
					continue
				}
				sub = ""
			}
			if err := d.withdraw(ctx, sub, other, ""); err != nil {
				return Placed{}, false, err
			}
		}
	}
	spec, err := ReadSpec(newest.sub)
	if err != nil {
		return Placed{}, false, err
	}
	d.poll.watch(id, newest.sub)
	return Placed{Placement: backend.Placement{Attempt: attempt, ID: id, WorkerDigest: spec.Digest, RunDir: spec.RunDir}, Scope: info.Cluster}, true, nil
}

// newestID returns the job ID of ids that the scheduler gave last: the
// longest, then the greatest, as a scheduler counts them up.
func newestID(ids []string) string {
	newest := ids[0]
	for _, id := range ids[1:] {
		if len(id) > len(newest) || len(id) == len(newest) && id > newest {
			newest = id
		}
	}
	return newest
}

// placement returns the job of p, a placement on this driver's cluster,
// which the scheduler's commands reach now: on another, it is
// problems.SchedulerPlacementElsewhere, a cause that won't pass by itself,
// which the coordinator gives a while, and then loses the attempt with.
func (d *Driver) placement(ctx context.Context, p backend.Placement) (Ref, error) {
	if _, _, ok := parseID(p.ID); !ok {
		return Ref{}, fmt.Errorf("batch: %q isn't the ID of a batch job's placement", p.ID)
	}
	scope, err := d.Scope(ctx)
	if err != nil {
		return Ref{}, err
	}
	id, err := d.ids.Job(p, scope, HostName())
	if err != nil {
		return Ref{}, err
	}
	return Ref{Attempt: p.Attempt, Scope: scope, ID: id}, nil
}

// Scope returns the cluster the scheduler's commands reach now, as its
// Info names it: what a Ref's Scope must be.
func (d *Driver) Scope(ctx context.Context) (string, error) {
	info, err := d.info(ctx)
	if err != nil {
		return "", err
	}
	return info.Cluster, nil
}

// submission returns the directory of the submission of the job r, on the
// cluster info describes, or "" where none says so: a job on another is
// problems.SchedulerPlacementElsewhere, as placement says.
func (d *Driver) submission(info *Info, r Ref) (string, error) {
	if !ValidJob(r.ID) {
		return "", fmt.Errorf("batch: %q isn't a job's ID", r.ID)
	}
	if r.Scope != info.Cluster {
		return "", problems.SchedulerPlacementElsewhere.Problem(problems.Params{"host": HostName()})
	}
	// The poller keeps a job's submission once it is known, so that a
	// check doesn't look through the attempt's each time.
	if sub := d.poll.withOf(r.ID); sub != "" {
		return sub, nil
	}
	return d.submissionOf(r.Attempt, r.ID)
}

// job returns the directory of the submission of the job r, on the
// cluster the scheduler's commands reach now (submission).
func (d *Driver) job(ctx context.Context, r Ref) (string, error) {
	info, err := d.info(ctx)
	if err != nil {
		return "", err
	}
	return d.submission(info, r)
}

// Check says what has become of a placement's job (check).
func (d *Driver) Check(ctx context.Context, m *backend.Member, p backend.Placement) (backend.Status, error) {
	d.init()
	unknown := backend.Status{State: backend.Unknown}
	if _, err := d.settings(m); err != nil {
		return unknown, err
	}
	r, err := d.placement(ctx, p)
	if err != nil {
		return unknown, err
	}
	sub, err := d.job(ctx, r)
	if err != nil {
		return unknown, err
	}
	return d.check(ctx, r.ID, sub)
}

// A Watched is a job Statuses is asked about, with when earlier checks of
// it, by another process's Driver, first found it ended without its
// records, and pending for a reason that won't clear, each zero where none
// did: what its grace, and its wait to be withdrawn, count from. Each of
// meridian host's sessions is a process of its own, so the coordinator
// keeps them between sessions, and gives them back.
type Watched struct {
	Ref
	Ended, Stuck time.Time
}

// A Checked is what Statuses says of a job: its Status, or the error that
// says why it can't, as Check's; and when checks first found it ended
// without its records, and pending for a reason that won't clear, as
// Watched says them, for the next: as it was given them where it couldn't
// check the job, so that a check that fails, as of a job whose submission
// a network filesystem didn't list, restarts neither wait.
type Checked struct {
	// ID is the job's, as it was asked about, by which an answer is
	// matched to the job it is of.
	ID           string
	Status       backend.Status
	Err          error
	Ended, Stuck time.Time
}

// Statuses says what has become of each of jobs, in order, as Check does,
// from one snapshot of them all, which one refresh of the poller makes:
// the queue asked about them at once, in chunks, the records read of those
// it no longer lists, and accounting asked about those still unknown. A
// job on another cluster than the scheduler's commands reach now is
// problems.SchedulerPlacementElsewhere, its own, as any job's error is;
// an error that keeps them all from being checked, as Info's, is
// Statuses'. It takes no member: the jobs can be several members'.
func (d *Driver) Statuses(ctx context.Context, jobs []Watched) ([]Checked, error) {
	d.init()
	info, err := d.info(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Checked, len(jobs))
	subs := make([]string, len(jobs))
	// Every job is watched before any is checked, so that the first
	// check's refresh asks about them all.
	for i, j := range jobs {
		sub, err := d.submission(info, j.Ref)
		if err != nil {
			out[i] = Checked{ID: j.ID, Status: backend.Status{State: backend.Unknown}, Err: err, Ended: j.Ended, Stuck: j.Stuck}
			continue
		}
		subs[i] = sub
		d.poll.watch(j.ID, sub)
		d.poll.found(j.ID, j.Ended, j.Stuck)
	}
	for i, j := range jobs {
		if out[i].Err != nil {
			continue
		}
		st, err := d.check(ctx, j.ID, subs[i])
		ended, stuck := d.poll.since(j.ID)
		out[i] = Checked{ID: j.ID, Status: st, Err: err, Ended: ended, Stuck: stuck}
	}
	return out, nil
}

// check says what has become of the job id, of the submission sub: as the
// scheduler says, with what the records say where it says the job exited;
// or, for a job it no longer lists, as accounting says, or the records. A
// job pending for a reason that can't clear, for timing.stuck, is
// withdrawn, and Dead with scheduler_job_cannot_start.
func (d *Driver) check(ctx context.Context, id, sub string) (backend.Status, error) {
	unknown := backend.Status{State: backend.Unknown}
	st, listed, err := d.poll.status(ctx, id, sub, time.Time{})
	if err != nil {
		return unknown, err
	}
	var out backend.Status
	switch {
	case listed && st.State == backend.Unknown:
		return unknown, fmt.Errorf("batch: the scheduler says job %s is %s, which the driver doesn't know", id, Said(st.Reason))
	case listed && st.State == backend.Queued && d.poll.stuckFor(id, st.Stuck):
		if err := d.withdraw(ctx, sub, id, st.Reason); err != nil {
			return unknown, err
		}
		out = cannotStart(id, st.Reason)
	case listed && st.State != backend.Dead:
		return backend.Status{State: st.State}, nil
	case listed:
		// Records are read only of a job that has ended, or gone.
		out = d.ended(id, sub, st, readRecords(sub))
	default:
		out = d.gone(id, sub, readRecords(sub))
	}
	switch out.State {
	case backend.Dead:
		d.poll.forget(id)
	case backend.Unknown:
		return out, fmt.Errorf("batch: job %s has ended, and its records aren't there yet", id)
	}
	return out, nil
}

// termNearEnd is how close to its allocation's end a job's signal says the
// scheduler ended it at its time limit.
const termNearEnd = 60 * time.Second

// ended returns the Status of a job the scheduler says has ended, as st:
// its own reason wins, but for a job that exited, of which the records
// tell more.
func (d *Driver) ended(id, sub string, st JobStatus, r records) backend.Status {
	dead := backend.Status{State: backend.Dead, End: st.End}
	switch {
	case st.Cancelled:
		return withdrawnOr(id, r, backend.Status{State: backend.Dead, End: backend.EndExited})
	case st.End != backend.EndExited:
		return dead
	case r.exit != nil:
		return r.status(id)
	case !d.poll.graceOver(id):
		return backend.Status{State: backend.Unknown}
	case r.started == nil:
		return notStarted(id, sub)
	}
	return dead
}

// gone returns the Status of a job that neither the queue nor accounting
// lists, from its records, once they have had the time to show.
func (d *Driver) gone(id, sub string, r records) backend.Status {
	switch {
	case r.exit != nil:
		return r.status(id)
	case r.withdrawn != nil:
		return withdrawnOr(id, r, backend.Status{})
	case !d.poll.graceOver(id):
		return backend.Status{State: backend.Unknown}
	case r.started == nil:
		return notStarted(id, sub)
	case r.timedOut():
		return backend.Status{State: backend.Dead, End: backend.EndTimedOut}
	}
	return backend.Status{State: backend.Dead, Problem: problems.SchedulerJobVanished.Problem(problems.Params{"id": id})}
}

// withdrawnOr returns the Status of a job that was withdrawn, as its
// records say: by Cancel, or as one that could never start; or otherwise
// other.
func withdrawnOr(id string, r records, other backend.Status) backend.Status {
	switch {
	case r.withdrawn == nil:
		return other
	case r.withdrawn.CannotStart != "":
		return cannotStart(id, r.withdrawn.CannotStart)
	}
	return backend.Status{State: backend.Dead, End: backend.EndWithdrawn}
}

// cannotStart is the Status of the job id, withdrawn as one pending for
// reason, which can't clear by itself.
func cannotStart(id, reason string) backend.Status {
	return backend.Status{State: backend.Dead, Problem: problems.SchedulerJobCannotStart.Problem(problems.Params{"id": id, "reason": Said(reason)})}
}

// notStarted is the Status of a job that ended without running meridian
// batch, with the last line of its output.
func notStarted(id, sub string) backend.Status {
	return backend.Status{State: backend.Dead, Problem: problems.SchedulerWorkerNotStarted.Problem(problems.Params{"id": id, "said": lastLine(sub)})}
}

// withdraw cancels the job id of the submission sub, once its records say
// it was withdrawn, and why, if it could never start, so that a check of it
// after says so, and its token, which no worker may take now, is gone.
func (d *Driver) withdraw(ctx context.Context, sub, id, cannotStart string) error {
	if sub != "" {
		if err := markWithdrawn(sub, cannotStart); err != nil {
			return err
		}
		if err := removeToken(sub); err != nil {
			return err
		}
	}
	return d.Scheduler.Cancel(ctx, id)
}

// Cancel withdraws a placement, as CancelJob does.
func (d *Driver) Cancel(ctx context.Context, m *backend.Member, p backend.Placement) error {
	d.init()
	if _, err := d.settings(m); err != nil {
		return err
	}
	r, err := d.placement(ctx, p)
	if err != nil {
		return err
	}
	return d.CancelJob(ctx, m, r)
}

// CancelJob withdraws the job r: its records say so first, so that its
// end reads as withdrawn; the scheduler cancels it, signalling it first;
// and its token goes.
func (d *Driver) CancelJob(ctx context.Context, m *backend.Member, r Ref) error {
	d.init()
	if _, err := d.settings(m); err != nil {
		return err
	}
	sub, err := d.job(ctx, r)
	if err != nil {
		return err
	}
	return d.withdraw(ctx, sub, r.ID, "")
}

// Forget removes what the driver keeps of a placement whose job has ended,
// as ForgetJob does.
func (d *Driver) Forget(ctx context.Context, m *backend.Member, p backend.Placement) error {
	d.init()
	asked := time.Now()
	if _, err := d.settings(m); err != nil {
		return err
	}
	r, err := d.placement(ctx, p)
	if err != nil {
		return err
	}
	return d.forget(ctx, r, asked)
}

// ForgetJob removes the attempt's submissions, its token among them, once
// the job r has ended: its records say how, as meridian batch's exit record
// does, or the scheduler lists it as ended, or no longer lists it, in a
// snapshot made since ForgetJob was asked, since the coordinator asks once
// the attempt has ended, which an older snapshot can predate. A withdrawal
// isn't an end: the scheduler signals a cancelled job and kills it only
// its KillWait later, as it writes its records and output. One whose job
// may still run, or that the scheduler can't say of, is kept, and an
// error.
func (d *Driver) ForgetJob(ctx context.Context, m *backend.Member, r Ref) error {
	d.init()
	asked := time.Now()
	if _, err := d.settings(m); err != nil {
		return err
	}
	return d.forget(ctx, r, asked)
}

// forget is ForgetJob, of a job whose end was asked about at asked.
func (d *Driver) forget(ctx context.Context, r Ref, asked time.Time) error {
	sub, err := d.job(ctx, r)
	if err != nil {
		return err
	}
	if rec := readRecords(sub); rec.exit == nil {
		st, listed, err := d.poll.status(ctx, r.ID, sub, asked)
		if err != nil {
			return err
		}
		if listed && st.State != backend.Dead {
			return fmt.Errorf("batch: the job of %s hasn't ended", r.Attempt)
		}
	}
	if sub != "" {
		if err := removeToken(sub); err != nil {
			return err
		}
	}
	d.poll.forget(r.ID)
	return d.removeAttempt(r.Attempt)
}
