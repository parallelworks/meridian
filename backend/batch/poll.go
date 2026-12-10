package batch

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/parallelworks/meridian/backend"
)

// A pollerOf keeps a snapshot of what is said of every job it watches, so
// that however many attempts the coordinator checks, what says it is asked
// at most once each timing.poll, by one caller at a time: the scheduler,
// for a Driver (poller), or a login node's meridian host, for a Remote.
// Each job is watched with what collect needs of it, a W, and the
// snapshot says a V of each.
type pollerOf[W comparable, V any] struct {
	// t is the timing of the driver that holds it.
	t *timing
	// collect says what is known of the jobs live, each with what it is
	// watched with.
	collect func(ctx context.Context, live map[string]W) (map[string]V, error)

	mu sync.Mutex
	// live are the jobs watched, by ID.
	live map[string]*watchOf[W]
	snap snapshotOf[V]
	// running is closed once the refresh in flight ends, or nil.
	running chan struct{}
	// gen counts the snapshots made.
	gen uint64
	// waiting counts, by job, the callers waiting for its status, while
	// which a check that found it ended doesn't stop watching it (forget).
	waiting map[string]int
}

// A poller is a Driver's: of the scheduler's jobs, each watched with the
// directory of its submission, or "", and what the scheduler says of it.
type poller = pollerOf[string, JobStatus]

// A watchOf is a job the driver watches.
type watchOf[W comparable] struct {
	// with is what it is watched with: for a Driver's, its submission's
	// directory, or "".
	with W
	// asked is when a caller last asked about it.
	asked time.Time
	// ended is when a check first found it ended without the records that
	// say how, and stuck when one first found it pending for a reason
	// that won't clear, from which its grace is counted.
	ended, stuck time.Time
}

// A snapshotOf is what was said of the jobs it covers, at at.
type snapshotOf[V any] struct {
	at time.Time
	// gen is which of the poller's snapshots it is.
	gen     uint64
	covered map[string]bool
	// jobs are those it says something of: for a Driver's, those the
	// queue, or accounting, lists.
	jobs map[string]V
	err  error
}

// A snapshot is a Driver's.
type snapshot = snapshotOf[JobStatus]

// watch has the poller watch the job id, with what with says of it, but
// for a zero with, which keeps what it said before.
func (p *pollerOf[W, V]) watch(id string, with W) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w := p.live[id]
	if w == nil {
		w = &watchOf[W]{}
		p.live[id] = w
	}
	var zero W
	if with != zero {
		w.with = with
	}
	w.asked = time.Now()
}

// forget stops watching the job id, unless a caller is waiting for its
// status, as Forget waits for a snapshot made since it asked: the refresh
// it waits for covers only the jobs watched.
func (p *pollerOf[W, V]) forget(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.waiting[id] == 0 {
		delete(p.live, id)
	}
}

// stuckFor reports whether the job id, which a check finds stuck or not,
// has been found pending for a reason that won't clear for timing.stuck,
// counted from the first check that found it so since one that didn't.
func (p *pollerOf[W, V]) stuckFor(id string, stuck bool) bool {
	if !stuck {
		p.mu.Lock()
		defer p.mu.Unlock()
		if w := p.live[id]; w != nil {
			w.stuck = time.Time{}
		}
		return false
	}
	return p.over(id, p.t.stuck, func(w *watchOf[W]) *time.Time { return &w.stuck })
}

// graceOver reports whether the job id has been found ended without its
// records for timing.grace, counted from the first time this asks.
func (p *pollerOf[W, V]) graceOver(id string) bool {
	return p.over(id, p.t.grace, func(w *watchOf[W]) *time.Time { return &w.ended })
}

// over reports whether d has passed since the time of the job id's that
// since gives, which the first call sets.
func (p *pollerOf[W, V]) over(id string, d time.Duration, since func(*watchOf[W]) *time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	w := p.live[id]
	if w == nil {
		return true
	}
	now, t := p.t.now(), since(w)
	if t.IsZero() {
		*t = now
	}
	return now.Sub(*t) >= d
}

// since returns when checks of the job id first found it ended without its
// records, and pending for a reason that won't clear, each zero where none
// has, or the poller doesn't watch it.
func (p *pollerOf[W, V]) since(id string) (ended, stuck time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if w := p.live[id]; w != nil {
		return w.ended, w.stuck
	}
	return time.Time{}, time.Time{}
}

// found has the poller take the job id, which it watches, to have been
// first found ended without its records at ended, and pending for a reason
// that won't clear at stuck, by checks it didn't make, as a coordinator's
// earlier sessions of meridian host made: each but where it is zero, or the
// poller has its own.
func (p *pollerOf[W, V]) found(id string, ended, stuck time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w := p.live[id]
	if w == nil {
		return
	}
	if w.ended.IsZero() {
		w.ended = ended
	}
	if w.stuck.IsZero() {
		w.stuck = stuck
	}
}

// keep has the poller keep, of the job id, which it watches, when checks
// it didn't make first found it ended without its records, and pending for
// a reason that won't clear, as a login node's say them, for the next: a
// zero one is none, as a job no longer found stuck.
func (p *pollerOf[W, V]) keep(id string, ended, stuck time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if w := p.live[id]; w != nil {
		w.ended, w.stuck = ended, stuck
	}
}

// withOf returns what the job id is watched with, or the zero W: for a
// Driver's, the directory of its submission, or "".
func (p *pollerOf[W, V]) withOf(id string) W {
	p.mu.Lock()
	defer p.mu.Unlock()
	if w := p.live[id]; w != nil {
		return w.with
	}
	var zero W
	return zero
}

// status returns what is said of the job id, watched with with, from a
// snapshot that covers it, at most timing.poll old or made since it was
// asked, and false where it says nothing of it: for a Driver's, where
// neither the queue nor accounting lists it. It waits for the snapshot:
// one that a caller's refresh, or the next once the current one is old,
// makes. A snapshot made before newer, where it isn't zero, is old,
// however recent: one that may predate what the caller knows has
// happened. Such a caller forces a snapshot no sooner than timing.forced
// after the last, so that many that ask at once share one.
func (p *pollerOf[W, V]) status(ctx context.Context, id string, with W, newer time.Time) (V, bool, error) {
	var zero V
	asked := time.Now()
	// joined is the snapshot of the refresh this caller waited for, which
	// it takes however long the refresh took, where it needn't be newer:
	// starting another as one ends would have a slow scheduler asked
	// without a pause.
	var joined uint64
	p.mu.Lock()
	if p.waiting == nil {
		p.waiting = map[string]int{}
	}
	p.waiting[id]++
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		if p.waiting[id]--; p.waiting[id] <= 0 {
			delete(p.waiting, id)
		}
		p.mu.Unlock()
	}()
	for {
		// Each pass watches the job again: one that a check stopped
		// watching before this caller came is watched once more, and one
		// that waits long isn't let go as idle.
		p.watch(id, with)
		p.mu.Lock()
		s := p.snap
		fresh := !s.at.IsZero() && time.Since(s.at) < p.t.poll && !s.at.Before(newer)
		// A refresh slower than timing.poll gives a snapshot that is old
		// already: it is the newest there is.
		if s.covered[id] && (fresh || !s.at.Before(asked) || newer.IsZero() && joined != 0 && s.gen >= joined) {
			p.mu.Unlock()
			if s.err != nil {
				return zero, false, s.err
			}
			st, ok := s.jobs[id]
			return st, ok, nil
		}
		wait, next := p.running, s.at.Add(p.t.poll)
		if wait != nil {
			joined = p.gen + 1
		}
		switch {
		case wait != nil || fresh:
		case !newer.IsZero() && !s.at.IsZero() && time.Since(s.at) < p.t.forced:
			// Too soon for another: it waits for its time.
			next = s.at.Add(p.t.forced)
		default:
			wait = make(chan struct{})
			p.running = wait
			go p.refresh(ctx, wait)
		}
		p.mu.Unlock()
		if err := p.await(ctx, wait, next); err != nil {
			return zero, false, err
		}
	}
}

// await waits for the refresh wait to end, or, where none runs, as for a
// snapshot that doesn't cover a job, made too lately to make another,
// until next, when the next can be made.
func (p *pollerOf[W, V]) await(ctx context.Context, wait chan struct{}, next time.Time) error {
	var timer <-chan time.Time
	if wait == nil {
		t := time.NewTimer(time.Until(next))
		defer t.Stop()
		timer = t.C
	}
	select {
	case <-wait:
	case <-timer:
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// refresh makes a snapshot of every job watched, and closes done. A job
// nobody has asked about for timing.idle is no longer watched. It goes on
// if the caller that started it stops waiting, for the others.
func (p *pollerOf[W, V]) refresh(ctx context.Context, done chan struct{}) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.t.refresh)
	defer cancel()
	now := time.Now()
	p.mu.Lock()
	live := make(map[string]W, len(p.live))
	for id, w := range p.live {
		if now.Sub(w.asked) > p.t.idle {
			delete(p.live, id)
			continue
		}
		live[id] = w.with
	}
	p.mu.Unlock()
	s := snapshotOf[V]{at: now, covered: make(map[string]bool, len(live))}
	for id := range live {
		s.covered[id] = true
	}
	s.jobs, s.err = p.collect(ctx, live)
	p.mu.Lock()
	p.gen++
	s.gen = p.gen
	p.snap = s
	p.running = nil
	p.mu.Unlock()
	close(done)
}

// collectJobs is a Driver's poller's collect: what the scheduler says of
// the jobs live, each watched with its submission's directory (collect).
func (d *Driver) collectJobs(ctx context.Context, live map[string]string) (map[string]JobStatus, error) {
	jobs := map[string]JobStatus{}
	return jobs, d.collect(ctx, slices.Sorted(maps.Keys(live)), live, jobs)
}

// collect asks the queue about ids, in chunks, then accounting about
// those the queue no longer lists whose records don't say how they ended,
// or say only that their worker exited once the job was signalled
// (signalledExit). Accounting's word on a job the queue no longer lists
// counts only where it has ended: one it holds as pending or running is a
// record it never closed, as a controller that stopped leaves. Of a job
// whose worker exited once signalled, it counts only where the scheduler
// ended the job itself, at its time limit, for its memory, as its node
// failed or as it was preempted, which the records can't tell from an
// exit: otherwise they say.
func (d *Driver) collect(ctx context.Context, ids []string, subs map[string]string, jobs map[string]JobStatus) error {
	info, err := d.info(ctx)
	if err != nil {
		return err
	}
	for c := range slices.Chunk(ids, chunk) {
		st, err := d.Scheduler.Statuses(ctx, c, info.Accounting)
		if err != nil {
			return err
		}
		maps.Copy(jobs, st)
	}
	// Of the jobs the queue no longer lists, accounting is asked about
	// those whose records don't say how they ended, which it must answer
	// for; and about those whose worker exited once it was signalled, whose
	// records it can only better, as with an end at a time limit shortened
	// after the records were last told it: where it can't answer, those
	// records decide, as they did before it was asked.
	var missing, signalled []string
	for _, id := range ids {
		if _, ok := jobs[id]; ok {
			continue
		}
		switch {
		case !hasExit(subs[id]):
			missing = append(missing, id)
		case signalledExit(subs[id]):
			signalled = append(signalled, id)
		}
	}
	if !info.Accounting {
		return nil
	}
	for c := range slices.Chunk(missing, chunk) {
		st, err := d.Scheduler.Accounting(ctx, c)
		if err != nil {
			return err
		}
		for id, s := range st {
			if s.State == backend.Dead {
				jobs[id] = s
			}
		}
	}
	for c := range slices.Chunk(signalled, chunk) {
		st, err := d.Scheduler.Accounting(ctx, c)
		if err != nil {
			continue
		}
		for id, s := range st {
			if s.State == backend.Dead && s.End != backend.EndExited {
				jobs[id] = s
			}
		}
	}
	return nil
}

// signalledExit reports whether the submission sub's records say that its
// worker exited once the job was signalled (term.json), and not why it
// didn't start, which the records say first: a job whose end the
// scheduler can know better than they do, as one it ended at a time limit
// shortened after the job's records were last told it.
func signalledExit(sub string) bool {
	if sub == "" {
		return false
	}
	if _, err := os.Lstat(filepath.Join(sub, TermFile)); err != nil {
		return false
	}
	r := readRecords(sub)
	return r.term != nil && r.exit != nil && (r.exit.Problem == nil || r.exit.Problem.problem() == nil)
}

// hasExit reports whether the submission sub has its exit record.
func hasExit(sub string) bool {
	if sub == "" {
		return false
	}
	_, err := os.Lstat(filepath.Join(sub, ExitFile))
	return err == nil
}
