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

// A poller keeps a snapshot of what the scheduler says of every job the
// driver watches, so that however many attempts the coordinator checks,
// the cluster is asked at most once each timing.poll, by one caller at a
// time.
type poller struct {
	d *Driver

	mu sync.Mutex
	// live are the jobs watched, by ID.
	live map[string]*watch
	snap snapshot
	// running is closed once the refresh in flight ends, or nil.
	running chan struct{}
	// gen counts the snapshots made.
	gen uint64
	// waiting counts, by job, the callers waiting for its status, while
	// which a check that found it ended doesn't stop watching it (forget).
	waiting map[string]int
}

// A watch is a job the driver watches.
type watch struct {
	// sub is its submission's directory, or "".
	sub string
	// asked is when a caller last asked about it.
	asked time.Time
	// ended is when a check first found it ended without the records that
	// say how, and stuck when one first found it pending for a reason
	// that won't clear, from which its grace is counted.
	ended, stuck time.Time
}

// A snapshot is what the scheduler said of the jobs it covers, at at.
type snapshot struct {
	at time.Time
	// gen is which of the poller's snapshots it is.
	gen     uint64
	covered map[string]bool
	// jobs are those the queue, or accounting, lists.
	jobs map[string]JobStatus
	err  error
}

// watch has the poller watch the job id, of the submission sub.
func (p *poller) watch(id, sub string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w := p.live[id]
	if w == nil {
		w = &watch{}
		p.live[id] = w
	}
	if sub != "" {
		w.sub = sub
	}
	w.asked = time.Now()
}

// forget stops watching the job id, unless a caller is waiting for its
// status, as Forget waits for a snapshot made since it asked: the refresh
// it waits for covers only the jobs watched.
func (p *poller) forget(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.waiting[id] == 0 {
		delete(p.live, id)
	}
}

// stuckFor reports whether the job id, which a check finds stuck or not,
// has been found pending for a reason that won't clear for timing.stuck,
// counted from the first check that found it so since one that didn't.
func (p *poller) stuckFor(id string, stuck bool) bool {
	if !stuck {
		p.mu.Lock()
		defer p.mu.Unlock()
		if w := p.live[id]; w != nil {
			w.stuck = time.Time{}
		}
		return false
	}
	return p.over(id, p.d.timing.stuck, func(w *watch) *time.Time { return &w.stuck })
}

// graceOver reports whether the job id has been found ended without its
// records for timing.grace, counted from the first time this asks.
func (p *poller) graceOver(id string) bool {
	return p.over(id, p.d.timing.grace, func(w *watch) *time.Time { return &w.ended })
}

// over reports whether d has passed since the time of the job id's that
// since gives, which the first call sets.
func (p *poller) over(id string, d time.Duration, since func(*watch) *time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	w := p.live[id]
	if w == nil {
		return true
	}
	now, t := p.d.timing.now(), since(w)
	if t.IsZero() {
		*t = now
	}
	return now.Sub(*t) >= d
}

// subOf returns the directory of the job id's submission, as the poller
// keeps it, or "".
func (p *poller) subOf(id string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if w := p.live[id]; w != nil {
		return w.sub
	}
	return ""
}

// status returns what the scheduler says of the job id, of the submission
// sub, from a snapshot that covers it, at most timing.poll old or made
// since it was asked, and false where neither the queue nor accounting
// lists it. It waits for the snapshot: one that a caller's refresh, or the
// next once the current one is old, makes. A snapshot made before newer,
// where it isn't zero, is old, however recent: one that may predate what
// the caller knows has happened. Such a caller forces a snapshot no
// sooner than timing.forced after the last, so that many that ask at once
// share one.
func (p *poller) status(ctx context.Context, id, sub string, newer time.Time) (JobStatus, bool, error) {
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
		p.watch(id, sub)
		p.mu.Lock()
		s := p.snap
		fresh := !s.at.IsZero() && time.Since(s.at) < p.d.timing.poll && !s.at.Before(newer)
		// A refresh slower than timing.poll gives a snapshot that is old
		// already: it is the newest there is.
		if s.covered[id] && (fresh || !s.at.Before(asked) || newer.IsZero() && joined != 0 && s.gen >= joined) {
			p.mu.Unlock()
			if s.err != nil {
				return JobStatus{}, false, s.err
			}
			st, ok := s.jobs[id]
			return st, ok, nil
		}
		wait, next := p.running, s.at.Add(p.d.timing.poll)
		if wait != nil {
			joined = p.gen + 1
		}
		switch {
		case wait != nil || fresh:
		case !newer.IsZero() && !s.at.IsZero() && time.Since(s.at) < p.d.timing.forced:
			// Too soon for another: it waits for its time.
			next = s.at.Add(p.d.timing.forced)
		default:
			wait = make(chan struct{})
			p.running = wait
			go p.refresh(ctx, wait)
		}
		p.mu.Unlock()
		if err := p.await(ctx, wait, next); err != nil {
			return JobStatus{}, false, err
		}
	}
}

// await waits for the refresh wait to end, or, where none runs, as for a
// snapshot that doesn't cover a job, made too lately to make another,
// until next, when the next can be made.
func (p *poller) await(ctx context.Context, wait chan struct{}, next time.Time) error {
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
func (p *poller) refresh(ctx context.Context, done chan struct{}) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.d.timing.refresh)
	defer cancel()
	now := time.Now()
	p.mu.Lock()
	subs := make(map[string]string, len(p.live))
	for id, w := range p.live {
		if now.Sub(w.asked) > p.d.timing.idle {
			delete(p.live, id)
			continue
		}
		subs[id] = w.sub
	}
	p.mu.Unlock()
	ids := slices.Sorted(maps.Keys(subs))
	s := snapshot{at: now, covered: make(map[string]bool, len(ids)), jobs: map[string]JobStatus{}}
	for _, id := range ids {
		s.covered[id] = true
	}
	s.err = p.collect(ctx, ids, subs, s.jobs)
	p.mu.Lock()
	p.gen++
	s.gen = p.gen
	p.snap = s
	p.running = nil
	p.mu.Unlock()
	close(done)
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
func (p *poller) collect(ctx context.Context, ids []string, subs map[string]string, jobs map[string]JobStatus) error {
	info, err := p.d.info(ctx)
	if err != nil {
		return err
	}
	for c := range slices.Chunk(ids, chunk) {
		st, err := p.d.Scheduler.Statuses(ctx, c, info.Accounting)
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
		st, err := p.d.Scheduler.Accounting(ctx, c)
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
		st, err := p.d.Scheduler.Accounting(ctx, c)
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
