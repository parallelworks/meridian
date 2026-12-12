package main

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/parallelworks/foundation/problem"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/backend/hostproto"
	localbackend "github.com/parallelworks/meridian/backend/local"
	"github.com/parallelworks/meridian/backend/slurm"
)

// hostScheduler returns the slurm backend's Driver of the login node
// meridian host runs on, whose runs' directories are named by the
// coordinator's store, store, or "" for one that chooses none. It is built
// as slurmDriver builds the coordinator's own, of its own login node: it
// keeps what the compute nodes read in the home the cluster's nodes share
// (schedulerHome), its submissions in batch/, runs' directories in runs/,
// named by the run's and the store's IDs (schedulerRuns), whatever
// MERIDIAN_STATE_DIR says, which names this host's own state, and the
// binary jobs run, this one, in the cache's bin/<hex digest>/meridian
// (sharedBinary), where the coordinator put it, but where
// MERIDIAN_CACHE_DIR moves the binaries' cache. It differs from the
// coordinator's own in what it hasn't: a key, since it speaks of jobs by
// their own IDs (batch.Ref), which the coordinator names with its own; and
// variables to withhold of the environment it submits jobs with, the
// session's, which holds none of the coordinator's secret variables, and
// whose GODEBUG and MERIDIAN_ variables batch.Environ leaves out, as of
// any. A test changes it as c.schedulers does.
func (h *hostOp) hostScheduler(store string) (*batch.Driver, error) {
	state, cache, err := schedulerHome(h.c.getenv)
	if err != nil {
		return nil, err
	}
	runs := &schedulerRuns{dir: filepath.Join(state, "runs"), store: store}
	bin := &sharedBinary{dir: filepath.Join(cache, "bin"), self: localbackend.Runnable}
	d := &batch.Driver{
		Scheduler: &slurm.Scheduler{}, Dir: filepath.Join(state, "batch"),
		Binary: bin.get, RunDir: runs.runDir,
	}
	if h.c.schedulers != nil {
		h.c.schedulers(d)
	}
	return d, nil
}

// scheduled does op for req's member, a scheduler's, whose login node the
// host is, with the scheduler's Driver (hostScheduler), as the
// coordinator's own Driver of its own login node does, but of jobs by
// their own IDs, and the cluster they are on (hostproto's A scheduler's
// member). None of it starts a worker on the host, whose jobs start theirs
// on compute nodes, so none needs to know how one would start detached.
// check it refuses: a scheduler's placements are checked with status,
// which the coordinator gives the times a job's waits count from, which a
// session of its own, a process of its own, doesn't keep; a check of one
// job would start them again each time, and nothing asks for one.
func (h *hostOp) scheduled(ctx context.Context, op string, req *hostproto.Request) hostproto.Message {
	switch op {
	case hostproto.OpProbe:
		return h.schedulerProbe(ctx, req)
	case hostproto.OpPlace:
		return h.schedulerPlace(ctx, req)
	case hostproto.OpFind:
		d, err := h.hostScheduler("")
		if err != nil {
			return failed(err)
		}
		placed, found, err := d.FindJob(ctx, req.Member, req.Attempt)
		if err != nil {
			return failed(err)
		}
		if !found {
			return hostproto.Message{}
		}
		return hostproto.Message{Found: true, Placement: &placed.Placement, Scope: placed.Scope}
	case hostproto.OpStatus:
		return h.schedulerStatus(ctx, req)
	case hostproto.OpRelay:
		return h.relay(ctx, req)
	case hostproto.OpCheck:
		return hostproto.Message{Error: "host: a scheduler's member's placements are checked with status"}
	}
	if req.Placement == nil || req.Scope == "" {
		return hostproto.Message{Error: "host: a request without its placement, or the cluster it is on"}
	}
	d, err := h.hostScheduler("")
	if err != nil {
		return failed(err)
	}
	ref := batch.Ref{Attempt: req.Placement.Attempt, Scope: req.Scope, ID: req.Placement.ID}
	switch op {
	case hostproto.OpCancel:
		if err := d.CancelJob(ctx, req.Member, ref); err != nil {
			return failed(err)
		}
	case hostproto.OpForget:
		if err := d.ForgetJob(ctx, req.Member, ref); err != nil {
			return failed(err)
		}
	}
	return hostproto.Message{}
}

// schedulerProbe says whether the member can run a job, as the scheduler's
// Driver does: what keeps the Driver from being made, as a home that can't
// be told, is the member's.
func (h *hostOp) schedulerProbe(ctx context.Context, req *hostproto.Request) hostproto.Message {
	if req.Demand == nil {
		return hostproto.Message{Error: "host: a probe without its demand"}
	}
	d, err := h.hostScheduler("")
	if err != nil {
		if p, ok := errors.AsType[*problem.Problem](err); ok {
			return hostproto.Message{Fit: hostproto.FitOf(backend.Fit{Problem: p, Batch: true})}
		}
		return failed(err)
	}
	fit, err := d.Probe(ctx, req.Member, req.Demand.Demand())
	if err != nil {
		return failed(err)
	}
	return hostproto.Message{Fit: hostproto.FitOf(fit)}
}

// schedulerPlace submits the attempt's job, whose run's directory is in the
// home the cluster's nodes share, named as place names one on a host, a
// child run's in its root's (schedulerRuns), and returns its placement,
// by the job's own ID, with the cluster it is on.
func (h *hostOp) schedulerPlace(ctx context.Context, req *hostproto.Request) hostproto.Message {
	pl := req.Place
	if pl == nil || pl.Run == "" || pl.Store == "" {
		return hostproto.Message{Error: "host: a place without its attempt, run and store"}
	}
	d, err := h.hostScheduler(pl.Store)
	if err != nil {
		return failed(err)
	}
	r := pl.Request()
	r.Run, r.Root, r.Path = pl.Run, pl.Root, pl.Path
	placed, err := d.PlaceJob(ctx, req.Member, r)
	if err != nil {
		return failed(err)
	}
	return hostproto.Message{Placement: &placed.Placement, RunDir: placed.Placement.RunDir, Scope: placed.Scope}
}

// schedulerStatus says what has become of each placement asked about, in
// order, as the scheduler's Driver's Statuses does, from one look at them
// all; and the cluster its scheduler reaches, which is all it says where
// it is asked about none.
func (h *hostOp) schedulerStatus(ctx context.Context, req *hostproto.Request) hostproto.Message {
	if len(req.Placements) > hostproto.MaxPlacements {
		return hostproto.Message{Error: fmt.Sprintf("host: a status of %d placements, more than %d", len(req.Placements), hostproto.MaxPlacements)}
	}
	if len(req.Placements) > 0 && req.Scope == "" {
		return hostproto.Message{Error: "host: a status without the cluster its placements are on"}
	}
	d, err := h.hostScheduler("")
	if err != nil {
		return failed(err)
	}
	jobs := make([]batch.Watched, len(req.Placements))
	for i, j := range req.Placements {
		jobs[i] = batch.Watched{Attempt: j.Attempt, Scope: req.Scope, ID: j.ID, Ended: j.Ended, Stuck: j.Stuck}
	}
	var got []batch.Checked
	if len(jobs) > 0 {
		if got, err = d.Statuses(ctx, jobs); err != nil {
			return failed(err)
		}
	}
	scope, err := d.Scope(ctx)
	if err != nil {
		return failed(err)
	}
	m := hostproto.Message{Scope: scope, Statuses: make([]hostproto.JobStatus, len(got))}
	for i, c := range got {
		s := hostproto.JobStatus{ID: c.ID, Status: hostproto.StatusOf(c.Status), Ended: c.Ended, Stuck: c.Stuck}
		if c.Err != nil {
			f := failed(c.Err)
			s.Problem, s.Error = f.Problem, f.Error
		}
		m.Statuses[i] = s
	}
	return m
}
