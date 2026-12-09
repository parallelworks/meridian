package batch

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/internal/kindtest"
	"github.com/parallelworks/meridian/problems"
)

// TestProbeEstimate checks that Probe asks the scheduler when it would
// start the job Place would submit for the demand, but in the driver's
// directory: its walltime the job's timeout, or else the member's
// default, and the margin, its resources and its settings; and that a job
// it would start within ten seconds starts now, and one it would start
// later would queue.
func TestProbeEstimate(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		in   time.Duration
		want backend.Availability
	}{
		{-time.Minute, backend.StartsNow},
		{0, backend.StartsNow},
		{10 * time.Second, backend.StartsNow},
		{11 * time.Second, backend.WouldQueue},
		{time.Hour, backend.WouldQueue},
	} {
		f := newFake()
		d, clock := newDriver(t, f)
		f.start = clock.now().Add(tc.in)
		fit, err := d.Probe(t.Context(), testMember, backend.Demand{Resources: backend.Resources{MilliCPU: 1500}, TimeoutSeconds: 600})
		if err != nil || fit.Problem != nil || fit.Availability != tc.want {
			t.Errorf("a job the scheduler would start in %v: %+v, %v, want %v", tc.in, fit, err, tc.want)
		}
	}
	// No estimate, of a job the scheduler would take all the same, as one
	// whose nodes are drained, would queue.
	zero := newFake()
	zero.start = time.Time{}
	zero.noEstimate = true
	dz, _ := newDriver(t, zero)
	if fit, err := dz.Probe(t.Context(), testMember, backend.Demand{}); err != nil || fit.Problem != nil || fit.Availability != backend.WouldQueue {
		t.Errorf("no estimate: %+v, %v", fit, err)
	}
	f := newFake()
	d, _ := newDriver(t, f)
	m := &backend.Member{Name: "m", Settings: jsontext.Value(`{"partition":"debug"}`), DefaultTimeoutSeconds: 900}
	if _, err := d.Probe(t.Context(), m, backend.Demand{Resources: backend.Resources{Memory: 1 << 30}}); err != nil {
		t.Fatal(err)
	}
	if len(f.estimated) != 1 {
		t.Fatalf("Estimate was asked %d times", len(f.estimated))
	}
	job := f.estimated[0]
	if job.Dir != d.Dir || string(job.Script) != string(Script("/opt/meridian's/bin/meridian", d.Dir)) || job.WalltimeSeconds != 1200 ||
		job.Resources != (backend.Resources{Memory: 1 << 30}) || job.Settings.Partition != "debug" || job.Cluster != "test" || len(job.Environ) == 0 {
		t.Errorf("the job estimated is %+v", job)
	}
}

// TestProbeEstimateRefused checks that a job the scheduler refuses, as it
// would submit it, is scheduler_rejected, with what it said; that a
// problem, as a token sbatch can't do without, is the Fit's; that a
// failure that passes is Probe's error, which the coordinator tries again;
// and that a job whose walltime is longer than the member allows isn't
// asked about: the coordinator refuses it.
func TestProbeEstimateRefused(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, _ := newDriver(t, f)
	f.estimateErr = &Rejected{Said: "Invalid feature specification"}
	fit, err := d.Probe(t.Context(), testMember, backend.Demand{})
	if err != nil {
		t.Fatal(err)
	}
	if got := kindtest.Want(t, fit.Problem, problems.SchedulerRejected); got.Params["member"] != "m" || got.Params["reason"] != "Invalid feature specification" {
		t.Errorf("params %v", got.Params)
	}
	if !fit.Batch || fit.MaxWalltimeSeconds != 3600 {
		t.Errorf("the refused fit is %+v", fit)
	}

	f = newFake()
	d, _ = newDriver(t, f)
	f.estimateErr = problems.SchedulerTokenRequired.Problem(problems.Params{"host": "h"})
	fit, err = d.Probe(t.Context(), testMember, backend.Demand{})
	if err != nil {
		t.Fatal(err)
	}
	kindtest.Want(t, fit.Problem, problems.SchedulerTokenRequired)

	f = newFake()
	d, _ = newDriver(t, f)
	busy := errors.New("slurm: sbatch exited with status 1: allocation failure: Socket timed out on send/recv operation")
	f.estimateErr = busy
	if fit, err := d.Probe(t.Context(), testMember, backend.Demand{}); !errors.Is(err, busy) || fit.Problem != nil {
		t.Errorf("a busy controller: %+v, %v", fit, err)
	}

	f = newFake()
	d, _ = newDriver(t, f)
	// An hour, and the margin, where the partition allows an hour.
	fit, err = d.Probe(t.Context(), testMember, backend.Demand{TimeoutSeconds: 3600})
	if err != nil || fit.Problem != nil || fit.Availability != backend.WouldQueue || len(f.estimated) != 0 {
		t.Errorf("a walltime longer than the partition's: %+v, %v, %d estimates", fit, err, len(f.estimated))
	}
}

// TestProbeEstimateKept checks that an estimate is kept for 30 seconds,
// by what decides it: a second Probe for the same demand, as the
// coordinator's as it places a job it ranked, asks nothing; another
// demand, walltime or member settings asks again; a failure that passes
// is kept for 15 seconds, and a refusal for 30; and callers that ask at
// once share one try.
func TestProbeEstimateKept(t *testing.T) {
	t.Parallel()
	f := newFake()
	d, clock := newDriver(t, f)
	demand := backend.Demand{Resources: backend.Resources{MilliCPU: 1000}, TimeoutSeconds: 60}
	probe := func(m *backend.Member, demand backend.Demand) backend.Fit {
		t.Helper()
		fit, err := d.Probe(t.Context(), m, demand)
		if err != nil {
			t.Fatal(err)
		}
		return fit
	}
	asked := func(want int) {
		t.Helper()
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.estimated) != want {
			t.Errorf("Estimate was asked %d times, want %d", len(f.estimated), want)
		}
	}
	probe(testMember, demand)
	probe(testMember, demand)
	asked(1)
	probe(testMember, backend.Demand{Resources: backend.Resources{MilliCPU: 2000}, TimeoutSeconds: 60})
	asked(2)
	probe(testMember, backend.Demand{Resources: backend.Resources{MilliCPU: 1000}, TimeoutSeconds: 120})
	asked(3)
	probe(&backend.Member{Name: "m", Settings: jsontext.Value(`{"partition":"debug","walltime":600}`)}, demand)
	asked(4)
	// Another member of the same settings asks nothing.
	probe(&backend.Member{Name: "other", Settings: jsontext.Value(`{"partition":"debug"}`)}, demand)
	asked(4)
	clock.advance(29 * time.Second)
	probe(testMember, demand)
	asked(4)
	clock.advance(time.Second)
	probe(testMember, demand)
	asked(5)

	f.mu.Lock()
	f.estimateErr = errors.New("busy")
	f.mu.Unlock()
	clock.advance(30 * time.Second)
	for range 2 {
		if _, err := d.Probe(t.Context(), testMember, demand); err == nil {
			t.Error("a busy controller's failure isn't kept")
		}
	}
	asked(6)
	f.mu.Lock()
	f.estimateErr = &Rejected{Said: "no"}
	f.mu.Unlock()
	clock.advance(15 * time.Second)
	for range 2 {
		kindtest.Want(t, probe(testMember, demand).Problem, problems.SchedulerRejected)
	}
	asked(7)
	f.mu.Lock()
	f.estimateErr = nil
	f.mu.Unlock()
	clock.advance(29 * time.Second)
	kindtest.Want(t, probe(testMember, demand).Problem, problems.SchedulerRejected)
	clock.advance(time.Second)
	if fit := probe(testMember, demand); fit.Problem != nil {
		t.Errorf("after the refusal's 30 seconds: %+v", fit)
	}
	asked(8)

	// Callers that ask at once share one try.
	f.mu.Lock()
	f.estimateHold = make(chan struct{})
	f.mu.Unlock()
	clock.advance(30 * time.Second)
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() { probe(testMember, demand) })
	}
	for {
		f.mu.Lock()
		n := len(f.estimated)
		f.mu.Unlock()
		if n == 9 {
			break
		}
		time.Sleep(time.Millisecond) //nolint:forbidigo // the try in flight, which nothing signals
	}
	time.Sleep(10 * time.Millisecond) //nolint:forbidigo // time for the others to ask, were they to
	close(f.estimateHold)
	wg.Wait()
	asked(9)
}

// TestEstimatesBounded checks that the estimates kept are at most
// maxEstimates, those in flight aside.
func TestEstimatesBounded(t *testing.T) {
	t.Parallel()
	var e estimates
	e.m = map[string]*estimateEntry{}
	for i := range 3 * maxEstimates {
		_, _ = e.get(t.Context(), strconv.Itoa(i), time.Now, time.Hour, time.Hour, time.Minute, func(context.Context) (time.Time, error) { return time.Now(), nil })
		if len(e.m) > maxEstimates {
			t.Fatalf("%d estimates are kept", len(e.m))
		}
	}
}

// TestProbeOffers checks what a member that doesn't declare what it
// offers offers a job, a node: what its partition's largest node has, of
// CPUs and memory, capped as the partition caps a job's, and of GPUs of
// the member's type, or of any; that a job that asks for more is
// resources_exceed_member; that a declared resource wins; and that the
// nodes are asked of only for a job that asks for what the member doesn't
// declare, and kept as its partition is.
func TestProbeOffers(t *testing.T) {
	t.Parallel()
	nodes := []Node{
		{CPUs: 8, Memory: 32 << 30, GPUs: map[string]int64{}, KnownCPUs: true, KnownMemory: true, KnownGPUs: true},
		{CPUs: 4, Memory: 64 << 30, GPUs: map[string]int64{"a100": 2, "v100": 3}, KnownCPUs: true, KnownMemory: true, KnownGPUs: true},
		{CPUs: 2, Memory: 8 << 30, GPUs: map[string]int64{"": 4}, KnownCPUs: true, KnownMemory: true, KnownGPUs: true},
	}
	for _, tc := range []struct {
		name     string
		settings string
		declared backend.Resources
		part     Partition
		asks     backend.Resources
		resource string
		offers   int64
	}{
		{name: "cpu fits", asks: backend.Resources{MilliCPU: 8000}},
		{name: "cpu", asks: backend.Resources{MilliCPU: 8001}, resource: "cpu", offers: 8000},
		{name: "memory fits", asks: backend.Resources{Memory: 64 << 30}},
		{name: "memory", asks: backend.Resources{Memory: 64<<30 + 1}, resource: "memory", offers: 64 << 30},
		{name: "gpus of any type", asks: backend.Resources{GPU: 5}},
		{name: "gpus of any type, too many", asks: backend.Resources{GPU: 6}, resource: "gpu", offers: 5},
		{name: "gpus of the member's type", settings: `,"gpu-type":"a100"`, asks: backend.Resources{GPU: 3}, resource: "gpu", offers: 2},
		{name: "cpus capped", part: Partition{MaxCPUsPerNode: 3}, asks: backend.Resources{MilliCPU: 3001}, resource: "cpu", offers: 3000},
		{name: "memory capped", part: Partition{MaxMemPerNode: 16 << 30}, asks: backend.Resources{Memory: 16<<30 + 1}, resource: "memory", offers: 16 << 30},
		{name: "memory capped by cpu", part: Partition{MaxMemPerCPU: 1 << 30, MaxCPUsPerNode: 4}, asks: backend.Resources{Memory: 4<<30 + 1}, resource: "memory", offers: 4 << 30},
		{name: "declared wins", declared: backend.Resources{MilliCPU: 64000}, asks: backend.Resources{MilliCPU: 64000}},
		{name: "declared less", declared: backend.Resources{GPU: 1}, asks: backend.Resources{GPU: 2}, resource: "gpu", offers: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFake()
			p := tc.part
			p.Name, p.State, p.Up, p.MaxSeconds = "debug", "UP", true, 3600
			f.parts["debug"] = p
			f.nodes = map[string][]Node{"debug": nodes}
			d, _ := newDriver(t, f)
			m := &backend.Member{Name: "m", Settings: jsontext.Value(`{"partition":"debug"` + tc.settings + `}`), Resources: tc.declared}
			fit, err := d.Probe(t.Context(), m, backend.Demand{Resources: tc.asks})
			if err != nil {
				t.Fatal(err)
			}
			if tc.resource == "" {
				if fit.Problem != nil {
					t.Errorf("the fit is %+v", fit)
				}
				return
			}
			got := kindtest.Want(t, fit.Problem, problems.ResourcesExceedMember)
			if got.Params["resource"] != tc.resource || got.Params["offers"] != tc.offers || got.Params["member"] != "m" {
				t.Errorf("params %v, want %s, %d", got.Params, tc.resource, tc.offers)
			}
		})
	}
	f := newFake()
	f.nodes = map[string][]Node{"debug": nodes}
	d, _ := newDriver(t, f)
	for _, asks := range []backend.Resources{{}, {}} {
		if _, err := d.Probe(t.Context(), testMember, backend.Demand{Resources: asks}); err != nil {
			t.Fatal(err)
		}
	}
	m := &backend.Member{Name: "m", Settings: jsontext.Value(`{"partition":"debug"}`), Resources: backend.Resources{MilliCPU: 1000}}
	if _, err := d.Probe(t.Context(), m, backend.Demand{Resources: backend.Resources{MilliCPU: 1000}}); err != nil {
		t.Fatal(err)
	}
	if len(f.nodesAsked) != 0 {
		t.Errorf("the nodes were asked of for jobs that ask for nothing undeclared: %v", f.nodesAsked)
	}
	for range 2 {
		if _, err := d.Probe(t.Context(), testMember, backend.Demand{Resources: backend.Resources{Memory: 1}}); err != nil {
			t.Fatal(err)
		}
	}
	if len(f.nodesAsked) != 1 || f.nodesAsked[0] != "debug" {
		t.Errorf("the nodes were asked of %v", f.nodesAsked)
	}
}

// TestNodeOffers checks what a partition's nodes offer where one of them
// doesn't say what it has, or there are none: the scheduler decides.
func TestNodeOffers(t *testing.T) {
	t.Parallel()
	known := Node{CPUs: 2, Memory: 1 << 30, KnownCPUs: true, KnownMemory: true, KnownGPUs: true}
	cpu, memory, gpu := nodeOffers(&Settings{}, Partition{}, []Node{known, {CPUs: 64, Memory: 1, KnownMemory: true, KnownGPUs: true}})
	if cpu.known || !memory.known || memory.value != 1<<30 || !gpu.known || gpu.value != 0 {
		t.Errorf("a node whose CPUs aren't known: %+v, %+v, %+v", cpu, memory, gpu)
	}
	cpu, memory, gpu = nodeOffers(&Settings{}, Partition{MaxMemPerCPU: 1}, []Node{{Memory: 1 << 30, KnownMemory: true}})
	if cpu.known || memory.known || gpu.known {
		t.Errorf("a partition that caps memory by CPUs, a node whose CPUs aren't known: %+v, %+v, %+v", cpu, memory, gpu)
	}
	if cpu, memory, gpu := nodeOffers(&Settings{}, Partition{}, nil); cpu.known || memory.known || gpu.known {
		t.Errorf("no nodes: %+v, %+v, %+v", cpu, memory, gpu)
	}
}
