//go:build unix

package slurm

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/internal/kindtest"
	"github.com/parallelworks/meridian/internal/schedtest"
	"github.com/parallelworks/meridian/problems"
)

// TestFixtureEstimates checks sbatch --test-only's estimate, as each
// release prints it: in Unix seconds, with SLURM_TIME_FORMAT=%s (18a, 18c,
// 18q, 18w), or else in its default form, in the local time (18b, 18f); on
// a busy node, when the job that holds it ends, as squeue says (18e, 18g);
// and that --quiet keeps it from being printed (18u), and --verbose
// doesn't (18v).
func TestFixtureEstimates(t *testing.T) {
	t.Parallel()
	for _, release := range releases {
		for _, name := range []string{"18a-test-only-idle", "18c-test-only-resources", "18q-test-only-partition-hidden", "18w-test-only-begin", "18v-test-only-verbose"} {
			_, stderr, code := captured(t, release, name)
			got, err := parseEstimate(stderr)
			if err != nil || code != 0 || got.Unix() < 1_700_000_000 {
				t.Errorf("%s %s: %v, %v, exit %d", release, name, got, err, code)
			}
		}
		for _, name := range []string{"18b-test-only-idle-default-format", "18f-test-only-busy-default-format"} {
			_, stderr, _ := captured(t, release, name)
			got, err := parseEstimate(stderr)
			if err != nil || got.Location() != time.Local || !strings.Contains(stderr, " to start at "+got.Format("2006-01-02T15:04:05")+" using ") {
				t.Errorf("%s %s: %v, %v", release, name, got, err)
			}
		}
		_, stderr, _ := captured(t, release, "18e-test-only-busy")
		busy, err := parseEstimate(stderr)
		out, _, _ := captured(t, release, "18g-squeue-busy-start-end")
		_, end, _ := strings.Cut(strings.TrimSpace(out), "|")
		if want, ok := epoch(end); err != nil || !ok || !busy.Equal(want) {
			t.Errorf("%s: the estimate on a busy node is %v, %v, and its job ends at %v", release, busy, err, want)
		}
		if _, stderr, code := captured(t, release, "18u-test-only-quiet"); code != 0 || stderr != "" {
			t.Errorf("%s: --quiet's --test-only: %d, %q", release, code, stderr)
		}
	}
	for _, stderr := range []string{"", "sbatch: Job 2 to start at Tomorrow using 1 processors\n", "sbatch: error: something\n"} {
		if got, err := parseEstimate(stderr); err == nil || problems.IsProblem(err) {
			t.Errorf("%q: %v, %v", stderr, got, err)
		}
	}
}

// TestFixtureTestOnlyRefusals checks what sbatch --test-only's refusals
// are, in every release: a rejection, with what it said, of sbatch's own
// refusal, of an option, and of the controller's that real sbatch makes of
// the same job too (permanent); no estimate, of the controller's others,
// as of more than any node has, the same text as of a drained node's job;
// and an error to try again of a busy controller's.
func TestFixtureTestOnlyRefusals(t *testing.T) {
	t.Parallel()
	said := map[string]string{
		"18h-test-only-constraint":          "Invalid feature specification",
		"18m-test-only-mem-too-big":         "",
		"18n-test-only-cpus-too-many":       "",
		"18o-test-only-gpus-too-many":       "",
		"18r-test-only-partition-nosuch":    "Invalid partition name specified (invalid partition specified: nosuch)",
		"18s-test-only-time-bogus":          "Invalid --time specification",
		"17c-sbatch-unknown-option":         "unrecognized option '--nosuch=1'",
		"17d-sbatch-ambiguous-option":       "option '--me=1' is ambiguous; possibilities: '--mem' '--mem-bind' '--mem-per-cpu' '--mem-per-gpu'",
		"17e-sbatch-argument-not-allowed":   "option '--hold' doesn't allow an argument",
		"18k-test-only-account-nosuch":      "Invalid account or account/partition combination specified",
		"18l-test-only-account-other":       "Invalid account or account/partition combination specified",
		"18j-test-only-qos-nosuch":          "",
		"18i-test-only-over-partition-time": "",
		// More nodes than MaxNodes, of EnforcePartLimits NO, ANY and ALL.
		"64a-test-only": "",
		"70a-test-only": "Node count specification invalid",
		"73a-test-only": "Node count specification invalid",
	}
	seen := 0
	for _, release := range releases {
		for name, want := range said {
			if _, err := os.Stat(filepath.Join("testdata", release, name+".exit")); err != nil {
				continue
			}
			_, stderr, code := captured(t, release, name)
			if code == 0 {
				continue
			}
			seen++
			err := estimateRefused(&exitError{command: "sbatch", code: code, stderr: stderr}, false)
			r, ok := errors.AsType[*batch.Rejected](err)
			switch {
			case want == "" && err != nil:
				t.Errorf("%s %s: %v, want no estimate", release, name, err)
			case want != "" && (!ok || r.Said != want):
				t.Errorf("%s %s: %v, want a rejection saying %q", release, name, err, want)
			}
		}
	}
	if seen != 4*12+2 {
		t.Errorf("%d refusals were captured", seen)
	}
	for _, stderr := range []string{
		"allocation failure: Socket timed out on send/recv operation\n",
		"allocation failure: Unable to contact slurm controller (connect failure)\n",
	} {
		err := estimateRefused(&exitError{command: "sbatch", code: 1, stderr: stderr}, false)
		if _, ok := errors.AsType[*batch.Rejected](err); ok || err == nil {
			t.Errorf("%q: %v, want an error to try again", stderr, err)
		}
	}
	err := estimateRefused(&exitError{command: "sbatch", code: 1, stderr: "allocation failure: " + authFailed + "\n"}, true)
	kindtest.Want(t, err, problems.SchedulerTokenRequired)
}

// TestFixtureTestOnlyPairs checks, of each pair of --test-only and real
// sbatch of the same job, in every release (testdata's NNa and NNb), that
// --test-only's refusal is a rejection only where real sbatch refuses the
// job too, with the same text; and that each of permanent is one such a
// pair shows, and so are drained, down and reserved nodes, which real
// sbatch takes.
func TestFixtureTestOnlyPairs(t *testing.T) {
	t.Parallel()
	shown := map[string]bool{}
	queued := 0
	for _, release := range releases {
		names, err := filepath.Glob(filepath.Join("testdata", release, "[2-7][0-9]a-test-only.exit"))
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range names {
			n := strings.TrimSuffix(filepath.Base(file), "a-test-only.exit")
			_, stderr, code := captured(t, release, n+"a-test-only")
			_, real, realCode := captured(t, release, n+"b-sbatch")
			if code == 0 {
				continue
			}
			err := estimateRefused(&exitError{command: "sbatch", code: code, stderr: stderr}, false)
			r, rejected := errors.AsType[*batch.Rejected](err)
			if !rejected && err != nil {
				t.Errorf("%s %s: %v", release, n, err)
				continue
			}
			failed := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(stderr), "allocation failure: "))
			switch {
			case rejected && (realCode == 0 || !strings.Contains(real, "Batch job submission failed: "+r.Said)):
				t.Errorf("%s %s: --test-only's %q is a rejection, and real sbatch exits %d: %q", release, n, r.Said, realCode, real)
			case rejected:
				shown[r.Said] = true
			case realCode == 0:
				queued++
			}
			if !rejected && slices.Contains(permanent, failed) {
				t.Errorf("%s %s: %q isn't a rejection", release, n, failed)
			}
		}
	}
	for _, p := range permanent {
		if !shown[p] && p != "Invalid partition name specified" {
			t.Errorf("no pair shows %q", p)
		}
	}
	// Drained (22, 23), down (24) and reserved (25), and 21.08's and
	// 23.11's more CPUs than a node has (30), in each release.
	if queued < 4*4+2 {
		t.Errorf("%d jobs --test-only refused were queued", queued)
	}
}

// TestEstimate checks that Estimate runs sbatch --test-only with the
// options Submit would give the job, its script on standard input, in the
// environment Submit would, but with SLURM_TIME_FORMAT=%s, and reads when
// the job would start; that a refusal is a *batch.Rejected; and that an
// environment that would send it to another cluster is refused.
func TestEstimate(t *testing.T) {
	t.Parallel()
	start := time.Unix(1_900_000_000, 0)
	s, c := newScheduler(t, func(st *schedtest.State) { st.TestOnly.Start = start })
	dir := t.TempDir()
	job := &batch.Job{
		Name: "meridian-estimate", Dir: dir, Script: []byte("#!/bin/sh\n"), Cluster: "fixture",
		Environ:         c.Env([]string{"SLURM_JWT=the-token", "SLURM_TIME_FORMAT=relative"}),
		WalltimeSeconds: 600, Resources: backend.Resources{Memory: 1 << 30},
		Settings: &batch.Settings{Partition: "debug", Directives: []batch.Directive{{Text: "-C a100", Args: []string{"--constraint=a100"}}}},
	}
	got, err := s.Estimate(t.Context(), job)
	if err != nil || !got.Equal(start) {
		t.Fatalf("Estimate: %v, %v", got, err)
	}
	want := append([]string{"--test-only"}, submitArgs(job)...)
	if calls := c.Calls(t, "sbatch"); len(calls) != 1 || !slices.Equal(calls[0], want) || len(c.State(t).Jobs) != 0 {
		t.Errorf("sbatch was called with %q, want %q", calls, want)
	}
	if got := c.TimeFormats(t, "sbatch"); !slices.Equal(got, []string{"%s"}) {
		t.Errorf("sbatch ran with SLURM_TIME_FORMAT %q", got)
	}
	refused, err := os.ReadFile("testdata/23.11.4-accounting/18k-test-only-account-nosuch.stderr")
	if err != nil {
		t.Fatal(err)
	}
	c.Update(t, func(st *schedtest.State) { st.TestOnly = schedtest.TestOnly{Stderr: string(refused), Exit: 1} })
	_, err = s.Estimate(t.Context(), job)
	if r, ok := errors.AsType[*batch.Rejected](err); !ok || r.Said != "Invalid account or account/partition combination specified" {
		t.Errorf("a refusal: %v", err)
	}
	drained, err := os.ReadFile("testdata/24.11.5/22a-test-only.stderr")
	if err != nil {
		t.Fatal(err)
	}
	c.Update(t, func(st *schedtest.State) { st.TestOnly = schedtest.TestOnly{Stderr: string(drained), Exit: 1} })
	if got, err := s.Estimate(t.Context(), job); err != nil || !got.IsZero() {
		t.Errorf("a drained node: %v, %v, want no estimate", got, err)
	}
	job.Environ = append(c.Env(nil), "SBATCH_CLUSTERS=other")
	_, err = s.Estimate(t.Context(), job)
	kindtest.Want(t, err, problems.SchedulerClusterVariable)
}

// TestFixtureNodes checks what Nodes reads of scontrol --all --oneliner
// show node, in every release: n1, of the debug partition, a hidden one,
// hidden, and a down one, down, drained or not (21, 36), of two CPUs, its
// memory and two GPUs of the type tesla; but for what it keeps for the
// system, a CPU and 200 megabytes (50), which sinfo shows it with all the
// same (51); nothing of a partition it isn't of, or of a hidden one,
// without --all (36b); and a partition's caps, as scontrol shows them
// (20g).
func TestFixtureNodes(t *testing.T) {
	t.Parallel()
	n1 := batch.Node{CPUs: 2, Memory: 1000 << 20, GPUs: map[string]int64{"tesla": 2}, KnownCPUs: true, KnownMemory: true, KnownGPUs: true}
	spec := n1
	spec.CPUs, spec.MemSpec = 1, 200<<20
	for _, release := range releases {
		for name, want := range map[string]batch.Node{"21-scontrol-show-node-drained": n1, "36-scontrol-show-node": n1, "50-scontrol-show-node-spec": spec} {
			out, _, code := captured(t, release, name)
			for _, partition := range []string{"debug", "hidden", "down"} {
				if got := parseNodes(out, partition); code != 0 || len(got) != 1 || !nodeEqual(got[0], want) {
					t.Errorf("%s %s, of %s: %+v, want %+v", release, name, partition, got, want)
				}
			}
			if got := parseNodes(out, "gpu"); len(got) != 0 {
				t.Errorf("%s %s, of a partition it isn't of: %+v", release, name, got)
			}
		}
		out, _, _ := captured(t, release, "36b-scontrol-show-node-not-all")
		if got := parseNodes(out, "hidden"); len(got) != 0 {
			t.Errorf("%s: a hidden partition's nodes, without --all: %+v", release, got)
		}
		if out, _, _ := captured(t, release, "51-sinfo-nodes-spec"); !strings.HasPrefix(out, "n1|2|1000|") {
			t.Errorf("%s: sinfo of a node that keeps a CPU and memory: %q", release, out)
		}
		out, _, _ = captured(t, release, "20g-scontrol-show-partition-caps")
		caps := map[string][3]int64{}
		for _, p := range parsePartitions(out) {
			caps[p.Name] = [3]int64{p.MaxCPUsPerNode, p.MaxMemPerNode, p.MaxMemPerCPU}
		}
		want := map[string][3]int64{"debug": {}, "down": {}, "hidden": {}, "capped": {1, 500 << 20, 0}, "percpu": {0, 0, 300 << 20}}
		if !maps.Equal(caps, want) {
			t.Errorf("%s: the partitions' caps are %v, want %v", release, caps, want)
		}
	}
}

// nodeEqual reports whether a and b are the same.
func nodeEqual(a, b batch.Node) bool {
	return a.CPUs == b.CPUs && a.Memory == b.Memory && a.MemSpec == b.MemSpec && maps.Equal(a.GPUs, b.GPUs) &&
		a.KnownCPUs == b.KnownCPUs && a.KnownMemory == b.KnownMemory && a.KnownGPUs == b.KnownGPUs
}

// TestParseNodes checks what parseNodes reads of each node's line: gres
// of a type, or none, of the sockets they are on, several, and others than
// GPUs; CPUs kept for the system, by CPUEfctv, or else CPUSpecList, of
// 21.08, and unknown where neither says how many; a key a later field
// holds, as a Reason can, which doesn't count; and a count it can't read,
// which is unknown.
func TestParseNodes(t *testing.T) {
	t.Parallel()
	const of = " Partitions=p,q"
	for line, want := range map[string]batch.Node{
		"NodeName=n1 CPUTot=64 RealMemory=256000 Gres=(null)" + of:                          {CPUs: 64, Memory: 256000 << 20, GPUs: map[string]int64{}, KnownCPUs: true, KnownMemory: true, KnownGPUs: true},
		"NodeName=n2 CPUEfctv=6 CPUTot=8 RealMemory=1000 Gres=gpu:2(S:0-1)" + of:            {CPUs: 6, Memory: 1000 << 20, GPUs: map[string]int64{"": 2}, KnownCPUs: true, KnownMemory: true, KnownGPUs: true},
		"NodeName=n3 CPUTot=8 RealMemory=1000 Gres=gpu:a100:4(S:0),gpu:v100:2,shard:8" + of: {CPUs: 8, Memory: 1000 << 20, GPUs: map[string]int64{"a100": 4, "v100": 2}, KnownCPUs: true, KnownMemory: true, KnownGPUs: true},
		"NodeName=n4 CPUTot=8 CoreSpecCount=2 CPUSpecList=0-1,6 RealMemory=1000 MemSpecLimit=100 Gres=(null)" + of: {
			CPUs: 5, Memory: 1000 << 20, MemSpec: 100 << 20, GPUs: map[string]int64{}, KnownCPUs: true, KnownMemory: true, KnownGPUs: true,
		},
		"NodeName=n5 CPUTot=8 CoreSpecCount=2 RealMemory=1000 Gres=(null)" + of:             {CPUs: 8, Memory: 1000 << 20, GPUs: map[string]int64{}, KnownMemory: true, KnownGPUs: true},
		"NodeName=n6 CPUTot=N/A RealMemory=x Gres=gpu:a100:1K" + of:                         {},
		"NodeName=n7 CPUTot=2 RealMemory=1000 Gres=gpu:a:b:2" + of + " Reason=Partitions=x": {CPUs: 2, Memory: 1000 << 20, KnownCPUs: true, KnownMemory: true},
	} {
		got := parseNodes(line+"\n", "q")
		if len(got) != 1 || !nodeEqual(got[0], want) {
			t.Errorf("%q: %+v, want %+v", line, got, want)
		}
	}
	if got := parseNodes("NodeName=n1 CPUTot=2 Partitions=other Reason=Partitions=q\nNo nodes in the system\n", "q"); len(got) != 0 {
		t.Errorf("of another partition: %+v", got)
	}
}

// TestNodes checks scontrol's arguments, of the partition's nodes as it
// names them, what Nodes reads of the fake's, a list's that names a node
// that isn't shown, as a FUTURE one, among them; and that a list that
// isn't one isn't given to scontrol, and that one too long to ask of, or
// none, has no nodes that can be told.
func TestNodes(t *testing.T) {
	t.Parallel()
	s, c := newScheduler(t, func(st *schedtest.State) {
		st.Partitions[0].Nodes = []schedtest.Node{{Name: "n1", CPUs: "4", Memory: "8000", Gres: "gpu:a100:2"}, {Name: "n2", CPUs: "2", Memory: "4000", MemSpecLimit: "500"}}
	})
	got, err := s.Nodes(t.Context(), batch.Partition{Name: "debug", Nodes: "n1,n2"})
	if err != nil || len(got) != 2 || got[0].CPUs != 4 || got[0].GPUs["a100"] != 2 || got[1].Memory != 4000<<20 || got[1].MemSpec != 500<<20 {
		t.Errorf("Nodes: %+v, %v", got, err)
	}
	if calls := c.Calls(t, "scontrol"); len(calls) != 1 || !slices.Equal(calls[0], []string{"--all", "--oneliner", "show", "node", "n1,n2"}) {
		t.Errorf("scontrol was called with %q", calls)
	}
	got, err = s.Nodes(t.Context(), batch.Partition{Name: "debug", Nodes: "n1,n9"})
	if err != nil || len(got) != 1 || got[0].CPUs != 4 {
		t.Errorf("Nodes of a list that names a node that isn't shown: %+v, %v", got, err)
	}
	// Of a list that isn't one, too, as none at all, rather than an error
	// a Probe would never get past.
	for _, nodes := range []string{"", "(null)", strings.Repeat("n1,", maxHostlist/3+1), "-n1", "n1 n2", "n1;n2", "n[1-2]\n"} {
		if got, err := s.Nodes(t.Context(), batch.Partition{Name: "debug", Nodes: nodes}); err != nil || got != nil {
			t.Errorf("Nodes of %.20q: %+v, %v", nodes, got, err)
		}
	}
	if n := len(c.Calls(t, "scontrol")); n != 2 {
		t.Errorf("scontrol was called %d times", n)
	}
}

// TestFixtureSelect checks, in every release, whether jobs are given
// memory, as scontrol show config's SelectTypeParameters says: not of
// CR_CPU (60), and of CR_CORE_MEMORY and CR_CPU_MEMORY (65, 71); and of
// a partition of its own CR_CORE, not, and of one that says NONE, as the
// cluster (66); and each partition's nodes, as scontrol shows them, a
// list, and what scontrol shows of the nodes of such a list, which has a
// FUTURE node in it, and has it exit 1 (61, 62).
func TestFixtureSelect(t *testing.T) {
	t.Parallel()
	for _, release := range releases {
		for name, want := range map[string]bool{"60-scontrol-show-config": false, "65-scontrol-show-config": true, "71-scontrol-show-config": true} {
			out, _, _ := captured(t, release, name)
			if got := parseConfig(out).MemoryConsumable; got != want {
				t.Errorf("%s %s: memory is given to jobs: %v", release, name, got)
			}
		}
		out, _, _ := captured(t, release, "66-scontrol-show-partition")
		parts := map[string]partition{}
		for _, p := range parsePartitions(out) {
			parts[p.Name] = p
		}
		if p := parts["own"]; !p.OwnSelect || p.MemoryConsumable {
			t.Errorf("%s: the partition of CR_CORE: %+v", release, p)
		}
		if p := parts["debug"]; p.OwnSelect || p.Nodes != "n1" {
			t.Errorf("%s: the partition of NONE: %+v", release, p)
		}
		if p := parts["multi"]; p.Nodes != "n[1-3,9]" || !hostlistPattern.MatchString(p.Nodes) {
			t.Errorf("%s: the partition of four nodes: %+v", release, p)
		}
		out, _, code := captured(t, release, "62-scontrol-show-node-hostlist")
		if got := parseNodes(out, "multi"); code != 1 || len(got) != 3 {
			t.Errorf("%s: the nodes of n[1-3,9], of which n9 is FUTURE: %d, %+v", release, code, got)
		}
		// Of a node not shown, a line, Node n9 not found, on standard
		// output, and nothing on standard error.
		for _, name := range []string{"62d-scontrol-show-node-nosuch", "62e-scontrol-show-node-some-nosuch", "62f-scontrol-show-node-future"} {
			if out, stderr, code := captured(t, release, name); code != 1 || !strings.HasSuffix(out, " not found\n") || stderr != "" {
				t.Errorf("%s %s: %d, %q, %q", release, name, code, out, stderr)
			}
		}
	}
	for value, want := range map[string][2]bool{
		"CR_Memory": {true, false}, "CR_CPU_MEMORY": {true, false}, "cr_core_memory": {true, true}, "CR_Socket_Memory,CR_LLN": {true, true},
		"CR_CPU": {false, false}, "CR_CORE": {false, true}, "CR_SOCKET": {false, true}, "NONE": {false, false}, "": {false, false},
		"CR_CPU,OTHER_CONS_RES": {false, false}, "MEMORY": {false, false}, "CR_CORE,CR_ONE_TASK_PER_CORE": {false, true},
		"CR_CPU,CR_CORE_DEFAULT_DIST_BLOCK": {false, false}, "CR_CPU,CR_SOCKET_MEMORY": {false, false},
	} {
		if got := [2]bool{memorySelected(value), coreOrSocket(value)}; got != want {
			t.Errorf("%q gives memory, and lets a partition's own count: %v, want %v", value, got, want)
		}
	}
}

// TestFixturePartitionSelect checks, in every release, when a partition's
// own SelectTypeParameters counts, as Slurm says by what it does of a job
// of 950 of a node's 1000 megabytes, 200 of which the node keeps for the
// system: a partition of CR_Core_Memory of a cluster of CR_CPU doesn't,
// and runs it (77); one of CR_Core of a cluster of CR_CPU_Memory doesn't,
// and refuses it (79); and one of CR_Core_Memory of a cluster of CR_Core,
// with a flag beside it, does, and refuses it (81), and runs one of 750
// (82); and the cluster's other partition, which says nothing, runs one of
// 950 (83). Where memory is given, the node offers 800 megabytes, and
// otherwise 1000.
func TestFixturePartitionSelect(t *testing.T) {
	t.Parallel()
	confSelect := func(release, conf, prefix string) string {
		data, err := os.ReadFile(filepath.Join("testdata", release, conf))
		if err != nil {
			t.Fatal(err)
		}
		for line := range strings.Lines(string(data)) {
			if _, v, ok := strings.Cut(line, " SelectTypeParameters="); strings.HasPrefix(line, prefix) && ok {
				return strings.Fields(v)[0]
			}
			if v, ok := strings.CutPrefix(line, prefix); ok && prefix == "SelectTypeParameters=" {
				return strings.TrimSpace(v)
			}
		}
		t.Fatalf("%s %s has no %s", release, conf, prefix)
		return ""
	}
	own := func(t *testing.T, release, name string) batch.Partition {
		t.Helper()
		out, _, _ := captured(t, release, name)
		for _, p := range parsePartitions(out) {
			if p.Name == "own" {
				return p.Partition
			}
		}
		t.Fatalf("%s %s has no partition own", release, name)
		return batch.Partition{}
	}
	for _, release := range releases {
		config := func(name string) *batch.Info {
			out, _, _ := captured(t, release, name)
			return parseConfig(out)
		}
		b := &batch.Info{MemoryConsumable: memorySelected(confSelect(release, "slurm-75b.conf", "SelectTypeParameters=")), PartitionSelect: coreOrSocket(confSelect(release, "slurm-75b.conf", "SelectTypeParameters="))}
		cSel := confSelect(release, "slurm-75c.conf", "PartitionName=own")
		cOwn := batch.Partition{OwnSelect: true, MemoryConsumable: memorySelected(cSel)}
		for _, tc := range []struct {
			pair string
			info *batch.Info
			p    batch.Partition
			asks int64
		}{
			{"77", config("75-scontrol-show-config"), own(t, release, "76-scontrol-show-partition"), 950},
			{"79", b, own(t, release, "78-scontrol-show-partition"), 950},
			{"81", config("80-scontrol-show-config"), cOwn, 950},
			{"82", config("80-scontrol-show-config"), cOwn, 750},
			{"83", config("80-scontrol-show-config"), batch.Partition{}, 950},
		} {
			offers := int64(1000)
			if tc.p.GivesMemory(tc.info) {
				offers -= 200
			}
			_, _, code := captured(t, release, tc.pair+"b-sbatch")
			if fits := tc.asks <= offers; fits != (code == 0) {
				t.Errorf("%s %s: a job of %d megabytes, of %d offered, fits: %v, and sbatch exited %d", release, tc.pair, tc.asks, offers, fits, code)
			}
		}
	}
}

// TestNodesTruncated checks that a partition's nodes whose read is longer
// than the most a command's output is read of are none that can be told,
// not an error: what a job may ask is left to Slurm.
func TestNodesTruncated(t *testing.T) {
	t.Parallel()
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "scontrol"), []byte("#!/bin/sh\nhead -c 17000000 /dev/zero\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	s := &Scheduler{Environ: []string{"PATH=" + bin + ":/usr/bin:/bin"}}
	if got, err := s.Nodes(t.Context(), batch.Partition{Name: "debug", Nodes: "n[1-30000]"}); err != nil || got != nil {
		t.Errorf("Nodes of a read that is truncated: %+v, %v", got, err)
	}
}
