//go:build linux || darwin || freebsd

package main

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/cmd/meridian/internal/local"
	"github.com/parallelworks/meridian/internal/slurmtest"
)

// The TestSlurmLive tests run meridian run on a member of the slurm
// backend of make test-slurm's cluster (internal/slurmtest), with its
// driver as meridian run registers it for a user, and Slurm's own
// commands, on the PATH: each job's script runs the copy of the test
// binary that the driver makes in the cache in the home, as meridian
// batch, which starts it as meridian worker, which reaches the
// coordinator at the container's private address. They run one at a
// time: they share the cluster's one node, and some take it down.

// slurmLive sets up meridian run with a group, hpc, of one member of the
// slurm backend, on the cluster's debug partition, and returns its
// environment and the directory of its submissions. The user's jobs are
// cancelled as the test ends, so that none of a test that failed holds
// the node for the next.
func slurmLive(t *testing.T) (map[string]string, string) {
	t.Helper()
	slurmtest.Required(t)
	needPrivateAddress(t)
	slurmtest.CancelJobs(t)
	env := runEnv(t)
	if err := os.MkdirAll(env[local.EnvConfigDir], 0o700); err != nil {
		t.Fatal(err)
	}
	groups := "hpc:\n  members:\n    - {name: cluster, backend: slurm, settings: {partition: debug}}\n"
	if err := os.WriteFile(filepath.Join(env[local.EnvConfigDir], local.GroupsFile), []byte(groups), 0o600); err != nil {
		t.Fatal(err)
	}
	return env, filepath.Join(env["HOME"], ".local", "state", "meridian", "batch")
}

// liveJobs returns the IDs of the cluster's jobs of the submissions in
// dir, which the driver keeps until it forgets their attempts.
func liveJobs(dir string) []string {
	files, _ := filepath.Glob(filepath.Join(dir, "*", "*", batch.JobFile))
	var ids []string
	for _, f := range files {
		if data, err := os.ReadFile(f); err == nil { //nolint:gosec // a test's
			ids = append(ids, strings.TrimSpace(string(data)))
		}
	}
	slices.Sort(ids)
	return ids
}

// liveStarted waits until meridian run, with --format json, says a step
// started for the nth time, and returns the ID of the cluster's job of
// the newest submission.
func liveStarted(t *testing.T, cmd *commandRun, dir string, n int) string {
	t.Helper()
	detail := func() string { return cmd.stdout.String() + cmd.stderr.String() + jobOutput(dir) }
	waitUntil(t, "the step to start", func() bool { return strings.Count(cmd.stdout.String(), `"kind":"step.started"`) >= n }, detail)
	ids := liveJobs(dir)
	if len(ids) == 0 {
		t.Fatalf("no submission has a job as the step runs\n%s", detail())
	}
	return ids[len(ids)-1]
}

// endedIn returns what the command did once it has ended, or fails the
// test after limit.
func endedIn(t *testing.T, cmd *commandRun, limit time.Duration, dir string) result {
	t.Helper()
	select {
	case r := <-cmd.done:
		return r
	case <-time.After(limit):
		t.Fatalf("the command hasn't ended after %v:\n%s%s\nthe jobs' output:\n%s", limit, cmd.stdout.String(), cmd.stderr.String(), jobOutput(dir))
		return result{}
	}
}

// liveEnded returns how each attempt of meridian run's JSON lines ended, as
// end/reason, and how the job did, as outcome/reason.
func liveEnded(t *testing.T, stdout string) (attempts []string, job string) {
	t.Helper()
	for _, l := range killedLines(t, stdout) {
		switch l.Kind {
		case "attempt.ended":
			attempts = append(attempts, l.End+"/"+l.Reason)
		case "job.finished":
			job = l.Outcome + "/" + l.Reason
		}
	}
	return attempts, job
}

var jobLine = regexp.MustCompile(`^job (\d+) on ` + slurmtest.Node + `\n$`)

// TestSlurmLiveEndToEnd checks that meridian run runs a job on the
// cluster: its step runs in a job of the cluster's, on its node, and
// ends in success; its log reaches the coordinator; the cluster's job is
// the driver's, by its name, and completes; and the driver forgets its
// submission once the run has ended.
func TestSlurmLiveEndToEnd(t *testing.T) {
	env, dir := slurmLive(t)
	workflow := writeFile(t, "w.yaml", "jobs:\n  main:\n    runs-on: {execution-group: hpc}\n    steps:\n      - run: echo job $SLURM_JOB_ID on $(hostname)\n")
	r := endedIn(t, startCommand(t, env, nil, "run", workflow), 3*time.Minute, dir)
	if r.code != exitOK || !strings.HasSuffix(r.stdout, "run 1 finished: success\n") {
		t.Fatalf("meridian run: %+v\nthe job's output:\n%s", r, jobOutput(dir))
	}
	log := stepLog(t, env, "1")
	m := jobLine.FindStringSubmatch(log)
	if m == nil {
		t.Fatalf("the step's log is %q", log)
	}
	if !strings.Contains(r.stdout, "main step 0| "+strings.TrimSuffix(log, "\n")) {
		t.Errorf("meridian run didn't show the step's log:\n%s", r.stdout)
	}
	id := m[1]
	if job := slurmtest.Scontrol(t, "--oneliner", "show", "job", id); !strings.Contains(job, "JobName=meridian-") || !strings.Contains(job, "Partition=debug") {
		t.Errorf("the cluster's job is %s", job)
	}
	slurmtest.WaitState(t, id, time.Minute, "COMPLETED")
	waitUntil(t, "the attempt's submissions to be forgotten", func() bool {
		subs, _ := filepath.Glob(filepath.Join(dir, "*", "1"))
		return len(subs) == 0
	})
}

// TestSlurmLiveCancel checks that meridian cancel of a run whose job runs
// on the cluster cancels it: the run ends cancelled, and the cluster's
// job ends, as its worker stops, or as the driver withdraws it, whichever
// comes first.
func TestSlurmLiveCancel(t *testing.T) {
	env, dir := slurmLive(t)
	workflow := writeFile(t, "w.yaml", "jobs:\n  main:\n    runs-on: {execution-group: hpc}\n    steps:\n      - run: sleep 300\n")
	cmd := startCommand(t, env, nil, "run", "--format", "json", workflow)
	id := liveStarted(t, cmd, dir, 1)
	if r := commandTest(t, env, "cancel", "1"); r.code != exitOK {
		t.Fatalf("meridian cancel: %+v", r)
	}
	r := endedIn(t, cmd, 2*time.Minute, dir)
	if _, job := liveEnded(t, r.stdout); r.code != exitInvalid || job != "cancelled/cancelled" {
		t.Errorf("meridian run exited %d, its job %s:\n%s", r.code, job, r.stdout)
	}
	slurmtest.WaitState(t, id, time.Minute, "CANCELLED", "COMPLETED")
}

// TestSlurmLiveTimeout checks a step that outlives its job's timeout:
// the worker stops it there, long before the walltime asked for, which
// is the timeout and the margin, and the job ends timed out, its attempt
// completed, by the worker's report, while the cluster's job completes,
// not timed out.
func TestSlurmLiveTimeout(t *testing.T) {
	env, dir := slurmLive(t)
	workflow := writeFile(t, "w.yaml", "jobs:\n  main:\n    runs-on: {execution-group: hpc}\n    timeout: 20s\n    steps:\n      - run: sleep 300\n")
	start := time.Now()
	cmd := startCommand(t, env, nil, "run", "--format", "json", workflow)
	id := liveStarted(t, cmd, dir, 1)
	if job := slurmtest.Scontrol(t, "--oneliner", "show", "job", id); !strings.Contains(job, "TimeLimit=00:06:00") {
		t.Errorf("the cluster's job doesn't ask for the timeout and the margin, 5 minutes and 20 seconds, rounded up: %s", job)
	}
	r := endedIn(t, cmd, 3*time.Minute, dir)
	attempts, job := liveEnded(t, r.stdout)
	if r.code != exitInvalid || job != "failure/timeout" || !slices.Equal(attempts, []string{"completed/timeout"}) {
		t.Errorf("meridian run exited %d, its attempts %v, its job %s:\n%s", r.code, attempts, job, r.stdout)
	}
	if took := time.Since(start); took > 2*time.Minute {
		t.Errorf("the job took %v to time out", took)
	}
	slurmtest.WaitState(t, id, time.Minute, "COMPLETED")
}

// TestSlurmLiveSlurmTimeout checks a job that Slurm ends at its time
// limit first, as one an administrator shortened as it ran: Slurm
// signals it, its worker stops its step and goes, and the attempt, which
// had started a step, ends with the reason timeout, as Slurm's TIMEOUT
// says, not worker-lost, though squeue has forgotten the job by the time
// the coordinator asks (MinJobAge), so that the job isn't run again.
func TestSlurmLiveSlurmTimeout(t *testing.T) {
	env, dir := slurmLive(t)
	workflow := writeFile(t, "w.yaml", "jobs:\n  main:\n    runs-on: {execution-group: hpc}\n    retry: {reasons: [worker-lost], max-retries: 1, interval: 1s}\n    steps:\n      - run: sleep 600\n")
	cmd := startCommand(t, env, nil, "run", "--format", "json", workflow)
	id := liveStarted(t, cmd, dir, 1)
	slurmtest.Scontrol(t, "update", "JobId="+id, "TimeLimit=1")
	slurmtest.WaitState(t, id, 3*time.Minute, "TIMEOUT")
	r := endedIn(t, cmd, 5*time.Minute, dir)
	attempts, job := liveEnded(t, r.stdout)
	if r.code != exitInvalid || job != "failure/timeout" || !slices.Equal(attempts, []string{"lost/timeout"}) {
		t.Errorf("meridian run exited %d, its attempts %v, its job %s:\n%s", r.code, attempts, job, r.stdout)
	}
	if ids := liveJobs(dir); len(ids) > 1 {
		t.Errorf("the job was submitted again: %v", ids)
	}
}

// TestSlurmLiveNodeFailure checks a job whose node fails as its step
// runs, as one taken down does: Slurm ends the job, NODE_FAIL, and the
// attempt is lost, with worker-lost; and the job, whose retry: lists it,
// runs again once the node is back, and succeeds.
func TestSlurmLiveNodeFailure(t *testing.T) {
	env, dir := slurmLive(t)
	workflow := writeFile(t, "w.yaml", `jobs:
  main:
    runs-on: {execution-group: hpc}
    retry: {reasons: [worker-lost], max-retries: 1, interval: 1s}
    steps:
      - run: |
          if [ "$PW_WORKFLOW_JOB_CURRENT_RETRY" = 1 ]; then echo again in $SLURM_JOB_ID; exit 0; fi
          sleep 600
`)
	cmd := startCommand(t, env, nil, "run", "--format", "json", workflow)
	first := liveStarted(t, cmd, dir, 1)
	slurmtest.NodeDown(t)
	slurmtest.WaitState(t, first, 2*time.Minute, "NODE_FAIL")
	waitUntil(t, "the attempt to be lost", func() bool { return strings.Contains(cmd.stdout.String(), `"kind":"attempt.ended"`) },
		func() string { return cmd.stdout.String() + cmd.stderr.String() + jobOutput(dir) })
	slurmtest.Resume(t)
	r := endedIn(t, cmd, 5*time.Minute, dir)
	attempts, job := liveEnded(t, r.stdout)
	if r.code != exitOK || job != "success/" || !slices.Equal(attempts, []string{"lost/worker-lost", "completed/"}) {
		t.Errorf("meridian run exited %d, its attempts %v, its job %s:\n%s", r.code, attempts, job, r.stdout)
	}
	if log := stepLogOf(t, env, "1", 2, 0); !strings.HasPrefix(log, "again in ") || strings.Contains(log, " "+first+"\n") {
		t.Errorf("the second attempt's log is %q, of the first job %s", log, first)
	}
}

// TestSlurmLiveOutOfMemory checks a job that asks for memory, whose step
// allocates past it: the kernel kills the step, in the job's cgroup,
// which Slurm limits to what the job asked for; the worker, which runs in
// it too, survives, and reports the step's failure, so the job fails with
// it, its attempt completed, not lost; and Slurm says the job ran out of
// memory.
func TestSlurmLiveOutOfMemory(t *testing.T) {
	env, dir := slurmLive(t)
	workflow := writeFile(t, "w.yaml", `jobs:
  main:
    runs-on: {execution-group: hpc}
    resources: {memory: 256Mi}
    steps:
      - run: dd if=/dev/zero of=/dev/null bs=600M count=1
      - run: echo not reached
`)
	cmd := startCommand(t, env, nil, "run", "--format", "json", workflow)
	id := liveStarted(t, cmd, dir, 1)
	if job := slurmtest.Scontrol(t, "--oneliner", "show", "job", id); !strings.Contains(job, "MinMemoryNode=256M") {
		t.Errorf("the cluster's job doesn't ask for 256M: %s", job)
	}
	r := endedIn(t, cmd, 3*time.Minute, dir)
	attempts, job := liveEnded(t, r.stdout)
	if r.code != exitInvalid || job != "failure/" || !slices.Equal(attempts, []string{"completed/"}) {
		t.Errorf("meridian run exited %d, its attempts %v, its job %s:\n%s", r.code, attempts, job, r.stdout)
	}
	if !strings.Contains(r.stdout, `"exitCode":137`) || strings.Contains(r.stdout, "not reached") {
		t.Errorf("the step wasn't killed:\n%s", r.stdout)
	}
	slurmtest.WaitState(t, id, time.Minute, "OUT_OF_MEMORY")
}
