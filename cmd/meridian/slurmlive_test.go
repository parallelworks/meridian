//go:build linux || darwin || freebsd

package main

import (
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/parallelworks/meridian/backend/batch"
	backendssh "github.com/parallelworks/meridian/backend/ssh"
	"github.com/parallelworks/meridian/cmd/meridian/internal/local"
	"github.com/parallelworks/meridian/internal/slurmtest"
	"github.com/parallelworks/meridian/internal/sshtest"
	"github.com/parallelworks/meridian/workerapi"
)

// The TestSlurmLive tests run meridian run on a member of the slurm
// backend of make test-slurm's cluster (internal/slurmtest), with its
// driver as meridian run registers it for a user, and Slurm's own
// commands, on the PATH: each job's script runs the copy of the test
// binary that the driver makes in the cache in the home, as meridian
// batch, which starts it as meridian worker, which reaches the
// coordinator at the container's private address, or, for a member whose
// login node is reached over SSH, the container's sshd, through a relay
// there. They run one at a time: they share the cluster's one node, and
// some take it down.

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

// liveLogin sets meridian run up to reach the cluster's login node over
// SSH, as login: the container's sshd, at port 2222 of the loopback
// interface, as the user alice, with a key the test makes and authorizes,
// whose host key is pinned in a known_hosts of the test's, read from the
// container's own; and has its group hpc's member, cluster, name that
// login node (host). It returns what sets meridian run up, and the home
// of the user on the login node, the container's alice, where meridian
// host keeps what the cluster's nodes read.
func liveLogin(t *testing.T, env map[string]string) (func(*cli), string) {
	t.Helper()
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	client := t.TempDir()
	key, signer := sshtest.NewKeyFile(t)
	keyFile := filepath.Join(client, "id_ecdsa")
	if err := os.WriteFile(keyFile, key, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(home, ".ssh"), 0o700); err != nil {
		t.Fatal(err)
	}
	authorized, err := os.OpenFile(filepath.Join(home, ".ssh", "authorized_keys"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = authorized.Write(ssh.MarshalAuthorizedKey(signer.PublicKey()))
	if cerr := authorized.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	pub, err := os.ReadFile("/etc/ssh/ssh_host_ecdsa_key.pub")
	if err != nil {
		t.Fatal(err)
	}
	hostKey, _, _, _, err := ssh.ParseAuthorizedKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	known := filepath.Join(client, "known_hosts")
	if err := os.WriteFile(known, []byte(sshtest.KnownHostsLine("127.0.0.1:2222", hostKey)), 0o600); err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(client, "config")
	if err := os.WriteFile(config, fmt.Appendf(nil, `Host login
  HostName 127.0.0.1
  Port 2222
  IdentityFile %s
  IdentitiesOnly yes
  IdentityAgent none
  UserKnownHostsFile %s
  GlobalKnownHostsFile /dev/null
`, keyFile, known), 0o600); err != nil {
		t.Fatal(err)
	}
	groups := "hpc:\n  members:\n    - {name: cluster, backend: slurm, settings: {host: login, partition: debug}}\n"
	if err := os.WriteFile(filepath.Join(env[local.EnvConfigDir], local.GroupsFile), []byte(groups), 0o600); err != nil {
		t.Fatal(err)
	}
	return func(c *cli) { c.ssh = func(o *backendssh.Options) { o.ConfigFile = config } }, home
}

// liveRelayFile returns the address file of the relay in the home home,
// and what it says, or "" and nil while there is none.
func liveRelayFile(home string) (string, *workerapi.AddressFile) {
	files, _ := filepath.Glob(filepath.Join(home, ".local", "state", "meridian", "batch", batch.RelaysDir, "batch-*.json"))
	if len(files) == 0 {
		return "", nil
	}
	f, err := workerapi.ReadAddressFile(files[0])
	if err != nil {
		return "", nil
	}
	return files[0], f
}

// TestSlurmLiveRelay checks that meridian run runs a job on the cluster
// through its login node, reached over SSH by a real sshd: it forwards a
// socket there, and starts meridian host relay in a session of the same
// connection, which listens at the container's private address, and
// writes it to the member's address file in the login node's home; the
// job's worker, on the cluster's node, reaches the coordinator through
// the relay, runs its step there, and the run ends in success, its log
// whole. The relay ends with meridian run, and removes its file.
func TestSlurmLiveRelay(t *testing.T) {
	env, _ := slurmLive(t)
	setUp, home := liveLogin(t, env)
	dir := filepath.Join(home, ".local", "state", "meridian", "batch")
	workflow := writeFile(t, "w.yaml", "jobs:\n  main:\n    runs-on: {execution-group: hpc}\n    steps:\n      - run: echo job $SLURM_JOB_ID on $(hostname)\n")
	r := endedIn(t, startCommand(t, env, setUp, "run", workflow), 3*time.Minute, dir)
	if r.code != exitOK || !strings.HasSuffix(r.stdout, "run 1 finished: success\n") {
		t.Fatalf("meridian run: %+v\nthe job's output:\n%s", r, jobOutput(dir))
	}
	log := stepLog(t, env, "1")
	m := jobLine.FindStringSubmatch(log)
	if m == nil {
		t.Fatalf("the step's log is %q", log)
	}
	if job := slurmtest.Scontrol(t, "--oneliner", "show", "job", m[1]); !strings.Contains(job, "JobName=meridian-") || !strings.Contains(job, "WorkDir="+dir+"/") {
		t.Errorf("the cluster's job is %s", job)
	}
	waitUntil(t, "the relay to end, and its address file to go", func() bool {
		file, _ := liveRelayFile(home)
		return file == "" && len(relaysIn(t, home)) == 0
	})
}

// TestSlurmLiveRelayKilled checks a job whose relay is killed as its step
// runs: meridian forwards the socket again, and starts another relay,
// which writes its address file again; the job's worker, which went on,
// reaches the coordinator there, and the run ends in success, the job run
// once.
func TestSlurmLiveRelayKilled(t *testing.T) {
	env, _ := slurmLive(t)
	setUp, home := liveLogin(t, env)
	dir := filepath.Join(home, ".local", "state", "meridian", "batch")
	release := filepath.Join(t.TempDir(), "release")
	workflow := writeFile(t, "w.yaml", fmt.Sprintf(`jobs:
  main:
    runs-on: {execution-group: hpc}
    steps:
      - run: |
          echo job $SLURM_JOB_ID on $(hostname)
          while [ ! -e %s ]; do sleep 0.1; done
          echo done
`, quoted(t, release)))
	cmd := startCommand(t, env, setUp, "run", "--format", "json", workflow)
	liveStarted(t, cmd, dir, 1)
	file, before := liveRelayFile(home)
	if before == nil {
		t.Fatal("no relay's address file as the step runs")
	}
	for _, a := range before.Addresses {
		if ap, err := netip.ParseAddrPort(a); err != nil || !batch.IsPrivate(ap.Addr()) {
			t.Errorf("the relay listens at %s", a)
		}
	}
	if info, err := os.Lstat(file); err != nil || info.Mode() != 0o600 {
		t.Errorf("the address file is %v, %v", info.Mode(), err)
	}
	pids := relaysIn(t, home)
	if len(pids) != 1 {
		t.Fatalf("the relays are %v", pids)
	}
	if err := syscall.Kill(pids[0], syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "another relay to write its address file", func() bool {
		_, f := liveRelayFile(home)
		return f != nil && f.Nonce != before.Nonce
	}, func() string { return cmd.stdout.String() + cmd.stderr.String() })
	if err := os.WriteFile(release, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	r := endedIn(t, cmd, 3*time.Minute, dir)
	attempts, job := liveEnded(t, r.stdout)
	if r.code != exitOK || job != "success/" || !slices.Equal(attempts, []string{"completed/"}) {
		t.Errorf("meridian run exited %d, its attempts %v, its job %s:\n%s", r.code, attempts, job, r.stdout)
	}
	if log := stepLog(t, env, "1"); strings.Count(log, "done\n") != 1 || strings.Count(log, "job ") != 1 {
		t.Errorf("the step's log is\n%s", log)
	}
}
