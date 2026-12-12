//go:build linux || darwin || freebsd

package main

import (
	"bytes"
	"errors"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/cmd/meridian/internal/local"
	"github.com/parallelworks/meridian/internal/schedtest"
	"github.com/parallelworks/meridian/internal/sshtest"
	"github.com/parallelworks/meridian/workerapi"
)

// relayWorkflow is a workflow of one job, main, on the group hpc, whose
// step says which job of the cluster's it runs in, then waits until a file
// in the login node's home, released, is there, then says it is done.
const relayWorkflow = `jobs:
  main:
    runs-on: {execution-group: hpc}
    steps:
      - run: |
          echo "job $SLURM_JOB_ID"
          while [ ! -e "$HOME/released" ]; do sleep 0.05; done
          echo done
`

// relayRun sets up meridian run with a group, hpc, of one member of the
// slurm backend, cluster, whose login node, login, is another host: this
// machine, through a test SSH server, whose PATH finds the commands of a
// fake Slurm cluster, which runs each job on this machine too, as its
// compute node. It returns meridian run's environment, the login node, and
// the cluster.
func relayRun(t *testing.T) (map[string]string, *sshHost, *schedtest.Cluster) {
	t.Helper()
	needPrivateAddress(t)
	env := runEnv(t)
	c := schedtest.New(t)
	h := newSSHHosts(t, env, hostSpec{alias: "login", with: []func(*sshtest.Options){func(o *sshtest.Options) {
		for _, kv := range c.Env(nil) {
			if strings.HasPrefix(kv, "PATH=") || strings.HasPrefix(kv, schedtest.EnvState+"=") {
				o.Env = append(o.Env, kv)
			}
		}
	}}})["login"]
	groups := "hpc:\n  members:\n    - {name: cluster, backend: slurm, isolation: host, settings: {host: login, partition: debug}}\n"
	if err := os.WriteFile(filepath.Join(env[local.EnvConfigDir], local.GroupsFile), []byte(groups), 0o600); err != nil {
		t.Fatal(err)
	}
	return env, h, c
}

// relaysDir is the directory of the relays' address files on the login
// node h.
func relaysDir(h *sshHost) string {
	return filepath.Join(h.home, ".local", "state", "meridian", "batch", batch.RelaysDir)
}

// relayFile returns the relay's address file on the login node h, and
// what it says, or "" and nil while there is none.
func relayFile(t *testing.T, h *sshHost) (string, *workerapi.AddressFile) {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(relaysDir(h), "batch-*.json"))
	if len(files) == 0 {
		return "", nil
	}
	f, err := workerapi.ReadAddressFile(files[0])
	if err != nil {
		return "", nil
	}
	return files[0], f
}

// relays returns the IDs of the processes of meridian host relay that run
// the binary meridian put in the login node h's cache.
func relays(t *testing.T, h *sshHost) []int {
	t.Helper()
	return relaysIn(t, h.home)
}

// relaysIn returns the IDs of the processes of meridian host relay that
// run a binary in the home home, as meridian puts it in the cache there.
func relaysIn(t *testing.T, home string) []int {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("the relay's process is found in /proc")
	}
	procs, _ := filepath.Glob("/proc/[0-9]*/cmdline")
	var out []int
	for _, p := range procs {
		data, err := os.ReadFile(p) //nolint:gosec // a process's command line
		if err != nil {
			continue
		}
		args := bytes.Split(bytes.TrimSuffix(data, []byte{0}), []byte{0})
		if len(args) == 3 && strings.HasPrefix(string(args[0]), home+"/") && string(args[1]) == "host" && string(args[2]) == "relay" {
			pid, _ := strconv.Atoi(filepath.Base(filepath.Dir(p)))
			out = append(out, pid)
		}
	}
	return out
}

// TestSlurmRelayRun checks that meridian run runs a job on a member of the
// slurm backend whose login node is another host, reached over SSH: it
// forwards a socket there, and runs meridian host relay in a session of
// the same connection, which listens on the login node's private
// addresses, and writes them to the member's address file, readable by
// the user alone, in a directory only they can open, in the home the
// cluster's nodes share; it submits the job through meridian host, whose
// spec names the file; the job, on a compute node, reads the file, and its
// worker reaches the coordinator through the relay and the socket, over
// TLS pinned to the coordinator's key, runs its step, and completes. The
// relay ends with meridian run, removing the file.
func TestSlurmRelayRun(t *testing.T) {
	parallel(t)
	env, h, cluster := relayRun(t)
	cmd := startCommand(t, env, h.setUp, "run", writeFile(t, "w.yaml", relayWorkflow))
	dir := filepath.Join(h.home, ".local", "state", "meridian", "batch")
	detail := func() string { return cmd.stdout.String() + cmd.stderr.String() + jobOutput(dir) }
	waitUntil(t, "the step to start", func() bool {
		j := submitted(t, cluster)
		return j != nil && strings.Contains(cmd.stdout.String(), "main step 0| job "+strconv.Itoa(j.ID))
	}, detail)
	specs, _ := filepath.Glob(filepath.Join(dir, "*", "1", batch.SpecFile))
	if len(specs) != 1 {
		t.Fatalf("the submissions' specs are %v", specs)
	}
	spec, err := batch.ReadSpec(filepath.Dir(specs[0]))
	if err != nil {
		t.Fatal(err)
	}
	file, f := relayFile(t, h)
	if co := spec.Coordinator; co.Address != "" || co.AddressFile != file || file == "" || !strings.HasPrefix(co.KeyHash, "sha256:") {
		t.Errorf("the job reaches the coordinator at %+v, the relay's file is %s", co, file)
	}
	for _, a := range f.Addresses {
		if ap, err := netip.ParseAddrPort(a); err != nil || !batch.IsPrivate(ap.Addr()) || ap.Addr().IsLoopback() {
			t.Errorf("the relay listens at %s", a)
		}
	}
	for path, mode := range map[string]fs.FileMode{file: 0o600, filepath.Dir(file): fs.ModeDir | 0o700} {
		if info, err := os.Lstat(path); err != nil || info.Mode() != mode {
			t.Errorf("%s: %v, %v, want %v", path, info.Mode(), err, mode)
		}
	}
	if n := len(relays(t, h)); n != 1 {
		t.Errorf("%d relays run", n)
	}
	h.release(t)
	r := endedWithin(t, cmd)
	if r.code != exitOK || !strings.HasSuffix(r.stdout, "run 1 finished: success\n") {
		t.Fatalf("meridian run: %+v\nthe job's output:\n%s", r, jobOutput(dir))
	}
	if log := stepLog(t, env, "1"); !strings.Contains(log, "done\n") {
		t.Errorf("the step's log is\n%s", log)
	}
	waitUntil(t, "the relay to end, and its address file to go", func() bool {
		_, err := os.Lstat(file)
		return errors.Is(err, fs.ErrNotExist) && len(relays(t, h)) == 0
	})
}

// TestSlurmRelayKilled checks a job whose relay is killed as its step
// runs: meridian forwards the socket again, and starts another relay,
// which writes its own address file, at which the worker, which went on,
// reconnects, and sends what it held; and the run ends with its step's
// log whole.
func TestSlurmRelayKilled(t *testing.T) {
	parallel(t)
	env, h, _ := relayRun(t)
	cmd := startCommand(t, env, h.setUp, "run", writeFile(t, "w.yaml", relayWorkflow))
	untilSaid(t, cmd, "main step 0| job ")
	_, before := relayFile(t, h)
	pids := relays(t, h)
	if len(pids) != 1 || before == nil {
		t.Fatalf("relays %v, of the address file %+v", pids, before)
	}
	if err := syscall.Kill(pids[0], syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "another relay to write its address file", func() bool {
		_, f := relayFile(t, h)
		return f != nil && f.Nonce != before.Nonce
	}, func() string { return cmd.stdout.String() + cmd.stderr.String() })
	h.release(t)
	if r := endedWithin(t, cmd); r.code != exitOK || !strings.HasSuffix(r.stdout, "run 1 finished: success\n") {
		t.Fatalf("meridian run of a job whose relay was killed = %+v", r)
	}
	if log := stepLog(t, env, "1"); strings.Count(log, "done\n") != 1 || strings.Count(log, "job ") != 1 {
		t.Errorf("the step's log is\n%s", log)
	}
}

// TestSlurmRelayOutage checks a job on a login node whose connection
// drops as its step runs: the relay ends with its session, as its input
// does, and meridian connects again, forwards the socket again, and
// starts another relay,
// through which the worker, which went on, sends what it held; and the
// run ends with its step's log whole.
func TestSlurmRelayOutage(t *testing.T) {
	parallel(t)
	env, h, _ := relayRun(t)
	cmd := startCommand(t, env, h.setUp, "run", writeFile(t, "w.yaml", relayWorkflow))
	untilSaid(t, cmd, "main step 0| job ")
	_, before := relayFile(t, h)
	if before == nil {
		t.Fatal("no address file")
	}
	h.server.Drop()
	waitUntil(t, "another relay to write its address file", func() bool {
		_, f := relayFile(t, h)
		return f != nil && f.Nonce != before.Nonce
	}, func() string { return cmd.stdout.String() + cmd.stderr.String() })
	waitUntil(t, "the first relay to end with its session", func() bool { return len(relays(t, h)) == 1 })
	h.release(t)
	if r := endedWithin(t, cmd); r.code != exitOK || !strings.HasSuffix(r.stdout, "run 1 finished: success\n") {
		t.Fatalf("meridian run of a job whose login node's connection dropped = %+v", r)
	}
	if log := stepLog(t, env, "1"); strings.Count(log, "done\n") != 1 || strings.Count(log, "job ") != 1 {
		t.Errorf("the step's log is\n%s", log)
	}
}
