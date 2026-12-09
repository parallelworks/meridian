// Package slurmtest is for the tests that check Meridian against a real
// Slurm cluster: the one-node cluster, of the node n1, that make
// test-slurm starts in a container (testdata/), and runs those tests in,
// as its user alice, with Slurm's commands on the PATH.
//
// A test that needs the cluster calls Required, which skips it unless
// EnvSlurm is set, as make test-slurm sets it, and nothing else does: so
// go test ./... skips them, on a laptop and in CI's other jobs alike. CI's
// slurm job runs make test-slurm, which fails, rather than skips, where it
// can't start the cluster.
//
// The tests share the node, and some take it down, so none runs in
// parallel with another.
package slurmtest

import (
	"context"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// EnvSlurm says the test runs in make test-slurm's cluster, and
// EnvAccounting, as 1, that the cluster keeps accounting.
const (
	EnvSlurm      = "MERIDIAN_TEST_SLURM"
	EnvAccounting = "MERIDIAN_TEST_SLURM_ACCOUNTING"
)

// Node is the cluster's one node, and Cluster its name. Where it keeps
// accounting, the test's user may use the account Account, and not
// OtherAccount, which it has no association with.
const (
	Node         = "n1"
	Cluster      = "meridian"
	Account      = "tests"
	OtherAccount = "other"
)

// Required skips the test unless it runs in make test-slurm's cluster.
func Required(t testing.TB) {
	t.Helper()
	if os.Getenv(EnvSlurm) == "" {
		t.Skipf("%s isn't set: make test-slurm runs this test in a Slurm cluster", EnvSlurm)
	}
}

// Accounting reports whether the cluster keeps accounting, with
// slurmdbd: make test-slurm SLURM_ACCOUNTING=1 starts one that does.
func Accounting() bool { return os.Getenv(EnvAccounting) == "1" }

// commandContext bounds a command: a minute, from the test's context, but
// not ended with it, since the test's cleanups, which run after it ends,
// run commands too.
func commandContext(t testing.TB) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(t.Context()), time.Minute)
}

// command runs name with args, and fails the test if it fails, with what
// it said.
func command(t testing.TB, name string, args ...string) string {
	t.Helper()
	ctx, cancel := commandContext(t)
	defer cancel()
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput() //nolint:gosec // the test's own command
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
	}
	return string(out)
}

// Scontrol runs scontrol with args as root, through sudo, which lets the
// test's user run scontrol and nothing else, as a test does to take the
// node down or change a job's time limit; and returns what it printed.
func Scontrol(t testing.TB, args ...string) string {
	t.Helper()
	return command(t, "sudo", append([]string{"-n", "/usr/bin/scontrol"}, args...)...)
}

// State returns the job id's state and the reason it pends for, as squeue
// says them, or "" while squeue doesn't list it.
func State(t testing.TB, id string) (state, reason string) {
	t.Helper()
	ctx, cancel := commandContext(t)
	defer cancel()
	// squeue fails for a job it doesn't list, when it is the only one.
	out, _ := exec.CommandContext(ctx, "squeue", "--noheader", "--states=all", "--jobs="+id, "--format=%T|%r").Output() //nolint:gosec // a job's ID, an argument of its own, never through a shell
	state, reason, _ = strings.Cut(strings.TrimSpace(string(out)), "|")
	return state, reason
}

// WaitState waits for as long as limit for the job id to be in one of
// states, as squeue says, and fails the test if it isn't by then.
func WaitState(t testing.TB, id string, limit time.Duration, states ...string) string {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		state, reason := State(t, id)
		if slices.Contains(states, state) {
			return state
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %s is %s (%s) after %v, not %v", id, state, reason, limit, states)
		}
		time.Sleep(time.Second) //nolint:forbidigo // Slurm's state, which nothing signals
	}
}

// NodeState returns the node's state, as sinfo says it, as idle or down*.
func NodeState(t testing.TB) string {
	t.Helper()
	return strings.TrimSpace(command(t, "sinfo", "--noheader", "--nodes="+Node, "--format=%t", "--partition=debug"))
}

// NodeDown takes the node down, as a node that fails is, which ends the
// jobs that run on it, and has it resumed as the test ends, if the test
// hasn't, and waits until it takes jobs again, for the tests after.
func NodeDown(t testing.TB) {
	t.Helper()
	t.Cleanup(func() { Resume(t) })
	Scontrol(t, "update", "NodeName="+Node, "State=DOWN", "Reason=test")
}

// Resume resumes the node, if it is down or drained, and waits until it
// takes jobs again.
func Resume(t testing.TB) {
	t.Helper()
	if s := NodeState(t); strings.HasPrefix(s, "down") || strings.HasPrefix(s, "drain") {
		Scontrol(t, "update", "NodeName="+Node, "State=RESUME")
	}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		s := NodeState(t)
		if strings.HasPrefix(s, "idle") || strings.HasPrefix(s, "mix") || strings.HasPrefix(s, "alloc") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the node is %s two minutes after it was resumed", s)
		}
		time.Sleep(time.Second) //nolint:forbidigo // Slurm's state, which nothing signals
	}
}

// Jobs returns the IDs of the user's jobs that are pending, running or
// completing, as squeue lists them, a line each, or "" for none.
func Jobs(t testing.TB) string {
	t.Helper()
	return strings.TrimSpace(command(t, "squeue", "--noheader", "--user="+strconv.Itoa(os.Getuid()), "--states=PENDING,RUNNING,COMPLETING", "--format=%i"))
}

// CancelJobs has every job of the user's cancelled as the test ends, and
// waits until none is left that holds the node.
func CancelJobs(t testing.TB) {
	t.Helper()
	uid := strconv.Itoa(os.Getuid())
	t.Cleanup(func() {
		command(t, "scancel", "--user="+uid)
		deadline := time.Now().Add(time.Minute)
		for {
			left := strings.TrimSpace(command(t, "squeue", "--noheader", "--user="+uid, "--states=PENDING,RUNNING,COMPLETING", "--format=%i"))
			if left == "" {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("the jobs %s are still there a minute after they were cancelled", strings.Fields(left))
			}
			time.Sleep(time.Second) //nolint:forbidigo // Slurm's state, which nothing signals
		}
	})
}
