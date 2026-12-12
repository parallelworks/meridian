package ssh

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/backend/hostproto"
	"github.com/parallelworks/meridian/backend/slurm"
	"github.com/parallelworks/meridian/backend/ssh/internal/sshconn"
	"github.com/parallelworks/meridian/internal/kindtest"
	"github.com/parallelworks/meridian/internal/schedtest"
	"github.com/parallelworks/meridian/internal/sshtest"
	"github.com/parallelworks/meridian/problems"
)

// loggedSh runs sh as the test's server runs it, /bin/sh -s, with the
// script it reads first; and for meridian host, adds each line it reads
// next, its request, to $REQUEST_LOG, as it passes it on.
const loggedSh = `#!/bin/sh
IFS= read -r script
case $script in
*" host "*)
	{
		printf '%s\n' "$script"
		while IFS= read -r line; do
			printf '%s\n' "$line" >>"$REQUEST_LOG"
			printf '%s\n' "$line"
		done
	} | /bin/sh "$@"
	;;
*)
	{
		printf '%s\n' "$script"
		cat
	} | /bin/sh "$@"
	;;
esac
`

// A batchRig is a login node, the test's own machine through a test SSH
// server, whose PATH finds a fake Slurm cluster's commands, at the alias
// login of an SSH config, which the rig's Driver reads with ssh -G; and a
// Batch that reaches it through that Driver, with the member m. requests
// holds every request meridian host read there.
type batchRig struct {
	*rig
	cluster  *schedtest.Cluster
	b        *Batch
	key      []byte
	m        *backend.Member
	requests string
	// secrets are more that meridian host must never read, besides those
	// keyUnseen always looks for.
	secrets []string
}

// newBatchRig starts a login node of a cluster that holds every job, as
// opts set it up, and a Batch that reaches it.
func newBatchRig(t *testing.T, opts ...func(*schedtest.State)) *batchRig {
	t.Helper()
	needPrivateAddress(t)
	ssh, err := exec.LookPath("ssh")
	if err != nil {
		t.Skip("no ssh client to read the SSH config with")
	}
	c := schedtest.New(t, append([]func(*schedtest.State){func(s *schedtest.State) { s.Hold = true }}, opts...)...)
	dir := t.TempDir()
	sh, requests := filepath.Join(dir, "sh"), filepath.Join(dir, "requests")
	if err := os.WriteFile(sh, []byte(loggedSh), 0o700); err != nil { //nolint:gosec // a shell, which runs
		t.Fatal(err)
	}
	r := newRig(t, func(o *sshtest.Options) {
		o.Sh = sh
		o.Env = append(o.Env, "REQUEST_LOG="+requests)
		// The cluster's commands, first on the login node's PATH.
		for _, kv := range c.Env(nil) {
			if strings.HasPrefix(kv, "PATH=") || strings.HasPrefix(kv, schedtest.EnvState+"=") {
				o.Env = append(o.Env, kv)
			}
		}
	})
	config := filepath.Join(r.client, ".ssh", "config")
	write(t, config, fmt.Appendf(nil, `Host login
  HostName %s
  Port %s
Host *
  IdentityFile %s
  IdentitiesOnly yes
  IdentityAgent none
  UserKnownHostsFile %s
  GlobalKnownHostsFile /dev/null
`, r.server.Host(), r.server.Port(), filepath.Join(r.client, ".ssh", "id_ecdsa"), filepath.Join(r.client, ".ssh", "known_hosts")))
	r.d.Pool.Dialer.SSH, r.d.Pool.Dialer.ConfigFile = ssh, config
	key := make([]byte, batch.MinKeyLen)
	_, _ = rand.Read(key)
	br := &batchRig{rig: r, cluster: c, key: key, requests: requests}
	br.b = br.batch()
	br.m = &backend.Member{Name: "cluster", Backend: "slurm", Isolation: "host", Settings: jsontext.Value(`{"host":"login","partition":"debug"}`)}
	t.Cleanup(br.keyUnseen)
	return br
}

// batch returns a new Batch of the rig's Driver, and its key, as a
// coordinator that started again, with no snapshot of the login node's
// jobs yet, makes.
func (br *batchRig) batch() *Batch {
	return NewBatch(br.d, "slurm", br.key, (&slurm.Scheduler{}).Settings)
}

// keyUnseen fails the test where a request meridian host read held what
// the coordinator alone knows: the Batch's key, or the Driver's, as hex
// or base64; a tag the Batch's key makes of the cluster; the member's key,
// or its hash, but in a relay's request, which names the members' address
// file and socket by it, as the login node sees them anyway; or the
// member's host, as a setting or as its value; or any of the rig's
// secrets.
func (br *batchRig) keyUnseen() {
	data, _ := os.ReadFile(br.requests)
	tag, err := (&batch.IDs{Scheduler: "slurm", Key: br.key}).Tag("fixture")
	if err != nil {
		br.t.Fatal(err)
	}
	memberKey, err := br.b.MemberKey(br.m)
	if err != nil {
		br.t.Fatal(err)
	}
	secrets := []string{tag, memberKey, strings.TrimPrefix(memberKey, "batch-"), `"host":`, `"login"`}
	for _, key := range [][]byte{br.key, br.d.Key} {
		secrets = append(secrets, hex.EncodeToString(key), base64.StdEncoding.EncodeToString(key), base64.RawURLEncoding.EncodeToString(key))
	}
	if len(data) == 0 {
		br.t.Error("meridian host read no request: the test's shell logged none")
	}
	for line := range strings.Lines(string(data)) {
		relay := strings.Contains(line, `"relay":{`)
		for _, secret := range append(secrets, br.secrets...) {
			if relay && strings.Contains(memberKey, secret) {
				continue
			}
			if strings.Contains(line, secret) {
				br.t.Errorf("meridian host read %q, which holds %q", line, secret)
			}
		}
	}
}

// helpers counts the sessions of meridian host op the server ran.
func (br *batchRig) helpers(op string) int { return br.count(" host " + op) }

// placeJob places the attempt through the rig's Batch.
func (br *batchRig) placeJob(attempt string) backend.Placement {
	br.t.Helper()
	var p backend.Placement
	err := askAgain(br.t, func() (err error) {
		p, err = br.b.Place(ctx(br.t, time.Minute), br.m, backend.PlaceRequest{
			Attempt: attempt, Run: "run1", Name: "meridian-run1-job",
			Coordinator:    backend.Endpoint{Address: filepath.Join(br.home, "coordinator.sock")},
			BootstrapToken: "token-" + attempt, TimeoutSeconds: 600,
		})
		return err
	})
	if err != nil {
		br.t.Fatalf("Place(%s): %v", attempt, err)
	}
	return p
}

// checkJob checks p through b, and fails the test unless it is in the
// state want.
func (br *batchRig) checkJob(b *Batch, p backend.Placement, want backend.State) backend.Status {
	br.t.Helper()
	var st backend.Status
	err := askAgain(br.t, func() (err error) {
		st, err = b.Check(ctx(br.t, time.Minute), br.m, p)
		return err
	})
	if err != nil || st.State != want {
		br.t.Fatalf("Check gives %+v, %v, want state %d", st, err, want)
	}
	return st
}

// jobOf returns the scheduler's ID of a placement's job.
func jobOf(t *testing.T, p backend.Placement) int {
	t.Helper()
	_, id, _ := strings.Cut(p.ID, "/")
	n, err := strconv.Atoi(id)
	if err != nil {
		t.Fatalf("the placement %+v holds no job's ID", p)
	}
	return n
}

// needPrivateAddress skips a test whose login node must have a private
// address for its workers, as a scheduler's Probe asks, where it has none,
// but in CI, which must run it.
func needPrivateAddress(t *testing.T) {
	t.Helper()
	addrs, err := batch.InterfaceAddresses()
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(addrs, func(p netip.Prefix) bool { return p.Addr().IsPrivate() }) {
		return
	}
	if os.Getenv("CI") != "" {
		t.Fatal("this machine has no private address for a scheduler's workers to reach the coordinator at")
	}
	t.Skip("this machine has no private address for a scheduler's workers to reach the coordinator at")
}

// TestBatch checks a slurm member whose login node is another host, from
// start to end, through meridian host there: Probe says it can start a job
// now, and a second Probe, as the coordinator's as it places the job, asks
// the login node nothing; Place submits the job, in the home the cluster's
// nodes share, without the bootstrap token in any command, and gives a
// placement whose ID tags the cluster by the coordinator's key; Find finds
// it; Check says it is queued, then running; Cancel withdraws it, which
// Check then says; and Forget removes its submission. meridian host reads
// neither the key, nor the member's host.
func TestBatch(t *testing.T) {
	br := newBatchRig(t)
	var fit backend.Fit
	err := askAgain(t, func() (err error) {
		fit, err = br.b.Probe(ctx(t, time.Minute), br.m, backend.Demand{TimeoutSeconds: 600})
		return err
	})
	if err != nil || fit.Problem != nil || fit.Availability != backend.StartsNow || !fit.Batch {
		t.Fatalf("the fit is %+v, %v", fit, err)
	}
	probes, estimates := br.helpers(hostproto.OpProbe), len(br.cluster.Calls(t, "sbatch"))
	if again, err := br.b.Probe(ctx(t, time.Minute), br.m, backend.Demand{TimeoutSeconds: 600, Parked: []string{"a0"}}); err != nil || again != fit {
		t.Errorf("a second probe gives %+v, %v", again, err)
	}
	if br.helpers(hostproto.OpProbe) != probes || len(br.cluster.Calls(t, "sbatch")) != estimates {
		t.Error("a second probe of the same within its while asked the login node again")
	}
	if _, err := br.b.Probe(ctx(t, time.Minute), br.m, backend.Demand{TimeoutSeconds: 1200}); err != nil || br.helpers(hostproto.OpProbe) != probes+1 {
		t.Errorf("a probe of another demand: %d sessions, %v", br.helpers(hostproto.OpProbe)-probes, err)
	}

	p := br.placeJob("attempt-1")
	tag, err := br.b.IDs.Tag("fixture")
	if err != nil {
		t.Fatal(err)
	}
	runs := filepath.Join(br.home, ".local", "state", "meridian", "runs")
	if !strings.HasPrefix(p.ID, "job:"+tag+"/") || p.WorkerDigest != built.digest || filepath.Dir(p.RunDir) != runs {
		t.Errorf("the placement is %+v", p)
	}
	for _, c := range slices.Concat(br.server.Commands(), br.server.Scripts()) {
		if strings.Contains(c, "token-attempt-1") {
			t.Errorf("a command or its script holds the bootstrap token: %q", c)
		}
	}
	sub := filepath.Join(br.home, ".local", "state", "meridian", "batch", "attempt-1", "1")
	if _, err := os.Stat(filepath.Join(sub, batch.TokenFile)); err != nil {
		t.Errorf("the job's token: %v", err)
	}
	found, ok, err := br.b.Find(ctx(t, time.Minute), br.m, "attempt-1")
	if err != nil || !ok || found != p {
		t.Errorf("Find gives %+v, %v, %v, want %+v", found, ok, err, p)
	}
	if _, ok, err := br.b.Find(ctx(t, time.Minute), br.m, "attempt-2"); ok || err != nil {
		t.Errorf("Find of an attempt never placed gives %v, %v", ok, err)
	}
	br.checkJob(br.b, p, backend.Queued)
	// Running, as a process of its own, which a cancel signals.
	job := exec.Command("sleep", "60") //nolint:noctx // killed as the test ends
	if err := job.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = job.Process.Kill(); _ = job.Wait() })
	br.cluster.SetJob(t, jobOf(t, p), func(j *schedtest.Job) {
		j.State, j.Reason, j.Start, j.PID = "RUNNING", "None", time.Now(), job.Process.Pid
	})
	br.checkJob(br.batch(), p, backend.Running)
	if err := br.b.Forget(ctx(t, time.Minute), br.m, p); err == nil {
		t.Error("Forget forgot a job that runs")
	}
	if err := br.b.Cancel(ctx(t, time.Minute), br.m, p); err != nil {
		t.Fatal(err)
	}
	if st := br.checkJob(br.batch(), p, backend.Dead); st.End != backend.EndWithdrawn {
		t.Errorf("a cancelled job's end is %q", st.End)
	}
	if err := br.b.Forget(ctx(t, time.Minute), br.m, p); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(sub); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the forgotten job's submission: %v", err)
	}
}

// TestBatchRefused checks that what the login node's scheduler refuses is
// the member's problem: a job sbatch won't take, as of an account the
// partition doesn't allow, as it is placed (scheduler_rejected), and a
// directive whose constraint no node has, as it is probed; and a directive
// sbatch would read otherwise, which the coordinator refuses itself,
// without asking the login node.
func TestBatchRefused(t *testing.T) {
	br := newBatchRig(t, func(s *schedtest.State) {
		s.TestOnly = schedtest.TestOnly{Stderr: "sbatch: error: Batch job submission failed: Invalid feature specification\n", Exit: 1}
	})
	br.m.Settings = jsontext.Value(`{"host":"login","partition":"debug","directives":["--constraint=nope"]}`)
	var fit backend.Fit
	err := askAgain(t, func() (err error) {
		fit, err = br.b.Probe(ctx(t, time.Minute), br.m, backend.Demand{TimeoutSeconds: 600})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := kindtest.Want(t, fit.Problem, problems.SchedulerRejected); got.Params["member"] != "cluster" || !strings.Contains(fmt.Sprint(got.Params["reason"]), "Invalid feature") {
		t.Errorf("a refused directive's problem is %v", got.Params)
	}

	br.cluster.Update(t, func(s *schedtest.State) {
		s.Fail = map[string][]schedtest.Failure{"sbatch": {{Stderr: "sbatch: error: Batch job submission failed: Invalid account or account/partition combination specified\n", Exit: 1, Arg: "--parsable"}}}
	})
	_, err = br.b.Place(ctx(t, time.Minute), br.m, backend.PlaceRequest{
		Attempt: "attempt-1", Run: "run1", Coordinator: backend.Endpoint{Address: "/run/c.sock"}, BootstrapToken: "token", TimeoutSeconds: 600,
	})
	kindtest.Want(t, err, problems.SchedulerRejected)
	if _, err := os.Lstat(filepath.Join(br.home, ".local", "state", "meridian", "batch", "attempt-1", "1")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a refused job's submission: %v", err)
	}

	sessions := len(br.server.Commands())
	wrap := *br.m
	wrap.Settings = jsontext.Value(`{"host":"login","directives":["--wrap=true"]}`)
	fit, err = br.b.Probe(ctx(t, time.Minute), &wrap, backend.Demand{})
	if err != nil {
		t.Fatal(err)
	}
	kindtest.Want(t, fit.Problem, problems.SchedulerDirectiveRefused)
	if len(br.server.Commands()) != sessions {
		t.Error("a member whose settings the coordinator refuses was probed on its login node")
	}
}

// TestBatchSessions checks that the checks of many attempts on a login
// node, at once, run one session of meridian host status, which asks the
// queue once about them all; and that checks within 15 seconds of it run
// none.
func TestBatchSessions(t *testing.T) {
	br := newBatchRig(t)
	var ps []backend.Placement
	for i := range 25 {
		ps = append(ps, br.placeJob("attempt-"+strconv.Itoa(i)))
	}
	// The Batch that placed them watches them all: the first check's
	// refresh asks about every one.
	b := br.b
	sessions, queue := br.helpers(hostproto.OpStatus), len(br.cluster.Calls(t, "squeue"))
	var wg sync.WaitGroup
	for _, p := range ps {
		wg.Go(func() {
			if st, err := b.Check(ctx(t, time.Minute), br.m, p); err != nil || st.State != backend.Queued {
				t.Errorf("%s: %+v, %v", p.Attempt, st, err)
			}
		})
	}
	wg.Wait()
	if got := br.helpers(hostproto.OpStatus) - sessions; got != 1 {
		t.Errorf("25 checks at once ran %d sessions of status", got)
	}
	calls := br.cluster.Calls(t, "squeue")
	if got := len(calls) - queue; got != 1 || !slices.ContainsFunc(calls[len(calls)-1], func(a string) bool { return strings.Count(a, ",") == 24 }) {
		t.Errorf("25 checks at once ran squeue %d times, last %q", got, calls[len(calls)-1])
	}
	for _, p := range ps[:5] {
		if _, err := b.Check(ctx(t, time.Minute), br.m, p); err != nil {
			t.Fatal(err)
		}
	}
	if got := br.helpers(hostproto.OpStatus) - sessions; got != 1 {
		t.Errorf("checks within 15 seconds ran %d sessions of status in all", got)
	}

	// More than a status takes are asked about in as many sessions as it
	// takes, each answer in its place.
	many := make([]batch.Watched, hostproto.MaxPlacements+1)
	for i := range many {
		many[i] = batch.Watched{Attempt: "gone-" + strconv.Itoa(i), Scope: "fixture", ID: strconv.Itoa(100000 + i)}
	}
	many[hostproto.MaxPlacements] = batch.Watched{Attempt: ps[0].Attempt, Scope: "fixture", ID: strconv.Itoa(jobOf(t, ps[0]))}
	sessions = br.helpers(hostproto.OpStatus)
	got, err := (batchLogin{b}).Statuses(ctx(t, time.Minute), br.m, many)
	if err != nil || len(got) != len(many) {
		t.Fatalf("a status of %d jobs gives %d, %v", len(many), len(got), err)
	}
	if n := br.helpers(hostproto.OpStatus) - sessions; n != 2 {
		t.Errorf("a status of %d jobs ran %d sessions", len(many), n)
	}
	if got[0].Err == nil || got[0].Status.State != backend.Unknown || got[0].Ended.IsZero() {
		t.Errorf("a job gone without records: %+v", got[0])
	}
	if last := got[len(got)-1]; last.Err != nil || last.Status.State != backend.Queued {
		t.Errorf("the last job, in a session of its own: %+v", last)
	}
}

// TestBatchAnotherLoginNode checks a connection made again that reaches
// another login node of the same cluster, with the same shared home, as
// a cluster's login nodes behind one name are: job IDs are the cluster's,
// so it checks, cancels and forgets a job placed through the first as the
// first would.
func TestBatchAnotherLoginNode(t *testing.T) {
	br := newBatchRig(t)
	var node sync.Mutex
	machine := "login1"
	br.d.hello = func(h *hostproto.Hello) {
		node.Lock()
		defer node.Unlock()
		h.MachineID += "-" + machine
		h.Host = machine
	}
	p := br.placeJob("attempt-1")
	node.Lock()
	machine = "login2"
	node.Unlock()
	br.server.SetEnv("MERIDIAN_STATE_DIR=" + t.TempDir())
	br.server.Drop()
	br.checkJob(br.batch(), p, backend.Queued)
	if err := br.b.Cancel(ctx(t, time.Minute), br.m, p); err != nil {
		t.Fatalf("Cancel through another login node: %v", err)
	}
	if st := br.checkJob(br.batch(), p, backend.Dead); st.End != backend.EndWithdrawn {
		t.Errorf("a job cancelled through another login node: %+v", st)
	}
	if err := br.b.Forget(ctx(t, time.Minute), br.m, p); err != nil {
		t.Fatalf("Forget through another login node: %v", err)
	}
}

// TestBatchAnotherCluster checks a login node whose name now reaches
// another cluster than a job's: Check gives Unknown, with
// scheduler_placement_elsewhere, of the member's host, and Cancel and
// Forget give it too, and cancel nothing; whether the connection was made
// again, and the cluster learned again, or not, where meridian host finds
// it so. Back on the job's cluster, it checks as before.
func TestBatchAnotherCluster(t *testing.T) {
	br := newBatchRig(t)
	p := br.placeJob("attempt-1")
	br.checkJob(br.batch(), p, backend.Queued)
	other := func(name string) {
		br.cluster.Update(t, func(s *schedtest.State) { s.Cluster = name })
	}
	otherTag, err := br.b.IDs.Tag("other")
	if err != nil {
		t.Fatal(err)
	}
	br.secrets = append(br.secrets, otherTag)
	other("other")
	for _, again := range []bool{false, true} {
		if again {
			// Once the connection has closed, as the pool knows.
			conn, err := br.d.Pool.Get(ctx(t, time.Minute), sshconn.Target{Host: "login"})
			if err != nil {
				t.Fatal(err)
			}
			br.server.Drop()
			<-conn.Done()
		}
		// Of the login node the member names, whether meridian host found
		// it so, or the Batch did.
		elsewhere := func(what string, err error) {
			t.Helper()
			if got := kindtest.Want(t, err, problems.SchedulerPlacementElsewhere); got.Params["host"] != "login" {
				t.Errorf("%s (connected again: %v) is elsewhere of %v", what, again, got.Params["host"])
			}
		}
		b := br.batch()
		var st backend.Status
		err := askAgain(t, func() (err error) {
			st, err = b.Check(ctx(t, time.Minute), br.m, p)
			return err
		})
		if elsewhere("Check", err); st.State != backend.Unknown {
			t.Errorf("on another cluster (connected again: %v), Check gives %+v", again, st)
		}
		if !again {
			// The Batch takes the login node to reach the job's cluster
			// still, as within a snapshot of its changing: meridian host
			// refuses the cancel itself.
			br.d.mu.Lock()
			for _, h := range br.d.hosts {
				h.scope, h.scopeAt = "fixture", time.Now()
			}
			br.d.mu.Unlock()
		}
		elsewhere("Cancel", b.Cancel(ctx(t, time.Minute), br.m, p))
		elsewhere("Forget", b.Forget(ctx(t, time.Minute), br.m, p))
	}
	if got := br.cluster.Calls(t, "scancel"); len(got) != 0 {
		t.Errorf("a job on another cluster was cancelled: %q", got)
	}
	// Back on the job's cluster, over the same connection: learned again
	// once what the login node said is older than a snapshot.
	other("fixture")
	br.d.mu.Lock()
	for _, h := range br.d.hosts {
		h.scopeAt = h.scopeAt.Add(-scopeKeep)
	}
	br.d.mu.Unlock()
	br.checkJob(br.batch(), p, backend.Queued)
}

// TestBatchNames checks the Batch's names: a member's key, by its login
// node alone, the same for members of other partitions, other for another
// login node, and holding none of it; and what meridian host is given of a
// member: its settings, but its host.
func TestBatchNames(t *testing.T) {
	d := &Driver{Key: make([]byte, MinKeyLen)}
	b := NewBatch(d, "slurm", make([]byte, batch.MinKeyLen), (&slurm.Scheduler{}).Settings)
	key := func(settings string) string {
		t.Helper()
		k, err := b.MemberKey(&backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(settings)})
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	a := key(`{"host":"login.example.org","partition":"debug"}`)
	if other := key(`{"host":"login.example.org","partition":"gpu","account":"x"}`); other != a {
		t.Errorf("members of one login node have the keys %s and %s", a, other)
	}
	if other := key(`{"host":"login2.example.org"}`); other == a {
		t.Error("members of two login nodes have one key")
	}
	if !strings.HasPrefix(a, "batch-") || len(a) != 38 || strings.Contains(a, "login") {
		t.Errorf("the key is %s", a)
	}
	if ssh, err := d.Name(member(t, "s", map[string]any{"remoteHost": "login.example.org"})); err != nil || strings.TrimPrefix(ssh, "ssh-") == strings.TrimPrefix(a, "batch-") {
		t.Errorf("an ssh member of the same host is named %s, %v", ssh, err)
	}
	m := &backend.Member{Name: "m", Backend: "slurm", Isolation: "host", Settings: jsontext.Value(`{"partition":"debug","host":"login.example.org","account":"x"}`)}
	hm, err := schedulerMember(m)
	if err != nil || string(hm.Settings) != `{"account":"x","partition":"debug"}` || hm.Name != "m" || hm.Isolation != "host" {
		t.Errorf("meridian host is given %+v, %v", hm, err)
	}
	if string(m.Settings) != `{"partition":"debug","host":"login.example.org","account":"x"}` {
		t.Errorf("the member's own settings became %s", m.Settings)
	}
}

// TestMemberCrosses checks which of a backend.Member's fields reach
// meridian host: each of those listed, as it is; an ssh member's settings
// never, and a scheduler's member's but its host. One added to
// backend.Member fails here until it is decided whether it crosses, and
// listed.
func TestMemberCrosses(t *testing.T) {
	crosses := []string{"Name", "Backend", "Isolation", "Resources", "MaxWalltimeSeconds", "MarginSeconds", "DefaultTimeoutSeconds"}
	var m backend.Member
	v := reflect.ValueOf(&m).Elem()
	// fill sets f, the field name of a backend.Member, to a value that
	// isn't its zero: one of a kind or a type it doesn't know fails the
	// test, naming the field, rather than panic.
	var fill func(name string, f reflect.Value)
	fill = func(name string, f reflect.Value) {
		switch f.Kind() {
		case reflect.String:
			f.SetString("x")
		case reflect.Int, reflect.Int64:
			f.SetInt(7)
		case reflect.Bool:
			f.SetBool(true)
		case reflect.Struct:
			for sf, field := range f.Fields() {
				fill(name+"."+sf.Name, field)
			}
		case reflect.Slice:
			if f.Type().Elem().Kind() != reflect.Uint8 {
				t.Fatalf("backend.Member.%s is a %s, which the test doesn't set", name, f.Type())
			}
			f.Set(reflect.ValueOf(jsontext.Value(`{"host":"login","partition":"debug"}`)).Convert(f.Type()))
		default:
			t.Fatalf("backend.Member.%s is a %s, which the test doesn't set", name, f.Type())
		}
	}
	for sf, field := range v.Fields() {
		fill(sf.Name, field)
	}
	sm, err := schedulerMember(&m)
	if err != nil {
		t.Fatal(err)
	}
	if string(sm.Settings) != `{"partition":"debug"}` {
		t.Errorf("a scheduler's member's settings reach meridian host as %s", sm.Settings)
	}
	if hm := hostMember(&m); hm.Settings != nil {
		t.Errorf("an ssh member's settings reach meridian host as %s", hm.Settings)
	}
	for _, got := range []*backend.Member{hostMember(&m), sm} {
		g := reflect.ValueOf(got).Elem()
		for i := range v.NumField() {
			name := v.Type().Field(i).Name
			switch {
			case name == "Settings":
			case !slices.Contains(crosses, name) && !g.Field(i).IsZero():
				t.Errorf("backend.Member.%s reaches meridian host, which nobody decided", name)
			case !slices.Contains(crosses, name):
				t.Errorf("backend.Member.%s: decide whether it reaches meridian host, and list it", name)
			case !reflect.DeepEqual(g.Field(i).Interface(), v.Field(i).Interface()):
				t.Errorf("backend.Member.%s reaches meridian host as %v, not %v", name, g.Field(i).Interface(), v.Field(i).Interface())
			}
		}
	}
}

// TestCheckedOf checks what the Batch makes of meridian host's status:
// each answer of the job asked about, in its place, with its status, its
// problem or its error, and its times; and none, an error, of a reply
// whose answers are out of order, or fewer than the jobs.
func TestCheckedOf(t *testing.T) {
	jobs := []batch.Watched{{Attempt: "a1", Scope: "c", ID: "7"}, {Attempt: "a2", Scope: "c", ID: "8"}}
	ended := time.Unix(1_800_000_000, 0)
	vanished := problems.SchedulerJobVanished.Problem(problems.Params{"id": "8"})
	msg := &hostproto.Message{Statuses: []hostproto.JobStatus{
		{ID: "7", Status: hostproto.StatusOf(backend.Status{State: backend.Running})},
		{ID: "8", Status: hostproto.StatusOf(backend.Status{State: backend.Unknown}), Problem: vanished, Ended: ended},
	}}
	got, err := checkedOf(jobs, msg)
	if err != nil || len(got) != 2 || got[0].ID != "7" || got[0].Status.State != backend.Running || got[0].Err != nil ||
		got[1].ID != "8" || !got[1].Ended.Equal(ended) {
		t.Fatalf("checkedOf gives %+v, %v", got, err)
	}
	kindtest.Want(t, got[1].Err, problems.SchedulerJobVanished)
	swapped := &hostproto.Message{Statuses: []hostproto.JobStatus{msg.Statuses[1], msg.Statuses[0]}}
	if got, err := checkedOf(jobs, swapped); err == nil || problems.IsProblem(err) {
		t.Errorf("answers out of order give %+v, %v", got, err)
	}
	short := &hostproto.Message{Statuses: msg.Statuses[:1]}
	if got, err := checkedOf(jobs, short); err == nil || problems.IsProblem(err) {
		t.Errorf("fewer answers than jobs give %+v, %v", got, err)
	}
}

// TestPlacedOf checks that the Batch takes meridian host's placement only
// where it is of the attempt, has a job's ID, and says the cluster.
func TestPlacedOf(t *testing.T) {
	placement := func(attempt, id string) *backend.Placement {
		return &backend.Placement{Attempt: attempt, ID: id, WorkerDigest: "sha256:00"}
	}
	got, err := placedOf(&hostproto.Message{Placement: placement("a1", "7"), Scope: "c"}, "a1")
	if err != nil || got.Placement.ID != "7" || got.Scope != "c" {
		t.Errorf("a placement gives %+v, %v", got, err)
	}
	for what, msg := range map[string]*hostproto.Message{
		"none":            {Scope: "c"},
		"another attempt": {Placement: placement("a2", "7"), Scope: "c"},
		"no ID":           {Placement: placement("a1", ""), Scope: "c"},
		"an option":       {Placement: placement("a1", "--all"), Scope: "c"},
		"no cluster":      {Placement: placement("a1", "7")},
	} {
		if got, err := placedOf(msg, "a1"); err == nil {
			t.Errorf("%s gives %+v", what, got)
		}
	}
}

// TestStatusesOneScope checks that the Batch asks a login node about jobs
// of one cluster at a time, as a status names one: a call of jobs on two
// is refused, before anything is asked.
func TestStatusesOneScope(t *testing.T) {
	d := &Driver{Key: make([]byte, MinKeyLen), Pool: &sshconn.Pool{Dialer: &sshconn.Dialer{SSH: "/nonexistent/ssh"}}}
	b := NewBatch(d, "slurm", make([]byte, batch.MinKeyLen), (&slurm.Scheduler{}).Settings)
	m := &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"host":"login"}`)}
	_, err := (batchLogin{b}).Statuses(ctx(t, 5*time.Second), m, []batch.Watched{
		{Attempt: "a1", Scope: "c1", ID: "7"}, {Attempt: "a2", Scope: "c2", ID: "8"},
	})
	if err == nil || !strings.Contains(err.Error(), "more than one cluster") {
		t.Errorf("a status of jobs on two clusters gives %v", err)
	}
}
