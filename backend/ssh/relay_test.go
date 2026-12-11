package ssh

import (
	"bytes"
	"crypto/tls"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/backend/hostproto"
	"github.com/parallelworks/meridian/backend/slurm"
	"github.com/parallelworks/meridian/backend/ssh/internal/sshconn"
	"github.com/parallelworks/meridian/internal/kindtest"
	"github.com/parallelworks/meridian/internal/leaktest"
	"github.com/parallelworks/meridian/problems"
	"github.com/parallelworks/meridian/workerapi"
)

// waitFor waits until ok, or fails the test after a while.
func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond) //nolint:forbidigo // a process ending on the host, which nothing here signals
	}
}

// forwardBatch forwards the rig's member's listener, asking again while
// the login node can't answer yet, and returns it.
func (br *batchRig) forwardBatch() net.Listener {
	br.t.Helper()
	var l net.Listener
	err := askAgain(br.t, func() (err error) {
		l, err = br.b.Forward(ctx(br.t, time.Minute), br.m)
		return err
	})
	if err != nil {
		br.t.Fatalf("Forward: %v", err)
	}
	return l
}

// relays returns the IDs of the processes of meridian host relay that run
// the binary put on the rig's login node.
func (br *batchRig) relays() []int {
	br.t.Helper()
	if runtime.GOOS != "linux" {
		br.t.Skip("the relay's process is found in /proc")
	}
	procs, _ := filepath.Glob("/proc/[0-9]*/cmdline")
	var out []int
	for _, p := range procs {
		data, err := os.ReadFile(p) //nolint:gosec // a process's command line
		if err != nil {
			continue
		}
		args := bytes.Split(bytes.TrimSuffix(data, []byte{0}), []byte{0})
		if len(args) == 3 && strings.HasPrefix(string(args[0]), br.home+"/") && string(args[1]) == "host" && string(args[2]) == "relay" {
			pid, _ := strconv.Atoi(filepath.Base(filepath.Dir(p)))
			out = append(out, pid)
		}
	}
	return out
}

// TestBatchForward checks the listener of a slurm member whose login node
// is another host: its endpoint is the member's address file in the
// login node's batch directory; Forward forwards a socket there, and
// starts meridian host relay, which writes the file, with the server's
// name of the member's key; a connection whose TLS asks for it reaches the
// listener as it was sent, its ClientHello first, which the relay doesn't
// end; closing the listener ends the relay, which removes the file, and
// gives its session back; and a relay that ends by itself, as once its
// socket doesn't answer, ends its listener, saying why.
// meridian host reads the member's key, in the relay's request, and
// nothing the coordinator alone knows (keyUnseen).
func TestBatchForward(t *testing.T) {
	// The listener's goroutine that waits for its relay to end, the
	// relay's session, and its context, end on each way it closes.
	leaktest.Check(t)
	br := newBatchRig(t)
	key, err := br.b.MemberKey(br.m)
	if err != nil || !batch.ValidMemberKey(key) {
		t.Fatalf("the member's key is %q, %v", key, err)
	}
	var e backend.Endpoint
	if err := askAgain(t, func() (err error) { e, err = br.b.Endpoint(ctx(t, time.Minute), br.m); return err }); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(br.home, ".local", "state", "meridian", "batch", batch.RelaysDir, key+".json")
	if e.AddressFile != file || e.Address != "" || !e.TLS() {
		t.Fatalf("the endpoint is %+v", e)
	}
	l := br.forwardBatch()
	if n := br.helpers(hostproto.OpRelay); n != 1 {
		t.Errorf("%d relays ran", n)
	}
	f, err := workerapi.ReadAddressFile(file)
	if err != nil || f.Name != batch.RelayName(key) {
		t.Fatalf("the address file says %+v, %v", f, err)
	}
	accepted := make(chan net.Conn, 1)
	go func() {
		if c, err := l.Accept(); err == nil {
			accepted <- c
		}
	}()
	worker, err := net.Dial("tcp", f.Addresses[0])
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	// The handshake waits for a server, which the test reads the
	// ClientHello of in its place.
	go func() {
		_ = tls.Client(worker, &tls.Config{MinVersion: tls.VersionTLS13, ServerName: f.Name}).Handshake()
	}() //nolint:gosec // never answered
	select {
	case c := <-accepted:
		defer c.Close()
		_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
		head := make([]byte, 1)
		if _, err := c.Read(head); err != nil || head[0] != 0x16 {
			t.Errorf("the listener's connection begins %x, %v, not a TLS handshake's record", head, err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the listener accepted nothing of a connection through the relay")
	}
	sessions := br.server.OpenSessions()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(file); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the address file of a listener closed: %v", err)
	}
	waitFor(t, "the relay's session to end", func() bool { return br.server.OpenSessions() < sessions && len(br.relays()) == 0 })

	// A relay that ends by itself, as once its socket doesn't answer,
	// which a connection it would pass on finds, ends the listener, with
	// why.
	l = br.forwardBatch()
	defer l.Close()
	_, h, err := br.b.ssh.learned(ctx(t, time.Minute), sshconn.Target{Host: "login"})
	if err != nil {
		t.Fatal(err)
	}
	socket, err := socketIn(h, strings.TrimPrefix(key, "batch-"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(socket); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() {
		_, err := l.Accept()
		ended <- err
	}()
	if f, err = workerapi.ReadAddressFile(file); err != nil {
		t.Fatal(err)
	}
	worker, err = net.Dial("tcp", f.Addresses[0])
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	go func() {
		_ = tls.Client(worker, &tls.Config{MinVersion: tls.VersionTLS13, ServerName: f.Name}).Handshake()
	}() //nolint:gosec // never answered
	select {
	case err := <-ended:
		if err == nil || !strings.Contains(err.Error(), "socket doesn't answer") {
			t.Errorf("the listener of a relay whose socket has gone ends with %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the listener of a relay whose socket has gone didn't end")
	}
	if _, err := os.Lstat(file); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the address file of a relay that ended: %v", err)
	}
	waitFor(t, "the ended relay's session to end", func() bool { return br.server.OpenSessions() < sessions && len(br.relays()) == 0 })

	// A connection that drops ends the forwarding, and so the listener,
	// and the relay with its session.
	l = br.forwardBatch()
	defer l.Close()
	go func() {
		_, err := l.Accept()
		ended <- err
	}()
	br.server.Drop()
	select {
	case err := <-ended:
		if err == nil {
			t.Error("the listener of a connection that dropped accepts")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the listener of a connection that dropped didn't end")
	}
	waitFor(t, "the relay of a connection that dropped to end", func() bool { return len(br.relays()) == 0 })
}

// TestBatchRelays checks that a login node's connection runs at most
// sshconn.MaxHeld relays, apart from the sessions of Meridian's other
// requests: on a connection of two of those, two relays of members whose
// relays listen apart run, a third member's is refused at once, saying
// why, as its probe says, until one of the others ends; and the login
// node still checks and places jobs.
func TestBatchRelays(t *testing.T) {
	br := newBatchRig(t)
	br.d.Pool.Dialer.Sessions = 2
	members := make([]*backend.Member, sshconn.MaxHeld+1)
	for i := range members {
		members[i] = &backend.Member{
			Name: fmt.Sprintf("cluster%d", i), Backend: "slurm", Isolation: "host",
			Settings: jsontext.Value(fmt.Sprintf(`{"host":"login","partition":"debug","relay":{"ports":"%d"}}`, 47100+i)),
		}
	}
	var relays []net.Listener
	for _, m := range members[:sshconn.MaxHeld] {
		var l net.Listener
		err := askAgain(t, func() (err error) {
			l, err = br.b.Forward(ctx(t, time.Minute), m)
			return err
		})
		if err != nil {
			t.Fatalf("Forward(%s): %v", m.Name, err)
		}
		defer l.Close()
		relays = append(relays, l)
	}
	start := time.Now()
	_, err := br.b.Forward(ctx(t, 20*time.Second), members[sshconn.MaxHeld])
	if p := kindtest.Want(t, err, problems.MemberSettingInvalid); p.Params["key"] != "relay" || p.Params["reason"] != "relays" {
		t.Errorf("the problem's params are %v", p.Params)
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("the third relay was refused after %v", took)
	}
	if _, err := (batchLogin{br.b}).Scope(ctx(t, 20*time.Second), br.m); err != nil {
		t.Errorf("a status beside the relays: %v", err)
	}
	p, err := br.b.Place(ctx(t, 20*time.Second), br.m, backend.PlaceRequest{
		Attempt: "attempt-1", Run: "run1", Name: "meridian-run1-job",
		Coordinator: backend.Endpoint{AddressFile: "/x.json"}, BootstrapToken: "token", TimeoutSeconds: 600,
	})
	if err != nil || p.ID == "" {
		t.Errorf("a place beside the relays: %+v, %v", p, err)
	}
	// A probe says the third member can't run a job, so that placement
	// takes another, and a member whose relay runs can.
	probe := func(m *backend.Member) backend.Fit {
		var fit backend.Fit
		if err := askAgain(t, func() (err error) {
			fit, err = br.b.Probe(ctx(t, time.Minute), m, backend.Demand{TimeoutSeconds: 600})
			return err
		}); err != nil {
			t.Fatalf("Probe(%s): %v", m.Name, err)
		}
		return fit
	}
	if fit := probe(members[sshconn.MaxHeld]); fit.Problem == nil || fit.Problem.Code != problems.MemberSettingInvalid.Code() || fit.Problem.Params["reason"] != "relays" {
		t.Errorf("the fit of a member whose relay would be a third is %+v", fit)
	}
	if fit := probe(members[0]); fit.Problem != nil {
		t.Errorf("the fit of a member whose relay runs is %+v", fit)
	}
	// Once one of the relays ends, the third member's can run.
	if err := relays[0].Close(); err != nil {
		t.Fatal(err)
	}
	if fit := probe(members[sshconn.MaxHeld]); fit.Problem != nil {
		t.Errorf("the fit of a member whose relay could run, once another's ended, is %+v", fit)
	}
}

// TestBatchRelayOpen checks that a relay whose session sshd doesn't open,
// as one whose MaxSessions are taken refuses each, fails within its while
// (relayOpen), though the holder's context has no deadline, so that the
// holder tries again after a while, rather than wait for ever.
func TestBatchRelayOpen(t *testing.T) {
	br := newBatchRig(t)
	defer func(was time.Duration) { relayOpen = was }(relayOpen)
	relayOpen = time.Second
	// The login node is learned, over the connection, first.
	if err := br.forwardBatch().Close(); err != nil {
		t.Fatal(err)
	}
	br.server.RefuseSessions(-1)
	defer br.server.RefuseSessions(0)
	done := make(chan error, 1)
	go func() {
		l, err := br.b.Forward(t.Context(), br.m)
		if err == nil {
			l.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || problems.IsProblem(err) {
			t.Errorf("a relay whose session isn't opened: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Forward waits for a relay's session for ever")
	}
}

// TestBatchKeys checks a member's key: the same for each member of a login
// node whose relay listens alike, whatever its partition, and another for
// another login node, or a relay that listens elsewhere; and the login
// node's own key, by which the Remote keeps one snapshot of its jobs, the
// same for each of its members.
func TestBatchKeys(t *testing.T) {
	key := make([]byte, MinKeyLen)
	b := NewBatch(&Driver{Key: key}, "slurm", key, (&slurm.Scheduler{}).Settings)
	keys := map[string]string{}
	logins := map[string]string{}
	for _, settings := range []string{
		`{"host":"login","partition":"debug"}`,
		`{"host":"login","partition":"long"}`,
		`{"host":"login2","partition":"debug"}`,
		`{"host":"login","partition":"debug","relay":{"ports":"60001-60010"}}`,
		`{"host":"login","partition":"debug","relay":{"network":"10.0.0.0/8"}}`,
	} {
		m := &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(settings)}
		k, err := b.MemberKey(m)
		if err != nil || !batch.ValidMemberKey(k) {
			t.Fatalf("%s: %q, %v", settings, k, err)
		}
		login, err := b.loginKey(m)
		if err != nil {
			t.Fatal(err)
		}
		keys[settings], logins[settings] = k, login
	}
	first := `{"host":"login","partition":"debug"}`
	for settings, k := range keys {
		same := settings == first || settings == `{"host":"login","partition":"long"}`
		if (k == keys[first]) != same {
			t.Errorf("%s: the key %s, of %s, %s", settings, k, first, keys[first])
		}
		if sameLogin := !strings.Contains(settings, "login2"); (logins[settings] == logins[first]) != sameLogin {
			t.Errorf("%s: the login node's key %s, of %s, %s", settings, logins[settings], first, logins[first])
		}
		if logins[settings] == k {
			t.Errorf("%s: the login node's key is the member's", settings)
		}
	}
}
