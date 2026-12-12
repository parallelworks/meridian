package workerapisrv_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/coordinator/internal/workerapisrv"
	"github.com/parallelworks/meridian/internal/leaktest"
	"github.com/parallelworks/meridian/internal/sshtest"
	"github.com/parallelworks/meridian/workerapi"
)

// sshClient connects to a test SSH server of its own, which forwards Unix
// sockets as sshd does, opening a channel for each connection as it
// comes, and returns the client.
func sshClient(t *testing.T) *ssh.Client {
	t.Helper()
	hostKey, clientKey := sshtest.NewKey(t), sshtest.NewKey(t)
	srv := sshtest.New(t, sshtest.Options{HostKeys: []ssh.Signer{hostKey}, Authorized: []ssh.PublicKey{clientKey.PublicKey()}})
	// What FIPS 140-only mode runs, which x/crypto's defaults aren't all.
	cfg := &ssh.ClientConfig{
		User: "u", Auth: []ssh.AuthMethod{ssh.PublicKeys(clientKey)},
		HostKeyCallback: ssh.FixedHostKey(hostKey.PublicKey()), HostKeyAlgorithms: []string{ssh.KeyAlgoECDSA256},
		Timeout: 10 * time.Second,
	}
	cfg.KeyExchanges = []string{ssh.KeyExchangeECDHP256}
	cfg.Ciphers = []string{ssh.CipherAES128CTR}
	cfg.MACs = []string{ssh.HMACSHA256ETM}
	client, err := ssh.Dial("tcp", srv.Addr(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// TestServeMemberForwardedFull checks a member's listener forwarded over
// SSH, as the ssh backend's sockets and a relay's are, that holds as many
// connections as it may, with many more coming that send nothing: it
// takes them from the SSH connection all the same, so that the
// connection's other channels, as a connection through another socket
// forwarded over it, go on being served at once, rather than wait while
// the listener has no room.
func TestServeMemberForwardedFull(t *testing.T) {
	// The listener's goroutine that takes its connections, and the one
	// that closes those still waiting once it is closed, end.
	leaktest.Check(t)
	r := newRig(t, rigOptions{maxConns: 2})
	client := sshClient(t)
	dir, err := os.MkdirTemp("", "wf")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	full, other := filepath.Join(dir, "m.sock"), filepath.Join(dir, "o.sock")
	lm, err := client.ListenUnix(full)
	if err != nil {
		t.Fatal(err)
	}
	lo, err := client.ListenUnix(other)
	if err != nil {
		t.Fatal(err)
	}
	// The other socket's connections are said back.
	go func() {
		for {
			c, err := lo.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}()
		}
	}()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan error, 1)
	go func() { done <- r.server.ServeMember(ctx, lm, "member", nil) }()
	t.Cleanup(func() {
		cancel()
		// A connection whose client is stuck behind the listener can't
		// even close it: x/crypto's listener's Close waits for what holds
		// the channels opened to it.
		_ = client.Close()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the member's listener didn't close")
		}
	})
	established, err := net.Dial("unix", other)
	if err != nil {
		t.Fatal(err)
	}
	defer established.Close()
	echo := func(s string) error {
		_ = established.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.WriteString(established, s); err != nil {
			return err
		}
		buf := make([]byte, len(s))
		if _, err := io.ReadFull(established, buf); err != nil {
			return err
		}
		if string(buf) != s {
			return errors.New("said back " + string(buf))
		}
		return nil
	}
	if err := echo("a"); err != nil {
		t.Fatal(err)
	}
	// Many more than the listener holds, or than the SSH client queues
	// unaccepted channels of, each holding its connection open and
	// sending nothing.
	for range 100 {
		c, err := net.Dial("unix", full)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
	}
	time.Sleep(300 * time.Millisecond) //nolint:forbidigo // the channels being opened to the client, which nothing here signals
	start := time.Now()
	if err := echo("b"); err != nil {
		t.Fatalf("a connection through another socket of the SSH connection, once the listener is full: %v", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("a connection through another socket of the SSH connection was answered after %v", took)
	}
}

// TestMemberBounds checks the bounds of a member's listener: as many
// connections as the server holds, but for a member reached over TLS, as a
// scheduler's, whose workers can come through a relay, never more than
// the relay's bounds are made of (workerapi.MaxConnections), whatever the
// server's; and room for more waiting for a place among them than a relay
// passes on (batch.MaxRelayed), so that the relay's bound, not the
// listener's queue, decides which of them go; but no more than a quarter
// of the process's limit on its open files.
func TestMemberBounds(t *testing.T) {
	for _, tc := range []struct {
		maxConns, conns int
		tls             bool
	}{
		{4 * workerapi.MaxConnections, 4 * workerapi.MaxConnections, false},
		{4 * workerapi.MaxConnections, workerapi.MaxConnections, true},
		{2, 2, true},
		{0, workerapi.MaxConnections, true},
	} {
		srv := newRig(t, rigOptions{maxConns: tc.maxConns}).server
		workerapisrv.SetFiles(srv, 1<<20)
		conns, pending := workerapisrv.MemberBounds(srv, tc.tls, tc.tls)
		if conns != tc.conns || pending < conns {
			t.Errorf("of a server of %d, with TLS %v: %d, and %d waiting", tc.maxConns, tc.tls, conns, pending)
		}
		if tc.tls && conns == workerapi.MaxConnections && pending <= batch.MaxRelayed {
			t.Errorf("a member reached over TLS holds %d waiting, no more than a relay passes on, %d", pending, batch.MaxRelayed)
		}
	}
	srv := newRig(t, rigOptions{}).server
	workerapisrv.SetFiles(srv, 4096)
	if _, pending := workerapisrv.MemberBounds(srv, true, true); pending != 1024 {
		t.Errorf("of a TCP listener of a process of 4096 open files, %d waiting", pending)
	}
	// A forwarded listener's connections are channels, not open files.
	if _, pending := workerapisrv.MemberBounds(srv, true, false); pending != 4*workerapi.MaxConnections {
		t.Errorf("of a forwarded listener of a process of 4096 open files, %d waiting", pending)
	}
	for _, tc := range []struct{ most, files, want int }{
		{1024, 0, 4096}, {1024, 1 << 20, 4096}, {1024, 4096, 1024}, {1, 2, 1},
	} {
		if got := workerapisrv.PendingFor(tc.most, tc.files); got != tc.want {
			t.Errorf("of %d, with %d open files, %d waiting, want %d", tc.most, tc.files, got, tc.want)
		}
	}
}

// A temporary is a failure to accept that passes.
type temporary struct{}

func (temporary) Error() string   { return "a failure that passes" }
func (temporary) Timeout() bool   { return false }
func (temporary) Temporary() bool { return true }

// A failingSocket is a memberSocket whose first Accept fails, as one
// that passes does.
type failingSocket struct {
	memberSocket
	failed atomic.Bool
}

func (l *failingSocket) Accept() (net.Conn, error) {
	if !l.failed.Swap(true) {
		return nil, temporary{}
	}
	return l.memberSocket.Accept()
}

// TestServeMemberTemporary checks that a member's listener goes on
// through a failure to accept that passes, as for want of a file
// descriptor: the next connection is served.
func TestServeMemberTemporary(t *testing.T) {
	r := newRig(t, rigOptions{})
	dir, err := os.MkdirTemp("", "wt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "m.sock")
	ln, err := new(net.ListenConfig).Listen(t.Context(), "unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	l := &failingSocket{memberSocket: memberSocket{ln}}
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan error, 1)
	go func() { done <- r.server.ServeMember(ctx, l, "ssh-aaaa", nil) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	reqCtx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "unix", socket)
	}}
	defer tr.CloseIdleConnections()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, "http://coordinator"+workerapi.PathClaim, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer not-a-token")
	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		t.Fatalf("a request after a failure to accept that passes: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("a request after a failure to accept that passes was answered %d", resp.StatusCode)
	}
}
