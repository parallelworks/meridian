//go:build linux || darwin || freebsd

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"io/fs"
	"math/big"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/backend/hostproto"
	"github.com/parallelworks/meridian/backend/slurm"
	"github.com/parallelworks/meridian/internal/schedtest"
	"github.com/parallelworks/meridian/workerapi"
)

// relayKey is the members' key a test's relay is given.
const relayKey = "batch-0123456789abcdef0123456789abcdef"

// A fakeCoordinator is what a relay passes connections on to in a test: a
// TLS server of a key of its own on a socket, as an SSH connection
// forwards one, in a directory only the user can open, which says back
// the first line each connection sends, and counts the connections it
// accepts.
type fakeCoordinator struct {
	socket   string
	cert     *x509.Certificate
	ln       net.Listener
	accepted atomic.Int32
	// open counts the connections it holds.
	open atomic.Int32
}

// newFakeCoordinator starts a fakeCoordinator, whose socket is named for
// the members whose key is key, in the sockets directory of meridian host
// of the environment env, whose runtime directory it sets to one of the
// test's.
func newFakeCoordinator(t *testing.T, env map[string]string, key string) *fakeCoordinator {
	t.Helper()
	runtimeDir, err := os.MkdirTemp("", "mrl")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(runtimeDir) })
	env["XDG_RUNTIME_DIR"] = runtimeDir
	dir := filepath.Join(runtimeDir, "meridian")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "c"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeCoordinator{socket: filepath.Join(dir, strings.TrimPrefix(key, "batch-")+".sock")}
	if f.cert, err = x509.ParseCertificate(der); err != nil {
		t.Fatal(err)
	}
	if f.ln, err = (&net.ListenConfig{}).Listen(t.Context(), "unix", f.socket); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.ln.Close() })
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: k}}}
	go func() {
		for {
			c, err := f.ln.Accept()
			if err != nil {
				return
			}
			f.accepted.Add(1)
			f.open.Add(1)
			go func() {
				defer f.open.Add(-1)
				defer c.Close()
				tc := tls.Server(c, cfg)
				buf := make([]byte, 64)
				for {
					n, err := tc.Read(buf)
					if err != nil {
						return
					}
					if _, err := tc.Write(buf[:n]); err != nil {
						return
					}
				}
			}()
		}
	}()
	return f
}

// dial connects to address over TLS, asking for name, as a worker does,
// and returns what the coordinator says back of a line, or an error,
// which is one where the server's key isn't the coordinator's.
func (f *fakeCoordinator) dial(t *testing.T, address, name string) (string, error) {
	t.Helper()
	c, said, err := f.connect(t, address, name)
	if c != nil {
		c.Close()
	}
	return said, err
}

// connect is dial, but returns the connection too, open, once the
// coordinator has said back a line.
func (f *fakeCoordinator) connect(t *testing.T, address, name string) (net.Conn, string, error) {
	t.Helper()
	d := &tls.Dialer{Config: &tls.Config{MinVersion: tls.VersionTLS13, ServerName: name, InsecureSkipVerify: true}} //nolint:gosec // the key is checked below
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	c, err := d.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, "", err
	}
	if !c.(*tls.Conn).ConnectionState().PeerCertificates[0].Equal(f.cert) {
		c.Close()
		return nil, "", errors.New("another key")
	}
	_ = c.SetDeadline(time.Now().Add(15 * time.Second))
	if _, err := io.WriteString(c, "hello\n"); err != nil {
		c.Close()
		return nil, "", err
	}
	buf := make([]byte, 64)
	n, err := c.Read(buf)
	if err != nil {
		c.Close()
		return nil, string(buf[:n]), err
	}
	_ = c.SetDeadline(time.Time{})
	return c, string(buf[:n]), nil
}

// A hostRelay is meridian host relay, running in this process, its
// standard input held open until the test closes it.
type hostRelay struct {
	stdout, stderr lockedBuffer
	in             *io.PipeWriter
	done           chan int
}

// startHostRelay runs meridian host relay, with the slurm backend's
// commands the fake cluster c's, with the request r, and returns it once
// it has said it is ready, and either where it listens, or why it can't.
func startHostRelay(t *testing.T, env map[string]string, c *schedtest.Cluster, most int, r hostproto.Request) (*hostRelay, hostproto.Message) {
	t.Helper()
	in, out := io.Pipe()
	h := &hostRelay{in: out, done: make(chan int, 1)}
	cl := &cli{
		stdin: in, stdout: &h.stdout, stderr: &h.stderr, host: testHost(t), relayMax: most,
		lookupEnv: func(name string) (string, bool) { v, ok := env[name]; return v, ok },
		schedulers: func(d *batch.Driver) {
			d.Scheduler = &slurm.Scheduler{Environ: c.Env(nil)}
			d.Environ = c.Env(nil)
		},
	}
	go func() { h.done <- run(t.Context(), cl, []string{"host", "relay"}) }()
	t.Cleanup(func() {
		_ = out.Close()
		<-h.done
	})
	if _, err := io.WriteString(out, hostRequest(t, r)); err != nil {
		t.Fatal(err)
	}
	var msgs []hostproto.Message
	waitUntil(t, "meridian host relay to listen", func() bool {
		msgs = hostMessages(t, h.stdout.String())
		return len(msgs) >= 2
	}, func() string { return h.stdout.String() + h.stderr.String() })
	if !msgs[0].Ready {
		t.Fatalf("meridian host relay said %+v first", msgs[0])
	}
	return h, msgs[1]
}

// ended returns how meridian host relay exited, and the messages it wrote,
// once it has.
func (h *hostRelay) ended(t *testing.T) (int, []hostproto.Message) {
	t.Helper()
	select {
	case code := <-h.done:
		h.done <- code
		return code, hostMessages(t, h.stdout.String())
	case <-time.After(30 * time.Second):
		t.Fatalf("meridian host relay hasn't ended: %s%s", h.stdout.String(), h.stderr.String())
		return 0, nil
	}
}

// TestHostRelay checks meridian host relay, for a member of the slurm
// backend whose login node the host is: it listens on the login node's
// private addresses alone, says where, and writes them to the members'
// address file, readable by the user alone, in a directory only they can
// open, in the home the cluster's nodes share; passes a connection whose
// TLS asks for the members' name on to the socket, at whose end is the
// coordinator, whose key the client sees; closes one that asks for
// another, never reaching the socket, and one past the most it passes at
// once; and ends once its standard input does, removing the file.
func TestHostRelay(t *testing.T) {
	parallel(t)
	needPrivateAddress(t)
	env, c := runEnv(t), schedtest.New(t)
	co := newFakeCoordinator(t, env, relayKey)
	h, m := startHostRelay(t, env, c, 2, hostproto.Request{Member: onLogin, Relay: &hostproto.Relay{Socket: co.socket, Key: relayKey}})
	if m.Relay == nil || len(m.Relay.Addresses) == 0 {
		t.Fatalf("meridian host relay said %+v", m)
	}
	for _, a := range m.Relay.Addresses {
		if ap, err := netip.ParseAddrPort(a); err != nil || !batch.IsPrivate(ap.Addr()) || ap.Addr().IsLoopback() {
			t.Errorf("the relay listens at %s", a)
		}
	}
	file := filepath.Join(env["HOME"], ".local", "state", "meridian", "batch", batch.RelaysDir, relayKey+".json")
	f, err := workerapi.ReadAddressFile(file)
	if err != nil || f.Name != batch.RelayName(relayKey) || strings.Join(f.Addresses, " ") != strings.Join(m.Relay.Addresses, " ") {
		t.Fatalf("the address file says %+v, %v", f, err)
	}
	for path, mode := range map[string]fs.FileMode{file: 0o600, filepath.Dir(file): fs.ModeDir | 0o700} {
		if info, err := os.Lstat(path); err != nil || info.Mode() != mode {
			t.Errorf("%s: %v, %v, want %v", path, info.Mode(), err, mode)
		}
	}
	address := m.Relay.Addresses[0]
	if said, err := co.dial(t, address, f.Name); err != nil || said != "hello\n" {
		t.Fatalf("through the relay: %q, %v", said, err)
	}
	if _, err := co.dial(t, address, "batch-ffffffffffffffffffffffffffffffff.meridian.invalid"); err == nil {
		t.Error("a connection that asks for another name passed")
	}
	if n := co.accepted.Load(); n != 1 {
		t.Errorf("the socket was reached %d times, of one connection that asked for the members' name", n)
	}
	waitUntil(t, "the relay to end the connection passed", func() bool { return co.open.Load() == 0 })
	// The most it passes on at once, a test's 2, held by connections that
	// passed, beside connections that say nothing, which take none of
	// those places: one more that would pass is closed.
	for range 4 {
		idle, err := net.Dial("tcp", address)
		if err != nil {
			t.Fatal(err)
		}
		defer idle.Close()
	}
	for range 2 {
		held, _, err := co.connect(t, address, f.Name)
		if err != nil {
			t.Fatal(err)
		}
		defer held.Close()
	}
	if _, err := co.dial(t, address, f.Name); err == nil {
		t.Error("a connection past the most passed")
	}
	_ = h.in.Close()
	if code, msgs := h.ended(t); code != exitOK || len(msgs) != 3 || msgs[2].Problem != nil || msgs[2].Error != "" {
		t.Errorf("meridian host relay ended %d, saying %+v", code, msgs)
	}
	if _, err := os.Lstat(file); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the address file of a relay that ended: %v", err)
	}
}

// TestHostRelaySocketGone checks that meridian host relay ends once the
// socket doesn't answer, as a connection it would pass on finds, saying
// so, and removes its address file.
func TestHostRelaySocketGone(t *testing.T) {
	parallel(t)
	needPrivateAddress(t)
	env, c := runEnv(t), schedtest.New(t)
	co := newFakeCoordinator(t, env, relayKey)
	h, m := startHostRelay(t, env, c, 0, hostproto.Request{Member: onLogin, Relay: &hostproto.Relay{Socket: co.socket, Key: relayKey}})
	if m.Relay == nil {
		t.Fatalf("meridian host relay said %+v", m)
	}
	_ = co.ln.Close()
	_ = os.Remove(co.socket)
	_, _ = co.dial(t, m.Relay.Addresses[0], batch.RelayName(relayKey))
	code, msgs := h.ended(t)
	if code != exitError || len(msgs) != 3 || !strings.Contains(msgs[2].Error, "socket doesn't answer") {
		t.Errorf("meridian host relay ended %d, saying %+v", code, msgs)
	}
	file := filepath.Join(env["HOME"], ".local", "state", "meridian", "batch", batch.RelaysDir, relayKey+".json")
	if _, err := os.Lstat(file); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the address file of a relay that ended: %v", err)
	}
}

// TestHostRelayRefused checks what meridian host relay refuses: a member
// of the ssh backend's; a key that isn't a member's; and a socket that
// isn't the key's in the host's sockets directory, which only the user
// can open, as one of another key's, one in a directory others can open,
// where one of theirs could be put for the relay to pass its members'
// connections on to, and a path that could lead elsewhere than it names,
// through a .., or with a NUL.
func TestHostRelayRefused(t *testing.T) {
	parallel(t)
	env, sys := runEnv(t), testHost(t)
	co := newFakeCoordinator(t, env, relayKey)
	sockets, file := filepath.Dir(co.socket), filepath.Base(co.socket)
	open := t.TempDir()
	if err := os.Chmod(open, 0o755); err != nil { //nolint:gosec // a directory others can open, which the relay refuses
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(sockets, "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	const elsewhere = "a socket that isn't its members' in the sockets directory"
	for _, tc := range []struct {
		name, want string
		r          hostproto.Request
	}{
		{"an ssh member", "a scheduler's member's alone", hostproto.Request{Member: onHost, Relay: &hostproto.Relay{Socket: co.socket, Key: relayKey}}},
		{"no relay", "without its socket and key", hostproto.Request{Member: onLogin}},
		{"a key that isn't one", "a key that isn't a member's", hostproto.Request{Member: onLogin, Relay: &hostproto.Relay{Socket: filepath.Join(sockets, "..", "x.sock"), Key: "batch-../x"}}},
		{"another key's socket", elsewhere, hostproto.Request{Member: onLogin, Relay: &hostproto.Relay{Socket: co.socket, Key: "batch-ffffffffffffffffffffffffffffffff"}}},
		{"a socket others could put there", elsewhere, hostproto.Request{Member: onLogin, Relay: &hostproto.Relay{Socket: filepath.Join(open, file), Key: relayKey}}},
		{"a path through ..", elsewhere, hostproto.Request{Member: onLogin, Relay: &hostproto.Relay{Socket: sockets + "/x/../" + file, Key: relayKey}}},
		{"a path with a NUL", elsewhere, hostproto.Request{Member: onLogin, Relay: &hostproto.Relay{Socket: co.socket + "\x00", Key: relayKey}}},
	} {
		m, code := hostDo(t, env, sys, hostproto.OpRelay, tc.r)
		said := m.Error
		if m.Problem != nil {
			said = string(m.Problem.Code)
		}
		if code != exitError || m.Relay != nil || !strings.Contains(said, tc.want) {
			t.Errorf("%s: %d, %+v, want %q", tc.name, code, m, tc.want)
		}
	}
}
