package batch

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
	"sync/atomic"
	"testing"
	"time"

	"github.com/parallelworks/meridian/workerapi"
)

// A relayRig is a member's listener, under a key, as meridian host relay
// listens with, and a coordinator: a TLS server on a Unix socket, as the
// one an SSH connection forwards, which says each connection's first line
// back, and counts the connections it accepts.
type relayRig struct {
	key, socket string
	file        string
	l           net.Listener
	addresses   []string
	accepted    atomic.Int32
	coordinator net.Listener
	cert        *x509.Certificate
}

// newRelayRig starts a relayRig on this machine's private address.
func newRelayRig(t *testing.T) *relayRig {
	t.Helper()
	own := machineAddress(t)
	d, _ := newDriver(t, newFake())
	d.interfaces = func() ([]netip.Prefix, error) { return []netip.Prefix{own}, nil }
	r := &relayRig{key: "batch-0123456789abcdef0123456789abcdef"}
	var err error
	r.l, r.addresses, err = d.Listen(t.Context(), testMember, r.key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.l.Close() })
	r.file = d.addressFile(r.key)
	dir, err := os.MkdirTemp("", "mr")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	r.socket = filepath.Join(dir, "c.sock")
	cert, leaf := testCert(t)
	r.cert = leaf
	r.coordinator, err = (&net.ListenConfig{}).Listen(t.Context(), "unix", r.socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.coordinator.Close() })
	go func() {
		for {
			c, err := r.coordinator.Accept()
			if err != nil {
				return
			}
			r.accepted.Add(1)
			go func() {
				defer c.Close()
				tc := tls.Server(c, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}})
				buf := make([]byte, 64)
				n, err := tc.Read(buf)
				if err != nil {
					return
				}
				_, _ = tc.Write(buf[:n])
			}()
		}
	}()
	return r
}

// testCert returns a self-signed certificate of a new ECDSA P-256 key.
func testCert(t *testing.T) (tls.Certificate, *x509.Certificate) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "c"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: k, Leaf: leaf}, leaf
}

// serve serves the rig's listener with a Relayer of at most most
// connections, and returns what Serve returned once it has, on a channel.
func (r *relayRig) serve(ctx context.Context, most int) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- (&Relayer{Name: RelayName(r.key), Socket: r.socket, Max: most}).Serve(ctx, r.l)
	}()
	return done
}

// dial connects to the relay over TLS, asking for name, and returns what
// the coordinator says back of a line, or an error.
func (r *relayRig) dial(t *testing.T, name string) (string, error) {
	t.Helper()
	d := &tls.Dialer{Config: &tls.Config{MinVersion: tls.VersionTLS13, ServerName: name, InsecureSkipVerify: true}} //nolint:gosec // the coordinator's key is checked below
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c, err := d.DialContext(ctx, "tcp", r.addresses[0])
	if err != nil {
		return "", err
	}
	defer c.Close()
	if !c.(*tls.Conn).ConnectionState().PeerCertificates[0].Equal(r.cert) {
		return "", errors.New("another key")
	}
	if _, err := io.WriteString(c, "hello\n"); err != nil {
		return "", err
	}
	buf := make([]byte, 64)
	n, err := c.Read(buf)
	return string(buf[:n]), err
}

// TestRelay checks a relay: a connection whose TLS asks for the members'
// name reaches the coordinator, whose key the client sees, through the
// relay, which decrypts nothing; one that asks for another name, or that
// isn't TLS, is closed, the coordinator never reached; and the relay ends,
// removing its address file, as its context does.
func TestRelay(t *testing.T) {
	t.Parallel()
	r := newRelayRig(t)
	if af, err := workerapi.ReadAddressFile(r.file); err != nil || af.Name != RelayName(r.key) || len(af.Addresses) != 1 || af.Addresses[0] != r.addresses[0] {
		t.Fatalf("the address file of the key's listener says %+v, %v", af, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := r.serve(ctx, 0)
	if said, err := r.dial(t, RelayName(r.key)); err != nil || said != "hello\n" {
		t.Fatalf("through the relay: %q, %v", said, err)
	}
	if _, err := r.dial(t, "batch-ffffffffffffffffffffffffffffffff.meridian.invalid"); err == nil {
		t.Error("a connection that asks for another name passed")
	}
	plain, err := net.Dial("tcp", r.addresses[0])
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.WriteString(plain, "GET / HTTP/1.1\r\nHost: x\r\n\r\n")
	_ = plain.SetReadDeadline(time.Now().Add(20 * time.Second))
	if _, err := plain.Read(make([]byte, 1)); err == nil {
		t.Error("a connection that isn't TLS is answered")
	}
	plain.Close()
	if n := r.accepted.Load(); n != 1 {
		t.Errorf("the coordinator was reached %d times, of one connection that asked for the members' name", n)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Serve ended with %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Serve didn't end with its context")
	}
	if _, err := os.Lstat(r.file); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the address file of a relay that ended: %v", err)
	}
	if _, _, err := (&Driver{Scheduler: newFake()}).Listen(t.Context(), testMember, "batch-../../x"); err == nil {
		t.Error("a listener under a key that isn't one")
	}
}

// TestRelayCap checks that a relay passes on at most its most connections
// at once: one more is closed as it is accepted, and once one of those it
// holds ends, the next passes.
func TestRelayCap(t *testing.T) {
	t.Parallel()
	r := newRelayRig(t)
	r.serve(t.Context(), 2)
	var held []net.Conn
	for range 2 {
		c, err := net.Dial("tcp", r.addresses[0])
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		held = append(held, c)
	}
	// The relay holds both, waiting for their ClientHellos: the next is
	// closed at once, well before a ClientHello's wait.
	waitFor(t, func() bool {
		c, err := net.Dial("tcp", r.addresses[0])
		if err != nil {
			return false
		}
		defer c.Close()
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		_, err = c.Read(make([]byte, 1))
		return errors.Is(err, io.EOF)
	})
	if _, err := r.dial(t, RelayName(r.key)); err == nil {
		t.Error("a connection past the most passed")
	}
	held[0].Close()
	waitFor(t, func() bool {
		said, err := r.dial(t, RelayName(r.key))
		return err == nil && said == "hello\n"
	})
}

// TestRelayCoordinatorGone checks that a relay ends once the socket it
// passes connections on to doesn't answer, as a connection that would
// pass finds, saying so, and removes its address file.
func TestRelayCoordinatorGone(t *testing.T) {
	t.Parallel()
	r := newRelayRig(t)
	done := r.serve(t.Context(), 0)
	_ = r.coordinator.Close()
	_ = os.Remove(r.socket)
	if _, err := r.dial(t, RelayName(r.key)); err == nil {
		t.Error("a connection passed to a socket that has gone")
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrCoordinatorGone) {
			t.Errorf("Serve ended with %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Serve didn't end once the socket was gone")
	}
	if _, err := os.Lstat(r.file); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the address file of a relay that ended: %v", err)
	}
}
