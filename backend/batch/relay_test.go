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
	"fmt"
	"io"
	"io/fs"
	"math/big"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/parallelworks/meridian/workerapi"
)

// A relayRig is a member's listener, under a key, as meridian host relay
// listens with, and a coordinator: a TLS server on a Unix socket, as the
// one an SSH connection forwards, which says back each line a connection
// sends, until it ends, or, where hangUp is set, the first alone, and
// then closes the connection; and counts the connections it accepts.
type relayRig struct {
	key, socket string
	file        string
	l           net.Listener
	addresses   []string
	accepted    atomic.Int32
	hangUp      atomic.Bool
	// limit, where it is set, holds the connections that haven't sent a
	// line yet, as the coordinator's own listener holds those that
	// haven't sent a request (workerapisrv's connSet): past its most, a
	// new one closes the one that has waited longest, once it has waited
	// its grace, and until then waits.
	limit       atomic.Pointer[waitingSet]
	coordinator net.Listener
	cert        *x509.Certificate
	tls         *tls.Config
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
	r.cert, r.tls = leaf, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}
	r.listenCoordinator(t)
	return r
}

// listenCoordinator has the rig's coordinator listen on a new socket at
// the rig's path, as a coordinator that forwards the members' socket
// again does, once the one there is removed.
func (r *relayRig) listenCoordinator(t *testing.T) {
	t.Helper()
	_ = os.Remove(r.socket)
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", r.socket)
	if err != nil {
		t.Fatal(err)
	}
	r.coordinator = ln
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			limit := r.limit.Load()
			if limit != nil && !limit.add(c) {
				_ = c.Close()
				continue
			}
			r.accepted.Add(1)
			go func() {
				defer c.Close()
				if limit != nil {
					defer limit.remove(c)
				}
				tc := tls.Server(c, r.tls)
				buf := make([]byte, 64)
				for {
					n, err := tc.Read(buf)
					if err != nil {
						return
					}
					if limit != nil {
						limit.remove(c)
					}
					if _, err := tc.Write(buf[:n]); err != nil || r.hangUp.Load() {
						return
					}
				}
			}()
		}
	}()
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

// serve serves the rig's listener with re, and returns what Serve returned
// once it has, on a channel.
func (r *relayRig) serve(ctx context.Context, re *Relayer) <-chan error {
	re.Name, re.Socket = RelayName(r.key), r.socket
	done := make(chan error, 1)
	go func() { done <- re.Serve(ctx, r.l) }()
	return done
}

// connect connects to the relay over TLS, asking for name, as a worker
// does, and returns the connection, once it has checked it reached the
// coordinator, whose key it checks, and which said back a line.
func (r *relayRig) connect(t *testing.T, name string) (*tls.Conn, error) {
	t.Helper()
	d := &tls.Dialer{Config: &tls.Config{MinVersion: tls.VersionTLS13, ServerName: name, InsecureSkipVerify: true}} //nolint:gosec // the coordinator's key is checked below
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	nc, err := d.DialContext(ctx, "tcp", r.addresses[0])
	if err != nil {
		return nil, err
	}
	c := nc.(*tls.Conn)
	if !c.ConnectionState().PeerCertificates[0].Equal(r.cert) {
		c.Close()
		return nil, errors.New("another key")
	}
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(c, "hello\n"); err != nil {
		c.Close()
		return nil, err
	}
	buf := make([]byte, 64)
	n, err := c.Read(buf)
	if err != nil || string(buf[:n]) != "hello\n" {
		c.Close()
		return nil, fmt.Errorf("the coordinator said %q, %w", buf[:n], err)
	}
	_ = c.SetDeadline(time.Time{})
	return c, nil
}

// dial is connect, of a connection it closes once the coordinator has
// said back its line, which it returns.
func (r *relayRig) dial(t *testing.T, name string) (string, error) {
	t.Helper()
	c, err := r.connect(t, name)
	if err != nil {
		return "", err
	}
	c.Close()
	return "hello\n", nil
}

// idle connects to the relay, and sends nothing, as a program that holds
// a place does.
func (r *relayRig) idle(t *testing.T) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", r.addresses[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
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
	done := r.serve(ctx, &Relayer{})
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
// at once, of those whose ClientHellos name the members' server: one more
// is closed once its ClientHello is read; connections that send nothing
// take none of those places; and once one it passes on ends, the next
// passes.
func TestRelayCap(t *testing.T) {
	t.Parallel()
	r := newRelayRig(t)
	r.serve(t.Context(), &Relayer{Max: 2})
	for range 4 {
		r.idle(t)
	}
	var held []*tls.Conn
	for range 2 {
		c, err := r.connect(t, RelayName(r.key))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		held = append(held, c)
	}
	if _, err := r.dial(t, RelayName(r.key)); err == nil {
		t.Error("a connection past the most passed")
	}
	held[0].Close()
	waitFor(t, func() bool {
		_, err := r.dial(t, RelayName(r.key))
		return err == nil
	})
}

// TestRelayWaiting checks that connections that send nothing can't keep a
// worker out: of twice as many as the relay holds while they wait for
// their ClientHellos, each opened again as it is closed, the relay closes
// the one that has waited longest once it has waited its grace, and a
// worker's connection, which sends its ClientHello at once, passes within
// it.
func TestRelayWaiting(t *testing.T) {
	t.Parallel()
	r := newRelayRig(t)
	const most = 4
	r.serve(t.Context(), &Relayer{MaxWaiting: most, grace: 200 * time.Millisecond})
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	var wg sync.WaitGroup
	defer wg.Wait()
	defer stop()
	for range 2 * most {
		wg.Go(func() {
			for ctx.Err() == nil {
				c, err := (&net.Dialer{}).DialContext(ctx, "tcp", r.addresses[0])
				if err != nil {
					continue
				}
				// Held until the relay closes it, or the test ends.
				stopRead := context.AfterFunc(ctx, func() { _ = c.Close() })
				_, _ = c.Read(make([]byte, 1))
				stopRead()
				_ = c.Close()
			}
		})
	}
	// The holders fill the relay's places first.
	time.Sleep(100 * time.Millisecond) //nolint:forbidigo // the holders' connections being accepted, which nothing signals
	for range 5 {
		start := time.Now()
		if _, err := r.dial(t, RelayName(r.key)); err != nil {
			t.Fatalf("a worker's connection among connections that send nothing: %v", err)
		}
		if took := time.Since(start); took > 2*time.Second {
			t.Errorf("a worker's connection passed after %v", took)
		}
	}
}

// TestRelayEnded checks that a connection the relay passes on, whose
// coordinator's side has ended, gives up its place soon, though its
// client sends nothing more and holds it open, so that clients that hold
// such connections can't keep the members' workers out.
func TestRelayEnded(t *testing.T) {
	t.Parallel()
	r := newRelayRig(t)
	r.hangUp.Store(true)
	r.serve(t.Context(), &Relayer{Max: 1})
	held, err := r.connect(t, RelayName(r.key))
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	start := time.Now()
	waitFor(t, func() bool {
		_, err := r.dial(t, RelayName(r.key))
		return err == nil
	})
	// Within closedWait, a second, which relayedFor counts on.
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("the place of a connection the coordinator ended was given up after %v", took)
	}
}

// TestRelayBounds checks that a relay's bounds are made of the
// coordinator's own listener's: as many waiting connections as it holds,
// and three times as many passed on, room for those it holds, those it
// has closed within the last second, and those waiting for it to take
// them, so that its bound decides.
func TestRelayBounds(t *testing.T) {
	t.Parallel()
	if MaxWaiting != workerapi.MaxConnections || MaxRelayed != relayedFor(workerapi.MaxConnections) || MaxRelayed < 3*workerapi.MaxConnections {
		t.Errorf("a relay holds %d waiting, and passes %d on, of a listener's %d", MaxWaiting, MaxRelayed, workerapi.MaxConnections)
	}
}

// TestRelayCoordinatorDecides checks that connections that ask for the
// members' name, and then send nothing, can't keep a worker out where the
// coordinator closes them, as its own listener does once it holds as many
// as it may: of three times as many as the coordinator holds, each opened
// again as it is closed, the relay passes on as many as relayedFor says,
// enough that the coordinator sees new ones, and closes those that wait,
// whose places the relay gives up within a second; and a worker's
// connection passes.
func TestRelayCoordinatorDecides(t *testing.T) {
	t.Parallel()
	r := newRelayRig(t)
	const most = 2
	r.limit.Store(newWaitingSet(most, 300*time.Millisecond))
	r.serve(t.Context(), &Relayer{Max: relayedFor(most)})
	ctx, stop := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer stop()
	for range 3 * most {
		wg.Go(func() {
			for ctx.Err() == nil {
				c, err := (&net.Dialer{}).DialContext(ctx, "tcp", r.addresses[0])
				if err != nil {
					continue
				}
				// The ClientHello of the members' name, and nothing after.
				_ = tls.Client(c, &tls.Config{MinVersion: tls.VersionTLS13, ServerName: RelayName(r.key), InsecureSkipVerify: true}).HandshakeContext(ctx) //nolint:gosec // a client that holds a place
				stopRead := context.AfterFunc(ctx, func() { _ = c.Close() })
				_, _ = c.Read(make([]byte, 1))
				stopRead()
				_ = c.Close()
			}
		})
	}
	time.Sleep(200 * time.Millisecond) //nolint:forbidigo // the holders' connections being passed on, which nothing signals
	deadline := time.Now().Add(20 * time.Second)
	for {
		if _, err := r.dial(t, RelayName(r.key)); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("a worker's connection didn't pass among connections that ask for the members' name and send nothing")
		}
	}
}

// clientHello returns the ClientHello a worker's TLS sends first, asking
// for name.
func clientHello(t *testing.T, name string) []byte {
	t.Helper()
	near, far := net.Pipe()
	defer far.Close()
	go func() {
		defer near.Close()
		_ = tls.Client(near, &tls.Config{MinVersion: tls.VersionTLS13, ServerName: name, InsecureSkipVerify: true}).HandshakeContext(t.Context()) //nolint:gosec // never answered
	}()
	head := make([]byte, 5)
	if _, err := io.ReadFull(far, head); err != nil {
		t.Fatal(err)
	}
	body := make([]byte, int(head[3])<<8|int(head[4]))
	if _, err := io.ReadFull(far, body); err != nil {
		t.Fatal(err)
	}
	return append(head, body...)
}

// TestRelayHoldsUntilAnswered checks that a relay passes nothing of a
// client's on to the coordinator but its ClientHello until the coordinator
// has answered, so that a connection the coordinator holds, as one it has
// no room for yet, holds no more of the coordinator's memory than that,
// whatever the client sends; that it passes the rest on once the
// coordinator answers; and that a connection the coordinator doesn't
// answer within answerWait is closed.
func TestRelayHoldsUntilAnswered(t *testing.T) {
	t.Parallel()
	r := newRelayRig(t)
	// A coordinator that reads what it is sent, and says nothing until it
	// is told to answer.
	_ = r.coordinator.Close()
	_ = os.Remove(r.socket)
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", r.socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	var got atomic.Int64
	answer := make(chan struct{})
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		go func() {
			select {
			case <-answer:
				_, _ = c.Write([]byte{0x16})
			case <-t.Context().Done():
			}
		}()
		buf := make([]byte, 64<<10)
		for {
			n, err := c.Read(buf)
			got.Add(int64(n))
			if err != nil {
				return
			}
		}
	}()
	r.serve(t.Context(), &Relayer{answerWait: time.Minute})
	hello := clientHello(t, RelayName(r.key))
	c, err := net.Dial("tcp", r.addresses[0])
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	const more = 4 << 20
	go func() {
		_ = c.SetWriteDeadline(time.Now().Add(30 * time.Second))
		_, _ = c.Write(append(hello, make([]byte, more)...))
	}()
	waitFor(t, func() bool { return got.Load() >= int64(len(hello)) })
	time.Sleep(500 * time.Millisecond) //nolint:forbidigo // what more the relay would pass on, which nothing signals
	if n := got.Load(); n != int64(len(hello)) {
		t.Fatalf("the relay passed on %d bytes before the coordinator answered, of a ClientHello of %d", n, len(hello))
	}
	close(answer)
	waitFor(t, func() bool { return got.Load() == int64(len(hello))+more })

	// A connection the coordinator doesn't answer is closed.
	r2 := newRelayRig(t)
	_ = r2.coordinator.Close()
	_ = os.Remove(r2.socket)
	silent, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", r2.socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = silent.Close() })
	go func() {
		for {
			c, err := silent.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = c.Close() })
		}
	}()
	r2.serve(t.Context(), &Relayer{answerWait: 300 * time.Millisecond})
	c2, err := net.Dial("tcp", r2.addresses[0])
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	if _, err := c2.Write(hello); err != nil {
		t.Fatal(err)
	}
	_ = c2.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := c2.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Errorf("a connection the coordinator didn't answer: %v", err)
	}
}

// TestHelloLen checks which of what a relay read with a ClientHello are
// its records: one, or several a ClientHello is split into, with what
// came after them left; or all, where they can't be told.
func TestHelloLen(t *testing.T) {
	t.Parallel()
	hello := clientHello(t, "x.meridian.invalid")
	msg := hello[5:]
	record := func(b []byte) []byte { return append([]byte{22, 3, 1, byte(len(b) >> 8), byte(len(b))}, b...) }
	split := append(record(msg[:100]), record(msg[100:])...)
	for _, tc := range []struct {
		name string
		read []byte
		want int
	}{
		{"alone", hello, len(hello)},
		{"with more", append(slices.Clone(hello), 1, 2, 3), len(hello)},
		{"split", append(slices.Clone(split), 9, 9), len(split)},
		{"cut", hello[:len(hello)-1], len(hello) - 1},
		{"not a handshake", []byte{23, 3, 3, 0, 1, 0}, 6},
	} {
		if got := helloLen(tc.read); got != tc.want {
			t.Errorf("%s: %d, want %d", tc.name, got, tc.want)
		}
	}
}

// TestRelaySocketReplaced checks that a relay ends once another socket
// has taken the place of the one it passes connections on to, as when
// the coordinator forwards the members' socket again, saying so, and
// removes its address file.
func TestRelaySocketReplaced(t *testing.T) {
	t.Parallel()
	r := newRelayRig(t)
	done := r.serve(t.Context(), &Relayer{check: 20 * time.Millisecond})
	if _, err := r.dial(t, RelayName(r.key)); err != nil {
		t.Fatal(err)
	}
	_ = r.coordinator.Close()
	// The coordinator forwards a socket again only after the round trips
	// of SSH and a backoff, never within a tick of the clock a socket's
	// times come from (sameSocket).
	time.Sleep(50 * time.Millisecond) //nolint:forbidigo // a socket bound again later than a tick of the system's clock
	r.listenCoordinator(t)
	select {
	case err := <-done:
		if !errors.Is(err, ErrCoordinatorGone) {
			t.Errorf("Serve ended with %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Serve didn't end once another socket took the place of its own")
	}
	if _, err := os.Lstat(r.file); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the address file of a relay that ended: %v", err)
	}
}

// TestRelayCoordinatorGone checks that a relay ends once the socket it
// passes connections on to doesn't answer, as a connection that would
// pass finds, saying so, and removes its address file.
func TestRelayCoordinatorGone(t *testing.T) {
	t.Parallel()
	r := newRelayRig(t)
	done := r.serve(t.Context(), &Relayer{})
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
