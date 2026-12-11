package ssh

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/backend/hostproto"
	"github.com/parallelworks/meridian/backend/ssh/internal/sshconn"
	"github.com/parallelworks/meridian/problems"
)

var _ backend.Forwarder = (*Batch)(nil)

// Endpoint returns where m's workers reach the coordinator from its
// cluster's compute nodes: over TLS, at the addresses of the address file
// that m's relay writes on its login node, in the home the cluster's nodes
// share (hostproto.Paths' Batch), named by m's key, as a batch.Driver of
// the coordinator's own login node names its own.
func (b *Batch) Endpoint(ctx context.Context, m *backend.Member) (backend.Endpoint, error) {
	t, err := b.target(m)
	if err != nil {
		return backend.Endpoint{}, err
	}
	key, err := b.MemberKey(m)
	if err != nil {
		return backend.Endpoint{}, err
	}
	_, h, err := b.ssh.learned(ctx, t)
	if err != nil {
		return backend.Endpoint{}, err
	}
	file, err := relayFile(h, key)
	if err != nil {
		return backend.Endpoint{}, err
	}
	return backend.Endpoint{AddressFile: file}, nil
}

// relayFile returns the address file of the relay of the members whose key
// is key, on the login node h: in its batch directory's relays/.
func relayFile(h *host, key string) (string, error) {
	dir := h.hello.Paths.Batch
	if !path.IsAbs(dir) {
		return "", fmt.Errorf("ssh: meridian host's batch directory %q isn't absolute", dir)
	}
	return path.Join(dir, batch.RelaysDir, key+".json"), nil
}

// Connect returns m's endpoint (Endpoint), and nothing to close: the
// coordinator listens there through Forward, as a backend.Forwarder's
// does, and calls no Connect of it.
func (b *Batch) Connect(ctx context.Context, m *backend.Member, _ backend.Endpoint) (backend.Endpoint, io.Closer, error) {
	e, err := b.Endpoint(ctx, m)
	return e, nopCloser{}, err
}

// Forward listens for m's workers on its login node: it asks sshd there to
// listen on a socket in the login node's sockets directory, named by m's
// key, and forward its connections over the pool's connection, as the
// Driver's Forward does for a host's workers (ssh_forwarding_refused where
// sshd won't); and runs meridian host relay in a session of the same
// connection, which listens on the login node's private addresses, writes
// them to m's address file (Endpoint), and passes each connection of m's
// workers on to the socket. It returns once the relay listens, a listener
// of the socket's connections, which ends once the relay ends, or the
// forwarding does, as with the connection, and whose Close ends both, the
// relay first, which removes its address file as it ends. A relay that
// can't listen, as on a login node without a private address, is its
// problem (scheduler_relay_no_address). What fails on a connection the
// pool kept that had closed is tried once more, as Forward's is.
func (b *Batch) Forward(ctx context.Context, m *backend.Member) (net.Listener, error) {
	t, err := b.target(m)
	if err != nil {
		return nil, err
	}
	key, err := b.MemberKey(m)
	if err != nil {
		return nil, err
	}
	hm, err := schedulerMember(m)
	if err != nil {
		return nil, err
	}
	l, _, err := retryClosed(ctx, func() (net.Listener, *sshconn.Conn, error) {
		return b.forward(ctx, t, hm, key)
	}, notProblem)
	return l, err
}

// forward is Forward, once, of the member hm, as meridian host is given
// it, whose target is t and whose key is key, over the pool's connection
// to t, which it returns too, once it has it: the listener of the
// socket, which ends with the relay, once the relay says it listens. It
// starts meridian host relay first, in one of the connection's sessions
// held for long (sshconn.Conn.HeldScript), and only then forwards the
// socket and asks the relay to listen: a connection that holds as many
// relays as it may already is the member's problem, member_setting_invalid
// of its relay (relays), before anything is forwarded.
func (b *Batch) forward(ctx context.Context, t sshconn.Target, hm *backend.Member, key string) (net.Listener, *sshconn.Conn, error) {
	conn, h, err := b.ssh.learned(ctx, t)
	if err != nil {
		return nil, nil, err
	}
	socket, err := socketIn(h, strings.TrimPrefix(key, "batch-"))
	if err != nil {
		return nil, conn, err
	}
	// The relay's session lives as long as its listener, whatever ctx
	// does once forward has returned; but it is opened within relayOpen,
	// as sshd may never open one where its MaxSessions are taken, and the
	// holder's ctx has no deadline: then it is an error, after which the
	// holder forwards again, after a while.
	rctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, cancel)
	opening := time.AfterFunc(relayOpen, cancel)
	sc, err := conn.HeldScript(rctx, helperScript(h.binary.Path, hostproto.OpRelay))
	if !opening.Stop() && err == nil {
		_ = sc.Close()
		err = context.Canceled
	}
	if err != nil {
		stop()
		cancel()
		switch {
		case errors.Is(err, sshconn.ErrHeldFull):
			return nil, conn, relaysProblem(hm)
		case ctx.Err() == nil && rctx.Err() != nil:
			return nil, conn, &unsentError{fmt.Errorf("ssh: no session for a relay opened within %v: %w", relayOpen, err)}
		case ctx.Err() == nil:
			b.ssh.drop(conn, h)
		}
		return nil, conn, &unsentError{err}
	}
	fl, err := listenUnix(ctx, conn, t, socket)
	if err != nil {
		stop()
		_ = sc.Close()
		cancel()
		return nil, conn, err
	}
	msg, err := converse(rctx, sc, t.Host, hostproto.OpRelay, &hostproto.Request{Member: hm, Relay: &hostproto.Relay{Socket: socket, Key: key}}, true)
	if !stop() && err == nil {
		err = ctx.Err()
	}
	if err == nil && (msg.Relay == nil || len(msg.Relay.Addresses) == 0) {
		err = errors.New("ssh: meridian host's relay said nowhere it listens")
	}
	if err != nil {
		_ = sc.Close()
		cancel()
		_ = fl.Close()
		if msg == nil && ctx.Err() == nil {
			b.ssh.drop(conn, h)
		}
		return nil, conn, err
	}
	b.relays.add(conn, key)
	l := &relayListener{Listener: fl, sc: sc, cancel: cancel, ended: make(chan struct{}), release: func() { b.relays.remove(conn, key) }}
	go l.watch()
	return l, conn, nil
}

// relayOpen is how long forward waits for sshd to open a relay's session.
// It is a variable a test shortens.
var relayOpen = 30 * time.Second

// relaysProblem is the problem of the member m, whose relay would be one
// more than its login node's connection runs (sshconn.MaxHeld).
func relaysProblem(m *backend.Member) error {
	return problems.MemberSettingInvalid.Problem(problems.Params{"member": m.Name, "key": "relay", "reason": "relays"})
}

// relaySet is the members' keys whose relays run on each of the pool's
// connections, as the Batch forwards them, which Probe asks of.
type relaySet struct {
	mu   sync.Mutex
	keys map[*sshconn.Conn]map[string]int
}

func (s *relaySet) add(conn *sshconn.Conn, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.keys == nil {
		s.keys = map[*sshconn.Conn]map[string]int{}
	}
	if s.keys[conn] == nil {
		s.keys[conn] = map[string]int{}
	}
	s.keys[conn][key]++
}

func (s *relaySet) remove(conn *sshconn.Conn, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.keys[conn][key]--; s.keys[conn][key] <= 0 {
		delete(s.keys[conn], key)
	}
	if len(s.keys[conn]) == 0 {
		delete(s.keys, conn)
	}
}

// room reports whether a relay of the members whose key is key runs on
// conn, or another can: fewer than sshconn.MaxHeld run there.
func (s *relaySet) room(conn *sshconn.Conn, key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := s.keys[conn]
	return keys[key] > 0 || len(keys) < sshconn.MaxHeld
}

// A nopCloser closes nothing: what Connect returns, for a member whose
// workers the coordinator serves through Forward.
type nopCloser struct{}

func (nopCloser) Close() error { return nil }

// relayEnd is how long a relay's listener waits, as it closes, for the
// relay to end once its input has, so that it has removed its address
// file before another relay of the members' can write it: then its session
// is closed.
const relayEnd = 5 * time.Second

// A relayListener is the listener of the socket a relay passes its
// members' workers' connections on to, which ends with the relay, sc.
type relayListener struct {
	net.Listener
	sc     *sshconn.Script
	cancel context.CancelFunc
	// ended is closed once the relay has ended, which err says why; and
	// release is called then, once.
	ended   chan struct{}
	release func()
	err     error
	once    sync.Once
}

// watch waits for the relay to end, which it says it does with a message
// of why, as one whose socket doesn't answer, or by ending its output; and
// then closes the socket's listener, which ends Accept, and the relay's
// session, which gives its place on the connection back at once, before
// the listener's holder closes it.
func (l *relayListener) watch() {
	m, err := readMessage(l.sc)
	switch {
	case err != nil:
		l.err = fmt.Errorf("ssh: meridian host relay ended: %w", err)
	case m.Problem != nil:
		l.err = m.Problem
	case m.Error != "":
		l.err = fmt.Errorf("ssh: meridian host relay: %s", problems.EscapeControl(m.Error))
	default:
		l.err = errors.New("ssh: meridian host relay ended")
	}
	close(l.ended)
	_ = l.Listener.Close()
	_ = l.sc.Close()
	l.release()
}

// Accept returns the next connection the socket forwards; once the
// relay has ended, why it did; and once the forwarding has, as with the
// connection, why, and the relay is ended too.
func (l *relayListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		return c, nil
	}
	select {
	case <-l.ended:
		return nil, l.err
	default:
	}
	_ = l.Close()
	return nil, err
}

// Close ends the relay, which removes its address file, if it is still
// its own, waiting relayEnd for it at most; and then the socket's
// forwarding, and the relay's session.
func (l *relayListener) Close() error {
	l.once.Do(func() {
		_ = l.sc.CloseWrite()
		timer := time.NewTimer(relayEnd)
		select {
		case <-l.ended:
		case <-timer.C:
		}
		timer.Stop()
		_ = l.sc.Close()
		l.cancel()
		<-l.ended
		_ = l.Listener.Close()
	})
	return nil
}
