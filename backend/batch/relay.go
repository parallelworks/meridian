package batch

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/parallelworks/meridian/internal/fileid"
	"github.com/parallelworks/meridian/workerapi"
)

// MaxRelayed is the most connections a Relayer passes on at once, once
// their ClientHellos have named the members' server (relayedFor): more
// than the coordinator's listener of the members holds, so that its
// bound, which knows which connections wait for a request, decides which
// go, and not the relay's, which doesn't. It bounds the channels the
// coordinator's SSH connection carries for the relay too. One past it is
// closed once its ClientHello is read.
const MaxRelayed = 3 * workerapi.MaxConnections

// relayedFor is how many connections a relay passes on at once to a
// listener that holds most, as MaxRelayed is of the coordinator's, which
// holds workerapi.MaxConnections of a scheduler's member, whatever it is
// set to hold of others: three times as many. Past most, the listener
// closes one that has waited a second for a request for each it takes,
// so at most most of them a second, each of which the relay closes too
// within closedWait, a second, and the time it takes the close to cross
// the SSH connection: so most more at most are closing at once, and most
// more are left for the connections the relay has passed on that wait to
// be taken, which it takes, in order, as it makes room
// (workerapisrv's memberListener), so that a worker's is taken in turn,
// as at the system's queue of a TCP listener's connections. Twice as many
// would leave nothing for those, nor for a close that takes longer to
// cross than a second's evictions.
func relayedFor(most int) int { return 3 * most }

// MaxWaiting is the most connections a Relayer holds at once that haven't
// sent their ClientHello yet: as many as the coordinator's own listener
// holds (workerapi.MaxConnections). Past it, the one that has waited
// longest is closed, once it has waited waitingGrace, to make room for the
// next, rather than the next refused (waitingSet): any user of the login
// node can connect to the relay's port, and connections that send nothing
// must not keep a worker out. So, as at the coordinator's own listener, a
// relay takes up to MaxWaiting new connections a second however many send
// nothing, and those that come faster wait in the system's queue of
// connections to accept, which it empties as fast. Each one waiting can
// hold up to maxHello of its ClientHello: 16 MiB at most in all.
const MaxWaiting = workerapi.MaxConnections

// What a Relayer reads of a connection before it passes it on: its TLS
// ClientHello, at most maxHello bytes of it, within helloWait, which a
// worker sends as soon as it has connected, from a node of the cluster's
// own network: so a few seconds are a slow network's worth, and each
// connection that sends nothing holds its place among the waiting no
// longer.
const (
	maxHello  = 16 << 10
	helloWait = 3 * time.Second
)

// waitingGrace is how long a connection that hasn't sent its ClientHello
// keeps its place among the waiting once they are MaxWaiting: time
// enough for a worker that has just connected to send it, as the
// coordinator's own listener gives a connection to send its request
// (workerapisrv's connSet).
const waitingGrace = time.Second

// How long a relayed connection's other side may go on once one has
// ended, before both are closed: closedWait once the coordinator's side
// has, as it does closing an idle connection, or one it closes to make
// room for another, whose client has nothing more to send it, and has
// been sent all it said, so that the place goes within a second, as
// relayedFor counts on; and endWait once the client's has, while the
// coordinator may still answer. A worker closes its side as soon as it
// reads the end of the coordinator's, so only a client that doesn't, as
// one that holds a place, waits so long. No bound is set on a connection
// both of whose sides go on, which a worker's long poll of the
// coordinator holds idle for as long as it waits.
const (
	closedWait = time.Second
	endWait    = 5 * time.Second
)

// socketCheck is how often a Relayer checks that the socket at its path
// is still the one it started with.
const socketCheck = 5 * time.Second

// A Relayer passes the connections that a member's listener accepts on a
// login node (Driver.Listen) on to the coordinator, on another machine,
// at a Unix socket that the coordinator's SSH connection forwards there:
// meridian host relay's. It reads each connection's TLS ClientHello, and
// passes on only one whose server name is the members' (RelayName), which
// their workers ask for, as a port scan doesn't: a filter that keeps such
// programs from opening channels on the SSH connection, not
// authentication, which the coordinator's key, and the attempt's token,
// are. It decrypts nothing, and holds no secret: TLS ends at the
// coordinator.
type Relayer struct {
	// Name is the server's name the members' workers ask for.
	Name string
	// Socket is the path of the socket the coordinator's SSH connection
	// forwards.
	Socket string
	// Max is the most connections it passes on at once: MaxRelayed for
	// 0; and MaxWaiting the most it holds that haven't sent their
	// ClientHello yet: MaxWaiting for 0.
	Max, MaxWaiting int

	// grace, closedWait, endWait, check and answerWait are waitingGrace,
	// closedWait, endWait, socketCheck and answerWait, for 0, which a test
	// shortens.
	grace, closedWait, endWait, check, answerWait time.Duration
}

// ErrCoordinatorGone is Serve's error once the socket it passes
// connections on to doesn't answer, as one whose forwarding has ended
// that sshd left, or one that has gone, or another has taken the place
// of.
var ErrCoordinatorGone = errors.New("batch: the coordinator's socket doesn't answer")

// Serve passes on the connections l accepts, as the Relayer says, until ctx
// is done, l fails, or the socket doesn't answer (ErrCoordinatorGone), and
// returns why; it closes l, and every connection it holds, as it returns.
// It finds that the socket doesn't answer as it dials it, and, every
// socketCheck, once the socket at its path isn't the one it started with,
// as when the coordinator forwarded the members' socket again, which
// removes the one there first: then another relay passes the members'
// connections on, and this one ends rather than write over its address
// file. It doesn't look at the socket otherwise, since a dial that would
// only look would reach the coordinator as a connection of its own: a
// relay whose coordinator has gone, and whose session and socket haven't,
// holds its port, and passes nothing on, until a worker connects, or its
// session ends.
func (r *Relayer) Serve(ctx context.Context, l net.Listener) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stop := context.AfterFunc(ctx, func() { _ = l.Close() })
	defer stop()
	started, err := os.Lstat(r.Socket)
	if err != nil {
		_ = l.Close()
		return fmt.Errorf("%w: %w", ErrCoordinatorGone, err)
	}
	waiting := newWaitingSet(or(r.MaxWaiting, MaxWaiting), orTime(r.grace, waitingGrace))
	stopWaiting := context.AfterFunc(ctx, waiting.close)
	defer stopWaiting()
	slots := make(chan struct{}, or(r.Max, MaxRelayed))
	var wg sync.WaitGroup
	defer wg.Wait()
	defer waiting.close()
	wg.Go(func() {
		if err := r.watchSocket(ctx, started); err != nil {
			cancel(err)
		}
	})
	for {
		c, err := l.Accept()
		if err != nil {
			_ = l.Close()
			cancel(err)
			return context.Cause(ctx)
		}
		if !waiting.add(c) {
			_ = c.Close()
			continue
		}
		wg.Go(func() {
			if err := r.pass(ctx, c, waiting, slots); err != nil {
				cancel(err)
			}
		})
	}
}

// or is n, or else otherwise for 0 or less.
func or(n, otherwise int) int {
	if n <= 0 {
		return otherwise
	}
	return n
}

// orTime is d, or else otherwise for 0 or less.
func orTime(d, otherwise time.Duration) time.Duration {
	if d <= 0 {
		return otherwise
	}
	return d
}

// watchSocket returns ErrCoordinatorGone once the socket at the Relayer's
// path isn't started, the one it started with, as it finds every check,
// or nil once ctx is done.
func (r *Relayer) watchSocket(ctx context.Context, started fs.FileInfo) error {
	t := time.NewTicker(orTime(r.check, socketCheck))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		now, err := os.Lstat(r.Socket)
		switch {
		case err != nil && errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("%w: %w", ErrCoordinatorGone, err)
		case err == nil && !sameSocket(started, now):
			return fmt.Errorf("%w: another socket is at %s", ErrCoordinatorGone, r.Socket)
		}
	}
}

// sameSocket reports whether a and b are the same socket: of the same
// device and inode, and, where the system says them, its status last
// changed at the same time (fileid.ID), or else, where it doesn't, of the
// same device and inode alone (os.SameFile). A filesystem can give a
// socket bound again at a path the inode of the one removed from it, as
// ext4 does at once, so the inode alone can't tell the two apart; the
// time the socket's status last changed, which a connection to it doesn't
// change, does, but for one bound again within a tick of the clock the
// system stamps it by, a few milliseconds at most, which the coordinator,
// forwarding again after SSH's round trips and a backoff, never is; the
// address file's rule holds then (Driver.Listen).
func sameSocket(a, b fs.FileInfo) bool {
	ia, okA := fileid.Of(a)
	ib, okB := fileid.Of(b)
	if okA && okB {
		return ia == ib
	}
	return os.SameFile(a, b)
}

// pass passes c on, once its ClientHello names the Relayer's server, and
// there is a slot for it, to the socket, with what was read of it, and
// copies what either sends to the other, until both have ended, or ctx is
// done. c is among the waiting until its ClientHello is read. It returns
// ErrCoordinatorGone where the socket doesn't answer, and otherwise nil:
// what goes wrong with one connection is its own.
func (r *Relayer) pass(ctx context.Context, c net.Conn, waiting *waitingSet, slots chan struct{}) error {
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	defer stop()
	hello, name := readHello(ctx, c)
	waiting.remove(c)
	if hello == nil || name != r.Name {
		return nil
	}
	select {
	case slots <- struct{}{}:
	default:
		return nil
	}
	defer func() { <-slots }()
	var d net.Dialer
	up, err := d.DialContext(ctx, "unix", r.Socket)
	if err != nil {
		if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%w: %w", ErrCoordinatorGone, err)
		}
		return nil
	}
	defer up.Close()
	stopUp := context.AfterFunc(ctx, func() { _ = up.Close() })
	defer stopUp()
	// The ClientHello alone, of what was read with it, goes first: nothing
	// more of the client's is passed on until the coordinator has
	// answered (answer).
	n := helloLen(hello)
	if _, err := up.Write(hello[:n]); err != nil {
		return nil
	}
	if !r.answer(c, up) {
		return nil
	}
	if _, err := up.Write(hello[n:]); err != nil {
		return nil
	}
	// ended says which side ended first: the coordinator's, true, or the
	// client's.
	ended := make(chan bool, 2)
	var wg sync.WaitGroup
	wg.Go(func() { copyHalf(up, c); ended <- false })
	wg.Go(func() { copyHalf(c, up); ended <- true })
	wait := orTime(r.endWait, endWait)
	if <-ended {
		wait = orTime(r.closedWait, closedWait)
	}
	deadline := time.Now().Add(wait)
	_ = c.SetDeadline(deadline)
	_ = up.SetDeadline(deadline)
	wg.Wait()
	return nil
}

// answer waits for the coordinator's first bytes on up, within
// answerWait, and passes them on to the client, c, reporting whether it
// has: only then does the client's side copy what more the client sends.
// A worker's TLS sends nothing between its ClientHello and the server's
// answer, its ServerHello or a HelloRetryRequest, before which Go's TLS
// client only reads, and sends no early data but over QUIC; but a client
// that sends more meanwhile would have it held for it: the coordinator
// takes each connection the SSH connection gives it at once, and holds
// it until it has room for it, and each channel of an SSH connection
// takes up to 2 MiB of what the far end sends before the near end reads
// it. Held here, what a client sends waits in the system's buffer of its
// connection, and the coordinator holds at most its ClientHello. The
// coordinator answers as soon as it has taken the connection, and read
// its ClientHello, which it does within its time for a request's headers;
// a connection it hasn't answered within answerWait, as long as a worker
// gives a handshake (workerapi.DialTimeout), has no worker waiting on it,
// and is closed, as one ctx ends is.
func (r *Relayer) answer(c, up net.Conn) bool {
	_ = up.SetReadDeadline(time.Now().Add(orTime(r.answerWait, answerWait)))
	// Any of the answer will do: the copy after it passes on the rest.
	first := make([]byte, 4<<10)
	n, _ := up.Read(first)
	_ = up.SetReadDeadline(time.Time{})
	if n == 0 {
		return false
	}
	_, err := c.Write(first[:n])
	return err == nil
}

// helloLen returns how many bytes of read, what a relay read of a
// connection as crypto/tls's parser read its ClientHello, are the
// records of the ClientHello: those of the handshake, up to the end of
// the one that ends the ClientHello's message; or all of them, where they
// can't be told, which is no more than maxHello.
func helloLen(read []byte) int {
	const (
		recordHeader    = 5
		handshake       = 22
		handshakeHeader = 4
	)
	var msg []byte
	for at := 0; at+recordHeader <= len(read); {
		if read[at] != handshake {
			break
		}
		end := at + recordHeader + (int(read[at+3])<<8 | int(read[at+4]))
		if end > len(read) {
			break
		}
		msg = append(msg, read[at+recordHeader:end]...)
		at = end
		if len(msg) >= handshakeHeader && len(msg) >= handshakeHeader+(int(msg[1])<<16|int(msg[2])<<8|int(msg[3])) {
			return at
		}
	}
	return len(read)
}

// answerWait is how long a relay waits for the coordinator to answer a
// connection it has passed on (Relayer.answer).
const answerWait = workerapi.DialTimeout

// copyHalf copies what from sends to to, until it ends, and then ends
// what to is sent, as it ended: a half-close, which a worker's connection
// and the coordinator's both take; or, where it fails, as at its
// deadline, closes both.
func copyHalf(to, from net.Conn) {
	_, err := io.Copy(to, from)
	if hc, ok := to.(interface{ CloseWrite() error }); ok && err == nil {
		_ = hc.CloseWrite()
		return
	}
	_ = to.Close()
	_ = from.Close()
}

// A waitingSet holds the connections a Relayer has accepted that haven't
// sent their ClientHello yet, at most max at once, each with when it was
// accepted. Past max, a new connection closes the one that has waited
// longest, once it has waited grace, rather than wait for one to send its
// ClientHello, or be refused, so that connections that send nothing can
// keep a worker out for grace at most; until one has waited that long, the
// new one waits. It keeps the contract of the coordinator's own listener's
// set of connections (workerapisrv's connSet), whose connections wait in
// turn for each request of theirs, as the HTTP server says, and so can't
// be shared with it without a package of its own for one rule of a few
// lines; it is written again here.
type waitingSet struct {
	max    int
	grace  time.Duration
	mu     sync.Mutex
	room   *sync.Cond
	held   map[net.Conn]time.Time
	closed bool
}

func newWaitingSet(most int, grace time.Duration) *waitingSet {
	w := &waitingSet{max: most, grace: grace, held: map[net.Conn]time.Time{}}
	w.room = sync.NewCond(&w.mu)
	return w
}

// add adds c, once there is room for it, and reports whether it did: not
// once the set is closed.
func (w *waitingSet) add(c net.Conn) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for !w.closed {
		if len(w.held) < w.max {
			w.held[c] = time.Now()
			return true
		}
		var oldest net.Conn
		for held, since := range w.held {
			if oldest == nil || since.Before(w.held[oldest]) {
				oldest = held
			}
		}
		if wait := w.grace - time.Since(w.held[oldest]); wait > 0 {
			// Woken once the one that has waited longest has waited grace,
			// unless one leaves first.
			t := time.AfterFunc(wait, w.wake)
			w.room.Wait()
			t.Stop()
			continue
		}
		delete(w.held, oldest)
		// Closed outside the lock: its reader removes it, which takes it.
		w.mu.Unlock()
		_ = oldest.Close()
		w.mu.Lock()
	}
	return false
}

// remove removes c, once its ClientHello is read, or it has failed to
// send one.
func (w *waitingSet) remove(c net.Conn) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.held[c]; ok {
		delete(w.held, c)
		w.room.Broadcast()
	}
}

// wake wakes an add that waits.
func (w *waitingSet) wake() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.room.Broadcast()
}

// close ends an add that waits, and every add after: the Relayer stops.
func (w *waitingSet) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	w.room.Broadcast()
}

// readHello reads c's TLS ClientHello, within helloWait, or until ctx is done, and returns what
// it read, which a TLS server reads from the connection first, and the
// server's name it asks for; or nil for a connection that sent no
// ClientHello, more than maxHello bytes before one, or none within
// helloWait. It reads it with crypto/tls's own parser, as the coordinator
// will, which stops once it has read the ClientHello, before anything of
// the handshake's own is computed; what that server writes, as the alert
// it sends when it stops, goes nowhere.
func readHello(ctx context.Context, c net.Conn) ([]byte, string) {
	_ = c.SetReadDeadline(time.Now().Add(helloWait))
	defer func() { _ = c.SetReadDeadline(time.Time{}) }()
	rec := &helloConn{Conn: c}
	var name string
	seen := false
	_ = tls.Server(rec, &tls.Config{
		GetConfigForClient: func(hi *tls.ClientHelloInfo) (*tls.Config, error) {
			name, seen = hi.ServerName, true
			return nil, errHelloRead
		},
	}).HandshakeContext(ctx)
	if !seen {
		return nil, ""
	}
	return rec.read, name
}

// errHelloRead stops readHello's TLS server once it has read the
// ClientHello.
var errHelloRead = errors.New("batch: the ClientHello is read")

// A helloConn is a connection that readHello's TLS server reads from: it
// keeps what it reads, maxHello bytes at most, writes nothing, and isn't
// closed by it.
type helloConn struct {
	net.Conn
	read []byte
}

func (h *helloConn) Read(p []byte) (int, error) {
	room := maxHello - len(h.read)
	if room <= 0 {
		return 0, errors.New("batch: a ClientHello longer than a relay reads")
	}
	n, err := h.Conn.Read(p[:min(len(p), room)])
	h.read = append(h.read, p[:n]...)
	return n, err
}

func (h *helloConn) Write(p []byte) (int, error) { return len(p), nil }
func (h *helloConn) Close() error                { return nil }
