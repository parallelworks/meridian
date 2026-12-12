package sshconn

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/parallelworks/foundation/problem"
	"golang.org/x/crypto/ssh"

	"github.com/parallelworks/meridian/internal/backoff"
)

// What a connection does by default: how often it asks its host whether
// it is alive, and how long the host has to answer before the connection
// is closed, which finds a connection that stopped carrying anything,
// without being closed, long before TCP would; and how many sessions it
// opens at once, fewer than sshd's default MaxSessions, 10.
const (
	DefaultKeepAlive        = 15 * time.Second
	DefaultKeepAliveTimeout = 10 * time.Second
	DefaultSessions         = 8
)

// MaxHeld is how many sessions a connection holds at once for as long as
// what runs in them lives (HeldScript), as a relay's, besides its
// Sessions for what ends once it has answered, so that those can't keep
// the rest from running: with DefaultSessions, sshd's default MaxSessions,
// 10, in all.
const MaxHeld = 2

// ErrHeldFull is HeldScript's error once the connection holds MaxHeld
// sessions already.
var ErrHeldFull = errors.New("sshconn: the connection holds as many long-lived sessions as it may")

// How long a session that sshd refused to open waits before it asks
// again: from refusedFirst, doubling, up to refusedMost.
const (
	refusedFirst = 100 * time.Millisecond
	refusedMost  = 5 * time.Second
)

// ErrClosed is the error of a connection closed by its user.
var ErrClosed = errors.New("sshconn: the connection is closed")

// ErrNotAlive is the error of a connection whose host didn't answer a
// keepalive in time.
var ErrNotAlive = errors.New("sshconn: the host stopped answering keepalives")

// ErrForwardingRefused is the error of a host that answered no when asked
// to listen on a Unix socket for the connection, as sshd does where
// AllowStreamLocalForwarding or DisableForwarding forbids it, or where it
// can't listen at the path.
var ErrForwardingRefused = errors.New("sshconn: the host refused to forward a Unix socket")

// A Conn is a connection to a host.
type Conn struct {
	client  *ssh.Client
	closers []func()
	notes   []*problem.Problem
	// timeout is how long the host has to answer a keepalive.
	timeout time.Duration
	// sessions has a value for each session open, but those held, which
	// held has; and tcp for each connection to an address open (DialTCP).
	sessions chan struct{}
	held     chan struct{}
	tcp      chan struct{}
	// done is closed once the connection is, and err says why.
	done     chan struct{}
	doneOnce sync.Once
	err      error
}

func newConn(client *ssh.Client, closers []func(), notes []*problem.Problem, interval, timeout time.Duration, sessions int) *Conn {
	c := &Conn{
		client: client, closers: closers, notes: notes, timeout: timeout,
		sessions: make(chan struct{}, sessions), held: make(chan struct{}, MaxHeld), tcp: make(chan struct{}, MaxTCPConns), done: make(chan struct{}),
	}
	go func() {
		err := client.Wait()
		if err == nil {
			err = errors.New("sshconn: the host closed the connection")
		}
		c.end(err)
	}()
	go c.keepAlive(interval)
	return c
}

// end closes the connection, for err, once.
func (c *Conn) end(err error) {
	c.doneOnce.Do(func() {
		c.err = err
		close(c.done)
		_ = c.client.Close()
		closeAll(c.closers)
	})
}

// keepAlive asks the host whether it is alive every interval, and closes
// the connection when it doesn't answer in time (ping).
func (c *Conn) keepAlive(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
		}
		if err := c.ping(); err != nil {
			c.end(err)
			return
		}
	}
}

// ping asks the host whether it is alive, and returns nil once it answers
// within the connection's timeout. Any answer will do: OpenSSH refuses the
// request, and so answers it. Otherwise it returns the request's error,
// ErrNotAlive when the host doesn't answer in time, or why the connection
// closed meanwhile.
func (c *Conn) ping() error {
	answered := make(chan error, 1)
	go func() {
		_, _, err := c.client.SendRequest("keepalive@openssh.com", true, nil)
		answered <- err
	}()
	wait := time.NewTimer(c.timeout)
	defer wait.Stop()
	select {
	case err := <-answered:
		return err
	case <-wait.C:
		return ErrNotAlive
	case <-c.done:
		return c.err
	}
}

// Notes are what is worth knowing about how the connection was made, such
// as a config there was no ssh client to read (problems.SSHConfigNotRead).
func (c *Conn) Notes() []*problem.Problem { return c.notes }

// Done is closed once the connection is.
func (c *Conn) Done() <-chan struct{} { return c.done }

// Err says why the connection closed, or is nil while it is open.
func (c *Conn) Err() error {
	select {
	case <-c.done:
		return c.err
	default:
		return nil
	}
}

// Close closes the connection, and what it was made through.
func (c *Conn) Close() error {
	c.end(ErrClosed)
	return nil
}

// A Session is a session on a connection, which takes one of the
// connection's places until it is closed.
type Session struct {
	*ssh.Session
	release func()
}

// Close closes the session, and gives its place back.
func (s *Session) Close() error {
	err := s.Session.Close()
	s.release()
	return err
}

// newSession opens a session, once fewer than the connection's limit are
// open. One sshd refuses, as for its MaxSessions, is asked for again, with
// a backoff, until ctx is done: a refusal says nothing of whether the
// connection is alive. It returns once ctx is done, or the connection
// closes, whether or not the host has answered: x/crypto/ssh waits for its
// answer with no bound, and for ever where the connection closed as it
// asked.
func (c *Conn) newSession(ctx context.Context) (*Session, error) {
	select {
	case c.sessions <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.done:
		return nil, c.err
	}
	return c.openSession(ctx, sync.OnceFunc(func() { <-c.sessions }))
}

// newHeld opens a session, as newSession does, but in one of the
// connection's MaxHeld places for sessions it holds for long, or, where
// it holds as many already, fails at once with ErrHeldFull: one that
// waited could wait for as long as they live.
func (c *Conn) newHeld(ctx context.Context) (*Session, error) {
	select {
	case c.held <- struct{}{}:
	default:
		return nil, ErrHeldFull
	}
	return c.openSession(ctx, sync.OnceFunc(func() { <-c.held }))
}

// openSession opens a session in the place that release gives back, as
// newSession says.
func (c *Conn) openSession(ctx context.Context, release func()) (*Session, error) {
	wait := refusedFirst
	for {
		s, err := c.open(ctx, release)
		if err == nil {
			return &Session{Session: s, release: release}, nil
		}
		if errors.Is(err, errAbandoned) {
			// The place is given back once the open the host may still
			// answer has ended (open).
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, c.Err()
		}
		if _, refused := errors.AsType[*ssh.OpenChannelError](err); !refused {
			release()
			return nil, err
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			release()
			return nil, errors.Join(ctx.Err(), err)
		case <-c.done:
			timer.Stop()
			release()
			return nil, c.err
		}
		wait = min(wait*2, refusedMost)
	}
}

// errAbandoned is await's error for an answer it stopped waiting for.
var errAbandoned = errors.New("sshconn: stopped waiting for the host to answer")

// await calls ask, which asks the host for what x/crypto/ssh waits for its
// answer to with no bound, and for ever where the connection closed as it
// asked, and returns what ask returns, or errAbandoned once ctx is done,
// or the connection closes, first: then what ask returns after is given to
// abandon, once it has, to close.
func await[T any](ctx context.Context, c *Conn, ask func() (T, error), abandon func(T)) (T, error) {
	type answer struct {
		v   T
		err error
	}
	var (
		mu        sync.Mutex
		abandoned bool
	)
	ch := make(chan answer, 1)
	go func() {
		v, err := ask()
		mu.Lock()
		defer mu.Unlock()
		if !abandoned {
			ch <- answer{v, err}
			return
		}
		abandon(v)
	}()
	select {
	case a := <-ch:
		return a.v, a.err
	case <-ctx.Done():
	case <-c.done:
	}
	mu.Lock()
	defer mu.Unlock()
	select {
	case a := <-ch:
		// Answered as it was given up on.
		return a.v, a.err
	default:
	}
	abandoned = true
	var none T
	return none, errAbandoned
}

// open asks the host for a session, as x/crypto/ssh's Client.NewSession
// does, but waits for it only until ctx is done, or the connection closes
// (await): then it is errAbandoned, and the call that asks closes a session
// the host opens after, and only then calls release, which gives the
// session's place on the connection back, so that the connection never
// has more open than its limit. Where the connection has closed, the
// place is given back at once: nothing opens on it again, and the call
// can wait for ever, as x/crypto/ssh's can on a connection that closed as
// it asked.
func (c *Conn) open(ctx context.Context, release func()) (*ssh.Session, error) {
	s, err := await(ctx, c, c.client.NewSession, func(s *ssh.Session) {
		if s != nil {
			_ = s.Close()
		}
		release()
	})
	if errors.Is(err, errAbandoned) && c.Err() != nil {
		release()
	}
	return s, err
}

// ListenUnix asks the host to listen on a Unix socket at path, and to
// forward each connection to it over this connection
// (streamlocal-forward@openssh.com). A host that answers no is
// ErrForwardingRefused. x/crypto fails the request in words of its own
// when the host answers no, and with the transport's error when the
// connection is lost, so which it was is told by the connection, not the
// words: a host that answers a keepalive after is up, and refused.
func (c *Conn) ListenUnix(path string) (net.Listener, error) {
	l, err := c.client.ListenUnix(path)
	if err == nil || c.ping() != nil {
		return l, err
	}
	return nil, fmt.Errorf("%w: %w", ErrForwardingRefused, err)
}

// A Pool keeps one connection to each target, which its users share. It
// never makes its users wait on a target that isn't answering: while it
// dials a target, or waits to dial one again after failing to reach it,
// Get answers at once that it can't yet (DialError).
type Pool struct {
	Dialer *Dialer

	mu      sync.Mutex
	entries map[string]*entry
	closed  bool
	// dials are the dials going on, which Close waits for.
	dials sync.WaitGroup
	// dialed, which a test sets, is called once a dial has ended, and
	// what it made, or how it failed, is recorded.
	dialed func()
	// now, which a test sets, is the pool's clock, by which it backs off
	// from a target it failed to reach: time.Now for nil.
	now func() time.Time
}

// An entry is a pool's connection to a target, or how it last failed to
// make one: after how many failures in a row, and how many in all, with
// what error, and when it may try again; and, while it dials one, what
// closes once it is done, and what ends the dial.
type entry struct {
	conn     *Conn
	dialing  chan struct{}
	cancel   context.CancelFunc
	failures int
	failed   int
	lastErr  error
	retryAt  time.Time
}

// ErrDialing is a DialError's error while another user of the pool is
// connecting to the target, before any dial of it has failed.
var ErrDialing = errors.New("sshconn: the host is being connected to")

// A DialError is a pool's answer for a target it has no connection to:
// the error of its last dial of it, or ErrDialing before one has failed;
// how many of its dials in a row have failed, Failures, and how many in
// all, Failed, which only grows, so that what failed since a caller last
// asked is the difference. Waiting is set where Get didn't dial, as
// another user is dialing the target, or the pool is waiting to dial it
// again after failing to reach it, until RetryAt: what the caller asks of
// the host is to be asked again later.
type DialError struct {
	Err      error
	Failures int
	Failed   int
	Waiting  bool
	RetryAt  time.Time
}

func (e *DialError) Error() string { return e.Err.Error() }

func (e *DialError) Unwrap() error { return e.Err }

// How long a pool waits to dial a target again after it failed: from
// redialFirst, doubling with each failure in a row, up to redialMost, less
// up to a quarter at random, so that the connections a host's outage cut
// don't all come back at once.
const (
	redialFirst = time.Second
	redialMost  = 30 * time.Second
)

// Get returns the pool's connection to t. Where it has none that is open,
// it dials t, and waits for the dial until ctx is done: the dial goes on,
// bounded by the Dialer's own timeouts (Dialer.Dial), and what it makes is
// the pool's, for the next Get. While another Get's dial of t is going
// on, or before the backoff from failing to reach t has passed, it dials
// nothing, and answers at once, a *DialError that is Waiting. A dial that
// fails, its own bounds included, is a *DialError, which counts it; the
// pool's Close ends one early, and counts nothing.
func (p *Pool) Get(ctx context.Context, t Target) (*Conn, error) {
	key := t.key()
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, ErrClosed
	}
	if p.entries == nil {
		p.entries = map[string]*entry{}
	}
	e := p.entries[key]
	if e == nil {
		e = &entry{}
		p.entries[key] = e
	}
	if e.conn != nil && e.conn.Err() == nil {
		p.mu.Unlock()
		return e.conn, nil
	}
	if e.dialing != nil || p.clock().Before(e.retryAt) {
		err := e.lastErr
		if err == nil {
			err = ErrDialing
		}
		de := &DialError{Err: err, Failures: e.failures, Failed: e.failed, Waiting: true}
		if e.dialing == nil {
			de.RetryAt = e.retryAt
		}
		p.mu.Unlock()
		return nil, de
	}
	done := make(chan struct{})
	dctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	e.dialing, e.cancel = done, cancel
	p.dials.Add(1)
	p.mu.Unlock()
	go p.dial(dctx, e, t)
	select {
	case <-done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case p.closed:
		return nil, ErrClosed
	case e.conn != nil && e.lastErr == nil:
		return e.conn, nil
	}
	return nil, &DialError{Err: e.lastErr, Failures: e.failures, Failed: e.failed}
}

// Failed returns how many of the pool's dials of t have failed, in all.
func (p *Pool) Failed(t Target) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e := p.entries[t.key()]; e != nil {
		return e.failed
	}
	return 0
}

// dial dials t for the entry e, with ctx, which only the pool's Close
// ends, records what it made, or how it failed, and closes
// the entry's dialing once it has.
func (p *Pool) dial(ctx context.Context, e *entry, t Target) {
	defer p.dials.Done()
	if p.dialed != nil {
		defer p.dialed()
	}
	conn, err := p.Dialer.Dial(ctx, t)
	p.mu.Lock()
	defer p.mu.Unlock()
	e.cancel()
	defer close(e.dialing)
	e.dialing, e.cancel = nil, nil
	switch {
	case p.closed:
		// Closed while it dialed: what it dialed is closed too.
		if conn != nil {
			_ = conn.Close()
		}
		e.lastErr = ErrClosed
	case err == nil:
		e.conn, e.failures, e.lastErr, e.retryAt = conn, 0, nil, time.Time{}
	default:
		e.failures++
		e.failed++
		e.lastErr = err
		e.retryAt = p.clock().Add(redialAfter(e.failures))
	}
}

// clock returns the time by the pool's clock (Pool.now).
func (p *Pool) clock() time.Time {
	if p.now != nil {
		return p.now()
	}
	return time.Now()
}

// redialAfter is how long to wait before dialing again after failures
// failures in a row.
func redialAfter(failures int) time.Duration {
	return backoff.Jitter(backoff.Exponential(redialFirst, redialMost, failures-1))
}

// Close closes every connection of the pool's, ends the dials going on,
// and waits for them, closing what they made. It gets none after.
func (p *Pool) Close() error {
	p.mu.Lock()
	p.closed = true
	for _, e := range p.entries {
		if e.conn != nil {
			_ = e.conn.Close()
		}
		if e.cancel != nil {
			e.cancel()
		}
	}
	p.mu.Unlock()
	p.dials.Wait()
	return nil
}
