// Package workerapisrv serves the worker API (package workerapi) for the
// coordinator, from its store: the claims of attempts, their heartbeats,
// control polls, step events, logs, ends and actions, and the child runs
// of steps (docs/design.md, The worker API).
//
// The server keeps nothing between requests but the control polls it
// holds: each request reads the store, acts, and stores what it did, so any
// replica serves any attempt. It checks every write against the attempt's
// fence and credential in the transaction that stores it, so a superseded
// attempt's reports are refused (workerapi.Fenced), and nothing it sends is
// stored.
//
// It takes connections on a Unix socket, and asks the system who each is
// from before it reads a request (Peers): a connection it doesn't trust is
// closed unread; and on a member's listener (ServeMember), whose
// connections are the member's, over TLS 1.3 where they come from a
// network. It holds at most a number of connections at once, and
// past it closes the one that has waited longest for a request, once it
// has waited a second, gives
// each request's headers and body a time to arrive in, at a least
// rate for its size, refuses a body larger than the API allows, 413, and
// reads every body strictly (workerapi.Unmarshal), 400. So a process of the
// user's, as every step is, can't hold the server's connections or
// handlers by sending slowly.
//
// What it needs of the rest of the coordinator comes through narrow
// interfaces: the store; where logs go (runlog.Logs); the run's secret
// record, opened and sealed again (Sealer); the job an attempt claims, as
// Ready gives it again (Readier, which the coordinator gives); the
// built-in actions steps ask the coordinator for (Actions), and the child
// runs they ask for (Children); and whom to wake once an attempt changes
// (Options.Wake).
package workerapisrv

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/parallelworks/foundation/problem"

	"github.com/parallelworks/meridian/coordinator/internal/runlog"
	"github.com/parallelworks/meridian/coordinator/internal/seal"
	"github.com/parallelworks/meridian/coordinator/internal/store"
	"github.com/parallelworks/meridian/internal/peercred"
	"github.com/parallelworks/meridian/plan"
	"github.com/parallelworks/meridian/problems"
	"github.com/parallelworks/meridian/workerapi"
)

// The largest bodies the server reads, beside a log upload's, which is
// workerapi.MaxLogUpload, and an action's request's, which is
// workerapi.MaxActionRequest: a claim is small; a worker sends at most 64
// events at once, with about 4 MiB of their outputs, but for one larger
// step's; and an attempt's end holds every output of its job's steps, each
// up to 1 MiB. A larger body is refused, 413.
const (
	MaxClaimBody    = 64 << 10
	MaxEventsBody   = 16 << 20
	MaxCompleteBody = 64 << 20
)

// What the server keeps of an attempt's reports at most: its events, by
// their number and the bytes they take, and the bytes of its logs, all of
// them together, of its setup, of each step's try to MaxLogTry, and of
// each step's cleanup. Events past them are refused, 413, as no worker of
// a job the plan bounds sends them. The log that reaches MaxLogBytes keeps
// its bytes to there, then a line that says the rest wasn't kept
// (problems.LogTruncated), and each of the attempt's logs after it keeps
// only that line, but for what another replica reserved of the limit
// before it ran out, which that replica still spends (spendLogBytes); a
// try past MaxLogTry, which no workflow is likely to
// retry to, keeps no log; and the worker is told the rest is stored, so
// that it goes on. So the logs an attempt has are bounded too, by its job's
// steps.
const (
	MaxEvents      = 1 << 20
	MaxEventsBytes = 1 << 30
	MaxLogBytes    = 1 << 30
	MaxLogTry      = 1000
)

// The bounds on a request's time: its headers arrive within headerTime,
// and its body within bodyTime and as long as minRate takes for the body's
// limit; its answer is written within writeTime, past how long a control
// poll is held. maxHeaderBytes bounds its headers.
const (
	headerTime     = 10 * time.Second
	bodyTime       = 10 * time.Second
	minRate        = 1 << 20 // bytes a second
	writeTime      = time.Minute
	maxHeaderBytes = 16 << 10
)

// DefaultMaxConnections is how many connections a server holds at once
// unless Options.MaxConnections says another (workerapi.MaxConnections),
// which a relay's bounds are made of.
const DefaultMaxConnections = workerapi.MaxConnections

// idleTime is how long a connection is kept between requests. A worker
// polls for control again as soon as a poll is answered, so its
// connections are seldom idle for long, and it connects again in place of
// one that was closed.
const idleTime = 30 * time.Second

// shutdownTime is how long Serve waits, once its context is done, for the
// requests it is handling to end. A handler that outlives it, as one
// waiting for the database's lock, goes on after Serve returns, and can
// meet the logs or the store that Serve's caller closes then. That is
// safe: what a request stores, it stores in one transaction, which then
// fails whole, and a log's part is answered only once it is stored; the
// worker, whose request fails, sends it again, to whichever coordinator
// serves the API next.
const shutdownTime = 5 * time.Second

// Sealer opens a run's secret record, and seals and opens its jobs' parts
// of it: *seal.Sealer.
type Sealer interface {
	Open(ctx context.Context, runID string, gen uint64, sealed seal.Sealed) (*plan.Record, error)
	SealJob(ctx context.Context, runID, job string, gen uint64, wrapped []byte, rec plan.JobRecord) ([]byte, error)
	OpenJobs(ctx context.Context, runID string, wrapped []byte, parts map[string]seal.JobPart) (map[string]plan.JobRecord, error)
	Digest(ctx context.Context, runID string, wrapped []byte, purpose seal.Purpose, id string, data []byte) ([]byte, error)
}

var _ Sealer = (*seal.Sealer)(nil)

// Options say what a Server serves from.
type Options struct {
	// Store is the coordinator's store.
	Store *store.Store
	// Logs stores the logs workers upload: the coordinator's Logs.
	Logs runlog.Logs
	// Sealer opens runs' secret records, seals each job's part of its
	// run's, as an attempt's end stores its private outputs, and gives the
	// keyed digests the server keeps of what can hold a secret, as an
	// action's request.
	Sealer Sealer
	// Readier gives the job an attempt claims, as Ready gives it again.
	Readier Readier
	// Actions performs the built-in actions that attempts' steps ask the
	// coordinator for.
	Actions Actions
	// Children makes and stops the child runs that attempts' steps ask
	// for.
	Children Children
	// Peers says whom the server takes requests from, and for which runs.
	// Nil means LocalPeers: the process's own user, or root, for every run.
	Peers Peers
	// MaxConnections is how many connections the server holds at once, or
	// DefaultMaxConnections for 0. Another closes the one that has waited
	// longest for a request, once that one has waited a second, and until
	// one has, as while every one is handling a request, waits.
	MaxConnections int
	// Wake, if it isn't nil, is called in the transaction that stores a
	// change to an attempt that its job's supervisor acts on: its claim,
	// its first step's start, and its end, before its first step or after.
	// It wakes the supervisor in that transaction, and has what it does
	// once the transaction commits done then (store.Tx.AfterCommit). An
	// error fails the transaction.
	Wake func(ctx context.Context, tx *store.Tx, run, job string) error
	// Log hears of what the server does that no answer says, such as a
	// connection it refused, or an error of its own. Nil means none.
	Log *slog.Logger
}

// A Server serves the worker API. Its methods are safe for concurrent use.
type Server struct {
	store    *store.Store
	logs     runlog.Logs
	sealer   Sealer
	readier  Readier
	actions  Actions
	children Children
	peers    Peers
	maxConns int
	// files is the process's limit on its open files, or 0 where it isn't
	// known (openFiles), as it was read once, as the server was made.
	files int
	wake  func(ctx context.Context, tx *store.Tx, run, job string) error
	log   *slog.Logger
	polls *polls
	// ends are the polls for the ends of child runs the server holds.
	ends endWaits
	// budgets are what the server has reserved of attempts' limits on
	// their logs (spendLogBytes).
	budgets logBudgets
	// placed are the first claims that wait for their placements to be
	// recorded, by attempt (awaitPlaced).
	placed struct {
		sync.Mutex
		waits map[string]*placedWaits
	}

	// What tests change: the newest plan version the server reads, the
	// newest version of the worker API it speaks, and the oldest an
	// attempt needs its worker to speak, which every attempt needs alike so
	// far (workerapi.WorkerAPITooOld), how long it holds a control poll,
	// how long it holds a first claim for its placement (awaitPlaced), how
	// many bytes of a log it keeps, and how many of them it reserves at a
	// time (spendLogBytes).
	reads          int
	speaks         int
	needs          int
	hold           time.Duration
	placedWait     time.Duration
	placedRecheck  time.Duration
	maxLogBytes    int64
	logReserve     int64
	maxEvents      int64
	maxEventsBytes int64
	headerTime     time.Duration
	bodyTime       time.Duration
	childRecheck   time.Duration
	// beforeEnd, if it is set, is called as an end is stored, between its
	// checks and its transaction; beforeClaim as a claim is, between its
	// refusals and its transaction; and afterEndRead as a poll for a child
	// run's end has read the run (readEnd).
	beforeEnd, beforeClaim, afterEndRead func()
}

// New returns a Server that serves from opts.
func New(opts Options) (*Server, error) {
	switch {
	case opts.Store == nil:
		return nil, errors.New("workerapisrv: no store")
	case opts.Logs == nil:
		return nil, errors.New("workerapisrv: no Logs")
	case opts.Sealer == nil:
		return nil, errors.New("workerapisrv: no Sealer")
	case opts.Readier == nil:
		return nil, errors.New("workerapisrv: no Readier")
	case opts.Actions == nil:
		return nil, errors.New("workerapisrv: no Actions")
	case opts.Children == nil:
		return nil, errors.New("workerapisrv: no Children")
	}
	s := &Server{
		store: opts.Store, logs: opts.Logs, sealer: opts.Sealer, readier: opts.Readier, actions: opts.Actions, children: opts.Children,
		peers: opts.Peers, maxConns: opts.MaxConnections, wake: opts.Wake, log: opts.Log,
		reads: plan.Version, speaks: workerapi.Version, needs: 1, hold: workerapi.ControlWaitSeconds * time.Second, placedWait: placedWait, placedRecheck: placedRecheck,
		maxLogBytes: MaxLogBytes, logReserve: logReserve, maxEvents: MaxEvents, maxEventsBytes: MaxEventsBytes, headerTime: headerTime, bodyTime: bodyTime,
		childRecheck: childRecheck,
	}
	if s.peers == nil {
		s.peers = LocalPeers{}
	}
	if s.maxConns <= 0 {
		s.maxConns = DefaultMaxConnections
	}
	s.files = openFiles()
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	s.polls = newPolls(s.store, s.log)
	return s, nil
}

// Notify wakes the control polls the server holds for the attempts ids, or
// for every attempt for none, to read the store again. Whoever opened the
// store calls it once a transaction of this process's that changed
// controls has committed, its own and the server's alike
// (store.Options.OnControlsChanged). The server reads the controls of the
// attempts it holds polls for again every second besides, for one another
// process stored.
func (s *Server) Notify(ids ...string) { s.polls.wake(ids) }

// Placed answers the first claims of the attempts ids that s holds until
// their placements are recorded, once they have been: the coordinator that
// recorded them calls it, once the transaction that recorded them has
// committed (store.Options.OnPlacementsRecorded, awaitPlaced).
func (s *Server) Placed(ids ...string) {
	s.placed.Lock()
	defer s.placed.Unlock()
	for _, id := range ids {
		if w := s.placed.waits[id]; w != nil {
			close(w.ch)
			delete(s.placed.waits, id)
		}
	}
}

// Serve serves the worker API on l, a Unix socket's listener, until ctx is
// done, and then closes l, once the requests it is handling have ended,
// for a short while. It takes a connection only from a peer that Peers
// accepts, as the system says who it is (peercred), and closes any other,
// and every connection that isn't a Unix socket's, before it reads a
// request from it.
func (s *Server) Serve(ctx context.Context, l net.Listener) error {
	conns := newConnSet(s.maxConns, evictAfter)
	return s.serve(ctx, &peerListener{Listener: l, s: s, conns: conns}, conns)
}

// ServeMember serves the worker API on l, the listener of a member whose
// workers reach the coordinator through it, as a socket on a host the ssh
// backend forwards over SSH (backend.Forwarder), until ctx is done, or l
// fails, as when its connection drops: then it closes l, as Serve does.
// Its connections come with no user the system can name: they are the
// member's, which its login to the host vouches for, and the socket's
// mode there, which only its user can connect to. So a request on one is
// held to the attempts placed on the member, whose key is member
// (store.Placement.MemberKey), and refused, 401, for any other, as one
// with a credential that is no attempt's is, without asking Peers, which
// names users; and a request on Serve's socket is held to the attempts
// placed on no such member. A connection
// that takes no deadlines, as an SSH channel's doesn't, is bridged through
// one that does (net.Pipe), so that the server's bounds on a request's
// time hold on it too.
//
// With cert, the coordinator's, it serves TLS on each connection, over
// that bridge, for workers that reach the listener from a network, as
// through a relay: TLS 1.3 alone, HTTP/1.1, and no client certificate,
// since a worker shows who it is with its token and credential, and knows
// cert's key by its hash, not by an authority. Its key exchanges are the
// ones a worker offers (workerapi.TLSGroups), whose every part FIPS 140-3
// approves. A handshake has the time a request's headers have to arrive
// in. Without cert, as for a socket the ssh backend forwards, the
// connections are served as they come.
//
// It holds at most as many connections as the server's MaxConnections
// says; but with cert, workerapi.MaxConnections at most, whatever that
// says: a member reached over TLS is a scheduler's, whose workers can
// reach the coordinator through a relay, whose own bounds are made of it
// (backend/batch's MaxWaiting and MaxRelayed), and which a larger bound
// here would undo. It takes each connection from l as soon as l has one,
// whether or not it has room for it (memberListener), since a listener
// forwarded over SSH, as every member's is but a scheduler's own login
// node's, takes nothing more over its whole connection while one is
// waiting to be taken.
func (s *Server) ServeMember(ctx context.Context, l net.Listener, member string, cert *tls.Certificate) error {
	if member == "" {
		return errors.New("workerapisrv: a member's listener without its key")
	}
	ml := s.memberListener(l, member, cert)
	return s.serve(ctx, ml, ml.conns)
}

// memberListener returns the listener ServeMember serves l with, which
// takes l's connections at once, and holds them until there is room for
// them (memberListener).
func (s *Server) memberListener(l net.Listener, member string, cert *tls.Certificate) *memberListener {
	most := s.maxConns
	if cert != nil {
		most = min(most, workerapi.MaxConnections)
	}
	// Only a TCP listener's waiting connections are open files of the
	// process's (pendingFor).
	files := 0
	if _, ok := l.Addr().(*net.TCPAddr); ok {
		files = s.files
	}
	ml := &memberListener{
		Listener: l, member: member, conns: newConnSet(most, evictAfter),
		taken: make(chan net.Conn, pendingFor(most, files)), done: make(chan struct{}), closing: make(chan struct{}),
	}
	go ml.take()
	if cert != nil {
		ml.tls = &tls.Config{
			MinVersion:       tls.VersionTLS13,
			Certificates:     []tls.Certificate{*cert},
			NextProtos:       []string{"http/1.1"},
			CurvePreferences: workerapi.TLSGroups,
			// A worker never resumes a session: it would send a ticket on
			// every connection for nothing.
			SessionTicketsDisabled: true,
		}
	}
	return ml
}

// serverLog is where an HTTP server of the API says what it says of a
// connection: at Warn, but a failed TLS handshake at Debug, as any program
// that connects to a member's listener and goes makes, as a port scan of
// a login node does, which would fill meridian run's output otherwise.
type serverLog struct {
	ctx context.Context //nolint:containedctx // the server's, which a log.Logger's Write has none of
	log *slog.Logger
}

func (l serverLog) Write(p []byte) (int, error) {
	msg := strings.TrimSuffix(string(p), "\n")
	level := slog.LevelWarn
	if strings.HasPrefix(msg, "http: TLS handshake error") {
		level = slog.LevelDebug
	}
	l.log.Log(l.ctx, level, msg)
	return len(p), nil
}

// serve serves the worker API on l, whose connections conns holds, as
// Serve says.
func (s *Server) serve(ctx context.Context, l net.Listener, conns *connSet) error {
	// HTTP/1.1 alone: a worker drops its connections after a replica's
	// 503, so that its next request may reach another, which HTTP/2's
	// one connection wouldn't.
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	srv := &http.Server{
		Handler:           s,
		ReadHeaderTimeout: s.headerTime,
		ReadTimeout:       s.headerTime + s.bodyTime,
		IdleTimeout:       idleTime,
		MaxHeaderBytes:    maxHeaderBytes,
		Protocols:         &protocols,
		ConnState:         conns.setState,
		// What the HTTP server says of a connection, as a handshake that
		// failed, goes where the server's own words do (serverLog).
		ErrorLog: log.New(serverLog{context.WithoutCancel(ctx), s.log}, "", 0),
		// The requests' context ends with ctx, which ends the control
		// polls held, so that a shutdown waits for none of them.
		BaseContext: func(net.Listener) context.Context { return ctx },
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			if pc, ok := peerConnOf(c); ok {
				return context.WithValue(ctx, peerKey{}, pc.peer)
			}
			return ctx
		},
	}
	shut := make(chan error, 1)
	stop := context.AfterFunc(ctx, func() {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTime)
		defer cancel()
		err := srv.Shutdown(sctx)
		if err != nil {
			err = errors.Join(err, srv.Close())
		}
		shut <- err
	})
	err := srv.Serve(l)
	if stop() {
		// Serve ended on its own, before ctx: nothing shuts it down.
		return err
	}
	if serr := <-shut; serr != nil {
		s.log.Warn("workerapisrv: requests outlived the shutdown", "error", serr)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// peerKey is the context key of whom a request's connection is from.
type peerKey struct{}

// A peer is whom a request's connection is from: a user, as the system
// says, on Serve's socket; or a member, by its key, on its listener
// (ServeMember).
type peer struct {
	uid    int
	member string
}

// peerOf returns whom the request's connection is from, as the listener it
// came through says, and false for a request that didn't come through
// one, which the server refuses.
func peerOf(r *http.Request) (peer, bool) {
	p, ok := r.Context().Value(peerKey{}).(peer)
	return p, ok
}

// allows reports whether a request from p may claim, or report on, an
// attempt a of run: one placed on p's member, for a member's; or else one
// placed on no such member, of a run Peers allows the user.
func (s *Server) allows(ctx context.Context, p peer, run *store.Run, a *store.Attempt) bool {
	if p.member != "" || a.Placement.MemberKey != "" {
		return p.member == a.Placement.MemberKey
	}
	return s.peers.Allows(ctx, p.uid, run)
}

// A peerListener takes only connections from the peers its server
// accepts, and holds at most as many at once as conns does.
type peerListener struct {
	net.Listener
	s     *Server
	conns *connSet
}

// A peerConn is a connection a peerListener, or a memberListener, took,
// and whom it is from. Closing it takes it out of its set.
type peerConn struct {
	net.Conn
	peer peer
	set  *connSet
}

func (c *peerConn) Close() error {
	err := c.Conn.Close()
	c.set.remove(c)
	return err
}

// peerConnOf returns the peerConn that c is, or that c serves TLS over.
func peerConnOf(c net.Conn) (*peerConn, bool) {
	if tc, ok := c.(*tls.Conn); ok {
		c = tc.NetConn()
	}
	pc, ok := c.(*peerConn)
	return pc, ok
}

func (l *peerListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		uc, ok := c.(*net.UnixConn)
		if !ok {
			l.s.log.Warn("workerapisrv: refused a connection that isn't a Unix socket's", "remote", c.RemoteAddr().String())
			c.Close()
			continue
		}
		uid, err := peercred.UID(uc)
		if err != nil {
			l.s.log.Warn("workerapisrv: refused a connection whose user the system doesn't say", "error", err)
			c.Close()
			continue
		}
		if !l.s.peers.Accept(uid) {
			l.s.log.Warn("workerapisrv: refused a connection from another user", "uid", uid)
			c.Close()
			continue
		}
		pc := &peerConn{Conn: c, peer: peer{uid: uid}, set: l.conns}
		if !l.conns.add(pc) {
			c.Close()
			return nil, net.ErrClosed
		}
		return pc, nil
	}
}

// Close closes the listener, and ends an Accept that waits for room.
func (l *peerListener) Close() error {
	l.conns.close()
	return l.Listener.Close()
}

// A memberListener takes the connections of a member's listener, whose
// peer is the member, and holds at most as many at once as conns does. It
// serves TLS on each with tls, unless it is nil.
//
// It takes each connection from its listener as soon as the listener has
// one (take), into taken, and only then, as the server asks for the next
// (Accept), waits for room in conns, in the order they came: as the
// system's queue of a TCP listener's connections waits for its Accept. A
// listener forwarded over SSH has no such queue: one waiting to be taken
// holds the SSH client's handling of every channel opened to it, and so
// its reading of the whole connection, the other forwarded sockets', the
// sessions' and the keepalives' answers among it, for as long as conns
// has no room, which can be as long as connections come faster than it
// makes room. taken holds pendingFor of conns' most; past them, a new one
// is closed as it is taken, as the system drops a connection past its
// queue's end.
type memberListener struct {
	net.Listener
	member string
	conns  *connSet
	tls    *tls.Config
	// taken are the connections taken from the listener, in order, and
	// done is closed once take has ended, with err the listener's error.
	taken chan net.Conn
	done  chan struct{}
	err   error
	// closing is closed once the listener is, which ends take's wait
	// after a failure that passes.
	closing chan struct{}
	once    sync.Once
}

// pendingFor is how many connections a member's listener that holds most
// at once holds besides, waiting for room among them: four times as many,
// as Linux's queue of a TCP listener's connections holds by default
// (somaxconn, 4096) for the server's default MaxConnections. A relay, which
// passes three times as many on (backend/batch's MaxRelayed), never fills
// it: so of a scheduler's member, the relay's bound decides which
// connections go, and the coordinator closes none for want of a place to
// wait in. A socket the ssh backend forwards, which only the user's own
// processes can connect to, can.
//
// Each connection waiting is an open file of the process's, where the
// listener is a TCP one, as a scheduler's own login node's is, which the
// system's queue held without one: so such a listener holds a quarter of
// the process's limit on them, files, at most, where it is known, and the
// rest of the coordinator keeps the rest. A forwarded connection, a
// channel of an SSH connection, is none: a listener of them is given no
// files (0), and so isn't held to it.
func pendingFor(most, files int) int {
	n := 4 * most
	if files > 0 {
		n = min(n, files/4)
	}
	return max(n, 1)
}

// take takes the listener's connections, until it fails, as once it is
// closed, or the connection it is forwarded over ends. A failure that
// passes, as for want of a file descriptor, it tries again after a while,
// as http.Server does, from 5 milliseconds, doubling, to a second: one
// that ended it would end the listener, which Accept says to the server
// as the same error each time it asks, and the server, which takes the
// error for one that passes, would ask for ever.
func (l *memberListener) take() {
	defer close(l.done)
	var wait time.Duration
	for {
		c, err := l.Listener.Accept()
		if ne, ok := errors.AsType[net.Error](err); ok && ne.Temporary() { //nolint:staticcheck // as http.Server tells the failures that pass
			wait = min(max(2*wait, 5*time.Millisecond), time.Second)
			select {
			case <-time.After(wait):
			case <-l.closing:
			}
			continue
		}
		wait = 0
		if err != nil {
			l.err = err
			return
		}
		select {
		case l.taken <- c:
		default:
			_ = c.Close()
		}
	}
}

func (l *memberListener) Accept() (net.Conn, error) {
	var c net.Conn
	select {
	case c = <-l.taken:
	case <-l.done:
		// What was taken before the listener failed comes first.
		select {
		case c = <-l.taken:
		default:
			return nil, l.err
		}
	}
	pc := &peerConn{Conn: withDeadlines(c), peer: peer{uid: -1, member: l.member}, set: l.conns}
	if !l.conns.add(pc) {
		pc.Conn.Close()
		return nil, net.ErrClosed
	}
	if l.tls != nil {
		// The HTTP server makes the handshake, within its time for a
		// request's headers, as it does for a *tls.Conn.
		return tls.Server(pc, l.tls), nil
	}
	return pc, nil
}

// Close closes the listener, and ends an Accept that waits for room; and,
// once take has ended, the connections taken that wait for room.
func (l *memberListener) Close() error {
	l.conns.close()
	err := l.Listener.Close()
	l.once.Do(func() {
		close(l.closing)
		go func() {
			<-l.done
			for {
				select {
				case c := <-l.taken:
					_ = c.Close()
				default:
					return
				}
			}
		}()
	})
	return err
}

// withDeadlines returns c, or, for a connection that takes no deadlines,
// as an SSH channel's doesn't, one that does, which passes what is
// written to it on to c, and what c reads on to it, until either closes.
func withDeadlines(c net.Conn) net.Conn {
	if c.SetDeadline(time.Time{}) == nil {
		return c
	}
	near, far := net.Pipe()
	go func() {
		_, _ = io.Copy(c, far)
		_ = c.Close()
		_ = far.Close()
	}()
	go func() {
		_, _ = io.Copy(far, c)
		_ = far.Close()
		_ = c.Close()
	}()
	return near
}

// A connSet holds the connections a server's listener took, at most max
// at once, with whether each is waiting for a request, as the HTTP server
// says (http.Server.ConnState): idle between requests, or new, before its
// first. Past max, a new connection closes the one that has waited longest,
// once it has waited grace, rather than wait for one to close, so that
// connections that send nothing can keep a worker out for grace at most.
// Until one has waited that long, as while every one is handling a request,
// the new one waits. grace is time enough for a connection that has just
// connected to send its request, and for one just answered to send its
// next, so that the set never closes one of a worker's before it could.
type connSet struct {
	max    int
	grace  time.Duration
	mu     sync.Mutex
	room   *sync.Cond
	held   map[*peerConn]connState
	closed bool
}

// evictAfter is how long a connection waits for a request before a new
// one may take its place, past the server's limit (connSet).
const evictAfter = time.Second

// connState is whether a connection is waiting for a request, and since
// when.
type connState struct {
	waiting bool
	since   time.Time
}

func newConnSet(maxConns int, grace time.Duration) *connSet {
	cs := &connSet{max: maxConns, grace: grace, held: map[*peerConn]connState{}}
	cs.room = sync.NewCond(&cs.mu)
	return cs
}

// add adds c, once there is room for it, and reports whether it did: not
// once the set is closed.
func (cs *connSet) add(c *peerConn) bool {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	for !cs.closed {
		if len(cs.held) < cs.max {
			cs.held[c] = connState{waiting: true, since: time.Now()}
			return true
		}
		oldest, wait := cs.longestWaiting()
		switch {
		case oldest != nil:
			delete(cs.held, oldest)
			// Closed outside the lock, which its Close takes.
			cs.mu.Unlock()
			oldest.Close()
			cs.mu.Lock()
		case wait > 0:
			// Woken once the one that has waited longest has waited grace,
			// unless a connection is closed, or is answered, first.
			t := time.AfterFunc(wait, cs.wake)
			cs.room.Wait()
			t.Stop()
		default:
			cs.room.Wait()
		}
	}
	return false
}

// longestWaiting returns the connection that has waited longest for a
// request, once it has waited grace; or else how long until it has, or 0
// while none waits.
func (cs *connSet) longestWaiting() (*peerConn, time.Duration) {
	var oldest *peerConn
	for held, st := range cs.held {
		if st.waiting && (oldest == nil || st.since.Before(cs.held[oldest].since)) {
			oldest = held
		}
	}
	if oldest == nil {
		return nil, 0
	}
	if waited := time.Since(cs.held[oldest].since); waited < cs.grace {
		return nil, cs.grace - waited
	}
	return oldest, 0
}

// wake wakes an add that waits, once it waits: add holds the lock until it
// does.
func (cs *connSet) wake() {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.room.Broadcast()
}

// remove takes c out of the set, which makes room.
func (cs *connSet) remove(c *peerConn) {
	cs.mu.Lock()
	delete(cs.held, c)
	cs.mu.Unlock()
	cs.room.Broadcast()
}

// setState records the state the HTTP server says c is in.
func (cs *connSet) setState(c net.Conn, state http.ConnState) {
	pc, ok := peerConnOf(c)
	if !ok {
		return
	}
	switch state {
	case http.StateActive:
		cs.mu.Lock()
		if _, ok := cs.held[pc]; ok {
			cs.held[pc] = connState{}
		}
		cs.mu.Unlock()
	case http.StateIdle:
		cs.mu.Lock()
		if _, ok := cs.held[pc]; ok {
			cs.held[pc] = connState{waiting: true, since: time.Now()}
		}
		cs.mu.Unlock()
		cs.room.Broadcast()
	case http.StateHijacked, http.StateClosed:
		cs.remove(pc)
	}
}

// close ends an add that waits for room, and every add after.
func (cs *connSet) close() {
	cs.mu.Lock()
	cs.closed = true
	cs.mu.Unlock()
	cs.room.Broadcast()
}

// Peers says whom a server takes requests from. A coordinator that runs as
// its user, as meridian's does, takes them from the user and root
// (LocalPeers). One that a service account or root runs for several users,
// as a platform's can, maps a connection's user to the user it acts for,
// and takes from each only what is of that user's runs.
type Peers interface {
	// Accept reports whether to take requests on a connection from the
	// user whose ID is uid, as the system says.
	Accept(uid int) bool
	// Allows reports whether a request on a connection from uid may claim,
	// or report on, an attempt of run. One it doesn't is refused, 401, as
	// one with a credential that is no attempt's is.
	Allows(ctx context.Context, uid int, run *store.Run) bool
}

// LocalPeers are the peers of a coordinator that runs as its user: the
// user, or root (peercred.Trusted), for every run of its store, which only
// the user can read.
type LocalPeers struct{}

// Accept reports whether uid is the process's user, or root.
func (LocalPeers) Accept(uid int) bool { return peercred.Trusted(uid) }

// Allows allows every run of the store: they are all the user's.
func (LocalPeers) Allows(context.Context, int, *store.Run) bool { return true }

// A route is one of the API's paths: its method, and the version of the
// API that added it.
type route struct {
	method string
	since  int
}

// routes are the API's paths. A path a later version added is one an
// attempt of an earlier version doesn't have, 404.
var routes = map[string]route{
	workerapi.PathClaim:       {http.MethodPost, 1},
	workerapi.PathHeartbeat:   {http.MethodPost, 1},
	workerapi.PathControl:     {http.MethodGet, 1},
	workerapi.PathEvents:      {http.MethodPost, 1},
	workerapi.PathLogs:        {http.MethodPost, 1},
	workerapi.PathComplete:    {http.MethodPost, 1},
	workerapi.PathAction:      {http.MethodPost, workerapi.Version3},
	workerapi.PathChild:       {http.MethodPost, workerapi.Version3},
	workerapi.PathChildEnd:    {http.MethodGet, workerapi.Version3},
	workerapi.PathChildStop:   {http.MethodPost, workerapi.Version3},
	workerapi.PathStepRun:     {http.MethodPost, workerapi.Version3},
	workerapi.PathStepRunEnd:  {http.MethodGet, workerapi.Version3},
	workerapi.PathStepRunStop: {http.MethodPost, workerapi.Version3},
	workerapi.PathCheckout:    {http.MethodPost, workerapi.Version3},
}

// ServeHTTP serves one request of the worker API, which came on a
// connection Serve took.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The answer is written in time, or not at all: a worker that reads it
	// slowly holds nothing past it.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(s.hold + writeTime))
	rt, known := routes[r.URL.Path]
	if !known || r.Method != rt.method {
		s.serveUnknown(w, r, rt.method, known)
		return
	}
	from, ok := peerOf(r)
	if !ok {
		// Not through Serve, whose listener asks who a connection is
		// from, nor ServeMember: it is no peer's the server trusts.
		writeStatus(w, http.StatusUnauthorized)
		return
	}
	if r.URL.Path == workerapi.PathClaim {
		s.serveClaim(w, r, from)
		return
	}
	a, run, ok := s.attempt(w, r, from)
	if !ok {
		return
	}
	if a.APIVersion < rt.since {
		writeStatus(w, http.StatusNotFound)
		return
	}
	switch r.URL.Path {
	case workerapi.PathHeartbeat:
		s.serveHeartbeat(w, r)
	case workerapi.PathControl:
		s.serveControl(w, r, a)
	case workerapi.PathEvents:
		s.serveEvents(w, r, a)
	case workerapi.PathLogs:
		s.serveLogs(w, r, a, run)
	case workerapi.PathComplete:
		s.serveComplete(w, r, a, run)
	case workerapi.PathAction:
		s.serveAction(w, r, a, run)
	case workerapi.PathChild:
		s.serveChild(w, r, a, run)
	case workerapi.PathChildEnd:
		s.serveChildEnd(w, r, a)
	case workerapi.PathChildStop:
		s.serveChildStop(w, r, a)
	case workerapi.PathStepRun:
		s.serveStepRun(w, r, a, run)
	case workerapi.PathStepRunEnd:
		s.serveStepRunEnd(w, r, a)
	case workerapi.PathStepRunStop:
		s.serveStepRunStop(w, r, a)
	case workerapi.PathCheckout:
		s.serveCheckout(w, r, a, run)
	}
}

// serveUnknown answers a request of a path the API doesn't have, 404, or
// of one of its paths, which takes method, with another method, 405: but
// one of a path under /v1/ with the credential of an attempt claimed at a
// later version of the API than the server speaks, which may have that
// path, or that method, is another replica's, 503, which the worker tries
// again.
func (s *Server) serveUnknown(w http.ResponseWriter, r *http.Request, method string, known bool) {
	if strings.HasPrefix(r.URL.Path, "/v1/") && s.ofLaterVersion(r) {
		writeStatus(w, http.StatusServiceUnavailable)
		return
	}
	if !known {
		writeStatus(w, http.StatusNotFound)
		return
	}
	w.Header().Set("Allow", method)
	writeStatus(w, http.StatusMethodNotAllowed)
}

// ofLaterVersion reports whether the request bears the credential of an
// attempt, of a run its peer may report on, that was claimed at a later
// version of the worker API than the server speaks.
func (s *Server) ofLaterVersion(r *http.Request) bool {
	from, ok := peerOf(r)
	credential := bearer(r)
	if !ok || credential == "" {
		return false
	}
	var (
		a   *store.Attempt
		run *store.Run
	)
	err := s.store.View(r.Context(), func(tx *store.Tx) error {
		var err error
		if a, err = tx.AttemptByCredential(credential); err != nil {
			return err
		}
		run, err = tx.Run(a.Run)
		return err
	})
	return err == nil && a.APIVersion > s.speaks && s.allows(r.Context(), from, run, a)
}

// bearer returns the request's bearer token, or "".
func bearer(r *http.Request) string {
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return token
}

// attempt returns the attempt whose credential the request bears, and its
// run, once it has answered a request it refuses: 401 for a credential
// that is no attempt's, of a run the peer may not report on, or of an
// attempt placed on another member than the peer's (allows), or that has
// lapsed with a lease; and 503 for a run whose plan is of a version the
// server doesn't read, or an attempt claimed at a version of the worker
// API it doesn't speak, but a heartbeat, events or a log upload of such
// an attempt that no longer holds its job, which is fenced, as it would
// be by a replica that serves it: so an attempt superseded meanwhile
// hears so from every replica, whatever versions they read. Whether an
// attempt it serves still holds its job, its write checks in its own
// transaction. Nothing of the request's body is read before.
func (s *Server) attempt(w http.ResponseWriter, r *http.Request, from peer) (*store.Attempt, *store.Run, bool) {
	ctx := r.Context()
	credential := bearer(r)
	if credential == "" {
		writeStatus(w, http.StatusUnauthorized)
		return nil, nil, false
	}
	var (
		a      *store.Attempt
		run    *store.Run
		lapsed bool
	)
	err := s.store.View(ctx, func(tx *store.Tx) error {
		var err error
		if a, err = tx.AttemptByCredential(credential); err != nil {
			return err
		}
		if run, err = tx.Run(a.Run); err != nil {
			return err
		}
		lapsed, err = tx.Lapsed(a)
		return err
	})
	switch {
	case err != nil:
		s.writeError(w, r, err)
		return nil, nil, false
	case !s.allows(ctx, from, run, a), lapsed:
		writeStatus(w, http.StatusUnauthorized)
		return nil, nil, false
	case run.PlanVersion <= s.reads && a.APIVersion <= s.speaks:
		return a, run, true
	case !a.Holds && fencedUnread[r.URL.Path]:
		problem.Write(w, fenced())
	default:
		writeStatus(w, http.StatusServiceUnavailable)
	}
	return nil, nil, false
}

// fencedUnread are the paths whose requests are fenced, of an attempt
// that no longer holds its job, whatever their bodies hold: a control
// poll's answer doesn't say so, and an end's says whether it is the end
// that was stored.
var fencedUnread = map[string]bool{workerapi.PathHeartbeat: true, workerapi.PathEvents: true, workerapi.PathLogs: true}

// readBody reads the request's body, at most limit bytes, in the time a
// body of limit bytes takes at minRate, once it has answered one larger,
// 413, or one that didn't arrive in time.
func (s *Server) readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(s.bodyTime + time.Duration(limit/minRate)*time.Second))
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeStatus(w, http.StatusRequestEntityTooLarge)
		} else {
			writeStatus(w, http.StatusBadRequest)
		}
		return nil, false
	}
	return body, true
}

// writeError answers with what err says of the request: 401 for a token or
// a credential that is no attempt's, or another credential, or one that
// has lapsed; Fenced for an attempt that no longer holds its job;
// OutOfOrder for events that skip one; 503 for a run of a plan version
// this release doesn't read, which another replica may; and 500 for the
// rest, which the server logs, and which the worker tries again.
func (s *Server) writeError(w http.ResponseWriter, r *http.Request, err error) {
	if gap, ok := errors.AsType[*store.GapError](err); ok {
		problem.Write(w, outOfOrder(gap.Expected))
		return
	}
	switch {
	case errors.Is(err, store.ErrNotFound), errors.Is(err, store.ErrCredential), errors.Is(err, store.ErrLapsed):
		writeStatus(w, http.StatusUnauthorized)
	case errors.Is(err, store.ErrFenced):
		problem.Write(w, fenced())
	case errors.Is(err, plan.ErrVersion):
		writeStatus(w, http.StatusServiceUnavailable)
	default:
		s.log.ErrorContext(r.Context(), "workerapisrv: a request failed", "path", r.URL.Path, "error", err)
		writeStatus(w, http.StatusInternalServerError)
	}
}

// writeStatus answers with an about:blank problem: one its status says all
// of. A refusal closes the connection after it, so that a body the server
// didn't read isn't read to its end, however slowly it comes.
func writeStatus(w http.ResponseWriter, status int) {
	if status >= 400 {
		w.Header().Set("Connection", "close")
	}
	problem.Write(w, problem.Status(status, ""))
}

// writeBody answers 200 with v, as the API encodes a body of an attempt of
// version of the worker API (workerapi.WriteBody), or 500 for one that
// holds what that version doesn't have, or can't be encoded.
func writeBody(w http.ResponseWriter, version int, v any) {
	if err := workerapi.WriteBody(w, version, v); err != nil {
		writeStatus(w, http.StatusInternalServerError)
	}
}

// wakeJob calls Options.Wake, if there is one, in tx.
func (s *Server) wakeJob(ctx context.Context, tx *store.Tx, run, job string) error {
	if s.wake == nil {
		return nil
	}
	return s.wake(ctx, tx, run, job)
}

// badRequest answers 400, and logs why, which the answer doesn't say. why
// is the server's own text: never what decoding a body said, which can
// quote a credential or a value a worker reported.
func (s *Server) badRequest(w http.ResponseWriter, r *http.Request, why string) {
	s.log.DebugContext(r.Context(), "workerapisrv: refused a request it can't read", "path", r.URL.Path, "why", why)
	writeStatus(w, http.StatusBadRequest)
}

// fenced is the problem of a request from an attempt that no longer holds
// its job.
func fenced() *problem.Problem { return problems.Fenced.Problem(nil) }

// outOfOrder is the problem of a report that skips what the server expects
// next, expected.
func outOfOrder(expected int64) *problem.Problem {
	return problems.OutOfOrder.Problem(problems.Params{workerapi.ParamExpected: expected})
}
