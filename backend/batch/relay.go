package batch

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"sync"
	"syscall"
	"time"
)

// MaxRelayed is the most connections a Relayer passes on at once: a worker
// holds a few, so it is many workers' worth, and it bounds what a program
// that connects to the relay's port, as any user of the login node can,
// costs the coordinator, which each connection reaches over the SSH
// connection as a channel of its own.
const MaxRelayed = 512

// What a Relayer reads of a connection before it passes it on: its TLS
// ClientHello, at most maxHello bytes of it, within helloWait.
const (
	maxHello  = 16 << 10
	helloWait = 10 * time.Second
)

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
	// 0. One past it is closed as it is accepted.
	Max int
}

// ErrCoordinatorGone is Serve's error once the socket it passes
// connections on to doesn't answer, as one whose forwarding has ended
// that sshd left, or one that has gone.
var ErrCoordinatorGone = errors.New("batch: the coordinator's socket doesn't answer")

// Serve passes on the connections l accepts, as the Relayer says, until ctx
// is done, l fails, or the socket doesn't answer as a connection is
// passed on (ErrCoordinatorGone), and returns why; it closes l, and every
// connection it passed on, as it returns. It notices that the socket
// doesn't answer only as it dials it, since a dial that would only look
// would reach the coordinator as a connection of its own: a relay whose
// coordinator has gone, and whose session hasn't, holds its port, and
// passes nothing on, until a worker connects, or its session ends.
func (r *Relayer) Serve(ctx context.Context, l net.Listener) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stop := context.AfterFunc(ctx, func() { _ = l.Close() })
	defer stop()
	most := r.Max
	if most <= 0 {
		most = MaxRelayed
	}
	slots := make(chan struct{}, most)
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		c, err := l.Accept()
		if err != nil {
			_ = l.Close()
			cancel(err)
			return context.Cause(ctx)
		}
		select {
		case slots <- struct{}{}:
		default:
			_ = c.Close()
			continue
		}
		wg.Go(func() {
			defer func() { <-slots }()
			if err := r.pass(ctx, c); err != nil {
				cancel(err)
			}
		})
	}
}

// pass passes c on, once its ClientHello names the Relayer's server, to the
// socket, with what was read of it, and copies what either sends to the
// other, until both have ended, or ctx is done. It returns
// ErrCoordinatorGone where the socket doesn't answer, and otherwise nil:
// what goes wrong with one connection is its own.
func (r *Relayer) pass(ctx context.Context, c net.Conn) error {
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	defer stop()
	hello, name := readHello(ctx, c)
	if hello == nil || name != r.Name {
		return nil
	}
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
	if _, err := up.Write(hello); err != nil {
		return nil
	}
	var wg sync.WaitGroup
	wg.Go(func() { copyHalf(up, c) })
	copyHalf(c, up)
	wg.Wait()
	return nil
}

// copyHalf copies what from sends to to, until it ends, and then ends
// what to is sent, as it ended: a half-close, which a worker's connection
// and the coordinator's both take.
func copyHalf(to, from net.Conn) {
	_, err := io.Copy(to, from)
	if hc, ok := to.(interface{ CloseWrite() error }); ok && err == nil {
		_ = hc.CloseWrite()
		return
	}
	_ = to.Close()
	_ = from.Close()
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
