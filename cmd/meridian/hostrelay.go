package main

import (
	"context"
	"errors"
	"io"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/backend/hostproto"
	"github.com/parallelworks/meridian/internal/safepath"
)

// relay is meridian host relay, for req's member, a scheduler's, whose
// login node the host is: it listens for the workers of the members whose
// key the request gives, as the coordinator's own Driver listens on its
// own login node (batch.Driver.Listen), and writes where to their address
// file, in the home the cluster's nodes share; says where, once it
// listens; and passes each connection whose TLS asks for the members'
// name on to the socket the coordinator forwards, in the host's sockets
// directory (batch.Relayer), until its standard input ends, as when the
// coordinator closes it or its connection ends, or it is signalled, as by
// SIGHUP, which a session that ends can send, or the socket doesn't
// answer. Then it removes the address file, if it is still its own, and
// returns what it ends with: nothing, where its input ended, or else why.
// The socket must be the members' own, as the coordinator names it, in
// the host's sockets directory, as hello says it, which only the user can
// open, so that no other user can have put one there for it to pass the
// members' connections on to: its path as it is, which the relay dials,
// with nothing that would lead elsewhere, as a .. through a link.
func (h *hostOp) relay(ctx context.Context, req *hostproto.Request) hostproto.Message {
	r := req.Relay
	switch {
	case r == nil:
		return hostproto.Message{Error: "host: a relay without its socket and key"}
	case !batch.ValidMemberKey(r.Key):
		return hostproto.Message{Error: "host: a relay of a key that isn't a member's"}
	}
	paths, _, _, err := h.paths(ctx)
	if err != nil {
		return failed(err)
	}
	sockets, err := h.sockets(ctx, paths.State)
	if err != nil {
		return failed(err)
	}
	if r.Socket != filepath.Join(sockets, strings.TrimPrefix(r.Key, "batch-")+".sock") {
		return hostproto.Message{Error: "host: a relay to a socket that isn't its members' in the sockets directory"}
	}
	if err := safepath.CheckDir(sockets, safepath.Private); err != nil {
		return failed(hostDirUnusable(sockets, err))
	}
	d, err := h.hostScheduler("")
	if err != nil {
		return failed(err)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGHUP)
	defer stop()
	// What the request didn't read of the input is nothing: the
	// coordinator writes nothing more, and closes it as the relay is to
	// end.
	go func() {
		_, _ = io.Copy(io.Discard, h.c.stdin)
		cancel(errInputEnded)
	}()
	l, addresses, err := d.Listen(ctx, req.Member, r.Key)
	if err != nil {
		return failed(err)
	}
	if code := h.write(hostproto.Message{Relay: &hostproto.Listening{Addresses: addresses}}); code != exitOK {
		_ = l.Close()
		return hostproto.Message{}
	}
	relayer := &batch.Relayer{Name: batch.RelayName(r.Key), Socket: r.Socket, Max: h.c.relayMax}
	err = relayer.Serve(ctx, l)
	if errors.Is(context.Cause(ctx), errInputEnded) {
		return hostproto.Message{}
	}
	return failed(err)
}

// errInputEnded is why a relay ends once its standard input has.
var errInputEnded = errors.New("host: the relay's input ended")
