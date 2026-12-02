package tcp

import (
	"errors"
	"fmt"
	"net/netip"
	"os"

	"github.com/zain-saqer/tinynode/internal/eventloop"
	"golang.org/x/sys/unix"
)

// A Conn is an accepted TCP connection. Whoever receives a Conn, such as the
// onConn callback passed to Listen, owns it and must close it.
type Conn struct {
	fd    int
	loop  *eventloop.Loop
	laddr netip.AddrPort // local address, from getsockname
	raddr netip.AddrPort // remote address, from accept
}

// newConn sets up fd, a socket returned by accept with the peer address
// remote, and wraps it in a Conn. If it fails, it closes fd.
//
// fd must already be close-on-exec: the caller sets it while holding
// syscall.ForkLock, right after accept (see Listener.onReadable).
func newConn(loop *eventloop.Loop, fd int, remote unix.Sockaddr) (c *Conn, err error) {
	defer func() {
		if err != nil {
			if cerr := unix.Close(fd); cerr != nil {
				err = errors.Join(err, os.NewSyscallError("close", cerr))
			}
		}
	}()
	if err = unix.SetNonblock(fd, true); err != nil {
		return nil, os.NewSyscallError("setnonblock", err)
	}
	// The local address can differ from the listener's: a listener on 0.0.0.0
	// accepts on every interface, and getsockname reports the one this
	// connection arrived on.
	laddr, err := localAddr(fd)
	if err != nil {
		return nil, err
	}
	raddr, err := sockaddrToAddrPort(remote)
	if err != nil {
		return nil, err
	}
	return &Conn{fd: fd, loop: loop, laddr: laddr, raddr: raddr}, nil
}

// Close closes the connection. If the connection is already closed, it returns
// ErrClosed.
func (c *Conn) Close() error {
	if c.fd == -1 {
		return ErrClosed
	}
	fd := c.fd
	c.fd = -1
	err := errors.Join(c.loop.Unsubscribe(fd, eventloop.Readable), c.loop.Unsubscribe(fd, eventloop.Writable))
	if cerr := unix.Close(fd); cerr != nil {
		err = errors.Join(err, os.NewSyscallError("close", cerr))
	}
	if err != nil {
		return fmt.Errorf("close tcp %s->%s: %w", c.laddr, c.raddr, err)
	}
	return nil
}

// LocalAddr returns the local address of the connection. It stays valid after
// the connection is closed.
func (c *Conn) LocalAddr() netip.AddrPort {
	return c.laddr
}

// RemoteAddr returns the address of the peer. It stays valid after the
// connection is closed.
func (c *Conn) RemoteAddr() netip.AddrPort {
	return c.raddr
}
