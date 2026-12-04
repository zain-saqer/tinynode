package tcp

import (
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"

	"github.com/zain-saqer/tinynode/internal/eventloop"
	"golang.org/x/sys/unix"
)

const panicNilReadCallback = "tcp: nil read callback"

// readBufSize is the size of the read buffer each Listener shares among its
// connections.
const readBufSize = 64 * 1024

// A Conn is an accepted TCP connection. Whoever receives a Conn, such as the
// onConn callback passed to Listen, owns it and must close it.
//
// Methods other than LocalAddr and RemoteAddr return ErrClosed once the
// connection is closed.
type Conn struct {
	fd    int
	loop  *eventloop.Loop
	laddr netip.AddrPort // local address, from getsockname
	raddr netip.AddrPort // remote address, from accept
	// readBuf is shared with the other connections of the same Listener. That
	// is safe because they all read on the loop's goroutine, one at a time,
	// and onRead must not keep the data after it returns.
	readBuf []byte

	onRead func(data []byte, err error)
}

// newConn sets up fd, a socket returned by accept with the peer address
// remote, and wraps it in a Conn that reads into readBuf. If it fails, it
// closes fd.
//
// fd must already be close-on-exec: the caller sets it while holding
// syscall.ForkLock, right after accept (see Listener.onReadable).
func newConn(loop *eventloop.Loop, fd int, remote unix.Sockaddr, readBuf []byte) (c *Conn, err error) {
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
	return &Conn{fd: fd, loop: loop, laddr: laddr, raddr: raddr, readBuf: readBuf}, nil
}

// Close closes the connection immediately.
func (c *Conn) Close() error {
	if c.fd == -1 {
		return ErrClosed
	}
	fd := c.fd
	c.fd = -1
	c.onRead = nil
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

func (c *Conn) onReadable() {
	if c.fd == -1 {
		return
	}
	n, err := unix.Read(c.fd, c.readBuf)
	if err != nil {
		if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EINTR) {
			return
		}
		err = fmt.Errorf("read tcp %s->%s: %w", c.laddr, c.raddr, os.NewSyscallError("read", err))
		onRead := c.onRead
		closeErr := c.Close()
		onRead(nil, errors.Join(err, closeErr))
		return
	}
	if n == 0 {
		// StopReading clears c.onRead, so keep the callback to report EOF.
		onRead := c.onRead
		if err := c.StopReading(); err != nil {
			onRead(nil, errors.Join(err, c.Close()))
			return
		}
		onRead(nil, io.EOF)
		return
	}
	c.onRead(c.readBuf[:n], nil)
}

// StartReading starts reading from the connection and calls cb on the loop's
// goroutine with each chunk of data. data is valid only until cb returns.
//
// When the peer closes its side, Conn stops reading and calls cb once with
// io.EOF; the connection stays open until Close. On any other read error, Conn
// closes the connection, then calls cb with the error.
//
// Calling StartReading again replaces cb. StartReading panics if cb is nil.
func (c *Conn) StartReading(cb func(data []byte, err error)) error {
	if cb == nil {
		panic(panicNilReadCallback)
	}
	if c.fd == -1 {
		return ErrClosed
	}
	if err := c.loop.Subscribe(c.fd, eventloop.Readable, c.onReadable); err != nil {
		return fmt.Errorf("subscribe tcp %s->%s: %w", c.laddr, c.raddr, err)
	}
	c.onRead = cb
	return nil
}

// StopReading stops reading from the connection. Unread data stays in the
// kernel's receive buffer until StartReading is called again. Calling it when
// not reading does nothing.
func (c *Conn) StopReading() error {
	if c.fd == -1 {
		return ErrClosed
	}
	if err := c.loop.Unsubscribe(c.fd, eventloop.Readable); err != nil {
		return fmt.Errorf("unsubscribe tcp %s->%s: %w", c.laddr, c.raddr, err)
	}
	c.onRead = nil
	return nil
}
