package tcp

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"

	"github.com/zain-saqer/tinynode/internal/eventloop"
	"golang.org/x/sys/unix"
)

const (
	panicNilReadCallback       = "tcp: nil read callback"
	panicNilWriteCallback      = "tcp: nil write callback"
	panicNilCloseWriteCallback = "tcp: nil close write callback"
)

// ErrCanceled is passed to the callbacks of writes, and of a CloseWrite, still
// pending when the Conn is closed.
var ErrCanceled = errors.New("tcp: write canceled")

// ErrWriteClosed is returned by Write and CloseWrite after CloseWrite has been
// called.
var ErrWriteClosed = errors.New("tcp: write side closed")

// writeState is the state of a Conn's write side. It only moves forward.
type writeState int

const (
	writeOpen    writeState = iota
	writeClosing            // CloseWrite called, writes still pending
	writeClosed             // CloseWrite finished, with or without an error
)

func (s writeState) String() string {
	switch s {
	case writeOpen:
		return "writeOpen"
	case writeClosing:
		return "writeClosing"
	case writeClosed:
		return "writeClosed"
	default:
		return fmt.Sprintf("writeState(%d)", int(s))
	}
}

// writeRequest is a pending Write: the data not yet written and its callback.
type writeRequest struct {
	data []byte
	cb   func(error)
}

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
	readBuf       []byte
	writeRequests []*writeRequest // pending writes, oldest first
	// writeErr is the first write error. Once set, every later Write fails
	// with it.
	writeErr error
	// writeWatching reports whether Writable is subscribed. updateWritable
	// keeps it true exactly while writeRequests is not empty.
	writeWatching bool
	writeState    writeState
	closeWriteCb  func(error) // callback of a pending CloseWrite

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

// Close closes the connection immediately. The callbacks of pending writes, and
// of a pending CloseWrite, get ErrCanceled, unless the loop is already closed.
func (c *Conn) Close() error {
	if c.fd == -1 {
		return ErrClosed
	}
	fd := c.fd
	c.fd = -1
	c.onRead = nil
	if !c.loop.IsClosed() {
		c.failWriteRequests(ErrCanceled)
		if c.writeState == writeClosing {
			c.finishCloseWrite(ErrCanceled)
		}
	}
	c.writeRequests = nil
	c.writeWatching = false
	c.closeWriteCb = nil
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
		// StopReading can only fail in Loop.Unsubscribe, which removes the
		// subscription even when it fails, so the error needs no handling.
		_ = c.StopReading()
		onRead(nil, err)
		return
	}
	if n == 0 {
		onRead := c.onRead
		_ = c.StopReading()
		onRead(nil, io.EOF)
		return
	}
	c.onRead(c.readBuf[:n], nil)
}

// StartReading starts reading from the connection and calls cb on the loop's
// goroutine with each chunk of data. data is valid only until cb returns.
//
// When the peer closes its side, Conn stops reading and calls cb once with
// io.EOF. On any other read error, Conn stops reading and calls cb once with
// the error. In both cases the connection stays open until Close.
//
// After StopReading or Close, cb is not called again. Calling StartReading
// again replaces cb. StartReading panics if cb is nil.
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
	c.onRead = nil
	if err := c.loop.Unsubscribe(c.fd, eventloop.Readable); err != nil {
		return fmt.Errorf("unsubscribe tcp %s->%s: %w", c.laddr, c.raddr, err)
	}
	return nil
}

// onWritable runs when the socket is writable: it writes what it can, then
// stops watching once nothing is left and finishes a pending CloseWrite.
func (c *Conn) onWritable() {
	c.flush()
	c.updateWritable()
	c.maybeFinishCloseWrite()
}

// updateWritable subscribes to Writable while writes are pending and
// unsubscribes once there are none. Call it after every flush. If Subscribe
// fails, it fails the pending writes and later ones.
func (c *Conn) updateWritable() {
	if len(c.writeRequests) == 0 && c.writeWatching {
		c.writeWatching = false
		// Unsubscribe removes the subscription even when it fails, so
		// nobody needs to act on the error.
		_ = c.loop.Unsubscribe(c.fd, eventloop.Writable)
		return
	}
	if len(c.writeRequests) > 0 && !c.writeWatching {
		err := c.loop.Subscribe(c.fd, eventloop.Writable, c.onWritable)
		if err != nil {
			err = fmt.Errorf("subscribe tcp %s->%s: %w", c.laddr, c.raddr, err)
			c.writeErr = err
			c.failWriteRequests(err)
			return
		}
		c.writeWatching = true
	}
}

// Write writes a copy of data to the connection and calls cb when it is
// written or fails. cb runs once, on the loop's goroutine, after Write
// returns; if the loop is closed first, it never runs. If the Conn is closed
// before data is written, cb gets ErrCanceled. After a write fails, every
// later Write passes that error to cb.
//
// Write returns ErrClosed if the Conn is closed, and ErrWriteClosed if
// CloseWrite has been called. It panics if cb is nil.
func (c *Conn) Write(data []byte, cb func(error)) error {
	if cb == nil {
		panic(panicNilWriteCallback)
	}
	if c.fd == -1 {
		return ErrClosed
	}
	if c.writeState != writeOpen {
		return ErrWriteClosed
	}
	if c.writeErr != nil {
		err := c.writeErr
		c.loop.Queue(func() { cb(err) })
		return nil
	}
	if len(data) == 0 {
		c.loop.Queue(func() { cb(nil) })
		return nil
	}
	wasEmpty := len(c.writeRequests) == 0
	c.writeRequests = append(c.writeRequests, &writeRequest{bytes.Clone(data), cb})
	if !wasEmpty {
		return nil
	}
	c.flush()
	c.updateWritable()
	return nil
}

// flush writes pending requests until the queue is empty or the socket would
// block. On a write error, it records the error in writeErr and fails all
// pending requests.
func (c *Conn) flush() {
	for len(c.writeRequests) > 0 {
		wr := c.writeRequests[0]
		for len(wr.data) > 0 {
			var n int
			var err error
			if n, err = unix.Write(c.fd, wr.data); err != nil {
				if errors.Is(err, unix.EAGAIN) {
					return
				}
				if errors.Is(err, unix.EINTR) {
					continue
				}
				err = fmt.Errorf("write tcp %s->%s: %w", c.laddr, c.raddr, os.NewSyscallError("write", err))
				c.writeErr = err
				c.failWriteRequests(err)
				return
			}
			wr.data = wr.data[n:]
			if len(wr.data) == 0 {
				c.writeRequests[0] = nil
				c.writeRequests = c.writeRequests[1:]
				c.loop.Queue(func() {
					wr.cb(nil)
				})
			}
		}
	}
}

// failWriteRequests empties the queue and queues each callback with err.
func (c *Conn) failWriteRequests(err error) {
	reqs := c.writeRequests
	c.writeRequests = nil
	for _, wr := range reqs {
		c.loop.Queue(func() { wr.cb(err) })
	}
}

// CloseWrite closes the write side once pending writes are written, so the peer
// reads EOF after the data. Reading still works, and the Conn must still be
// closed with Close.
//
// cb runs once, on the loop's goroutine, after CloseWrite returns; if the loop
// is closed first, it never runs. cb gets nil once the write side is shut down,
// or the error that prevented it: a write or shutdown error, or ErrCanceled if
// the Conn is closed while writes are pending.
//
// CloseWrite returns ErrClosed if the Conn is closed, and ErrWriteClosed if
// CloseWrite was already called; cb then never runs. It panics if cb is nil.
func (c *Conn) CloseWrite(cb func(error)) error {
	if cb == nil {
		panic(panicNilCloseWriteCallback)
	}
	if c.fd == -1 {
		return ErrClosed
	}
	if c.writeState != writeOpen {
		return ErrWriteClosed
	}
	c.closeWriteCb = cb
	c.writeState = writeClosing
	c.maybeFinishCloseWrite()
	return nil
}

// finishCloseWrite marks the write side closed and queues the CloseWrite
// callback with err. Every path that completes a CloseWrite ends here.
func (c *Conn) finishCloseWrite(err error) {
	c.writeState = writeClosed
	cb := c.closeWriteCb
	c.closeWriteCb = nil
	c.loop.Queue(func() { cb(err) })
}

// maybeFinishCloseWrite finishes a pending CloseWrite once no writes are left:
// with writeErr if a write failed, else with the result of the shutdown.
func (c *Conn) maybeFinishCloseWrite() {
	if c.writeState != writeClosing || len(c.writeRequests) > 0 {
		return
	}
	if c.writeErr != nil {
		c.finishCloseWrite(c.writeErr)
		return
	}
	c.finishCloseWrite(c.shutdownWrite())
}

// shutdownWrite sends FIN after the data already in the kernel's send buffer.
func (c *Conn) shutdownWrite() error {
	if err := unix.Shutdown(c.fd, unix.SHUT_WR); err != nil {
		return fmt.Errorf("shutdown tcp %s->%s: %w", c.laddr, c.raddr, os.NewSyscallError("shutdown", err))
	}
	return nil
}
