package tcp

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"syscall"

	"github.com/zain-saqer/tinynode/internal/eventloop"
	"golang.org/x/sys/unix"
)

// ErrClosed is returned by Listener.Close and Conn.Close if the listener or
// connection is already closed.
var ErrClosed = errors.New("socket is closed")

const panicNilOnConnCallback = "tcp: nil onConn callback"
const panicNilOnErrorCallback = "tcp: nil onError callback"

// A Listener accepts TCP connections on the event loop. Create one with
// Listen.
type Listener struct {
	fd      int
	loop    *eventloop.Loop
	addr    netip.AddrPort // bound address, from getsockname
	onConn  func(*Conn)
	onError func(error)
	readBuf []byte // shared by every accepted Conn, see Conn.readBuf
}

func parseSocketAddressInet4(addrStr string) (*unix.SockaddrInet4, error) {
	host, portStr, err := net.SplitHostPort(addrStr)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return nil, fmt.Errorf("invalid port %q", portStr)
	}

	// Parse and ensure it's a valid IPv4 address. Like node, an empty host
	// means every interface. Other names would need a DNS lookup, which would
	// block the loop, so only "localhost" is accepted.
	switch {
	case host == "":
		host = "0.0.0.0"
	case host == "localhost":
		host = "127.0.0.1"
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return nil, fmt.Errorf("invalid IP address %q", host)
	}
	ip4 := ip.To4()
	if ip4 == nil {
		return nil, fmt.Errorf("not an IPv4 address %q", host)
	}
	sa := &unix.SockaddrInet4{Port: port}
	copy(sa.Addr[:], ip4)
	return sa, nil
}

// localAddr returns the address fd is bound to, as reported by getsockname.
func localAddr(fd int) (netip.AddrPort, error) {
	sa, err := unix.Getsockname(fd)
	if err != nil {
		return netip.AddrPort{}, os.NewSyscallError("getsockname", err)
	}
	return sockaddrToAddrPort(sa)
}

// sockaddrToAddrPort converts an IPv4 socket address. Other address families
// are an error, because the package only creates IPv4 sockets.
func sockaddrToAddrPort(sa unix.Sockaddr) (netip.AddrPort, error) {
	sa4, ok := sa.(*unix.SockaddrInet4)
	if !ok {
		return netip.AddrPort{}, fmt.Errorf("unexpected address type %T", sa)
	}
	return netip.AddrPortFrom(netip.AddrFrom4(sa4.Addr), uint16(sa4.Port)), nil
}

// Listen listens for TCP connections on address and returns the Listener.
// Call it before loop.Run or from a Callback.
//
// address has the form "host:port". host must be an IPv4 address, "localhost",
// or empty to listen on all interfaces. Host names are rejected, because
// resolving them would block the loop. If port is 0, the kernel picks a free
// port; Addr reports it.
//
// Listen calls onConn on the loop's goroutine for every accepted connection.
// onConn owns the Conn and must close it.
//
// Listen calls onError on the loop's goroutine when accepting a connection or
// setting it up fails. The error never stops loop.Run: the Listener keeps
// listening, and the caller decides what to do, for example call Close from
// onError to stop. An accept error that persists is reported again on every
// loop iteration while the socket stays readable. onConn and onError may close
// the Listener.
//
// The Listener keeps loop.Run running until it is closed. Listen panics if
// onConn or onError is nil.
func Listen(loop *eventloop.Loop, address string, onConn func(conn *Conn), onError func(error)) (listener *Listener, err error) {
	if onConn == nil {
		panic(panicNilOnConnCallback)
	}
	if onError == nil {
		panic(panicNilOnErrorCallback)
	}
	// Every error leaves Listen with the same prefix, like the net package:
	// "listen tcp 127.0.0.1:80: bind: address already in use". This defer runs
	// last, after the one below has closed fd.
	defer func() {
		if err != nil {
			err = fmt.Errorf("listen tcp %s: %w", address, err)
		}
	}()
	sa, err := parseSocketAddressInet4(address)
	if err != nil {
		return nil, err
	}
	// macOS cannot pass SOCK_CLOEXEC to socket: hold ForkLock so a fork in
	// another goroutine cannot copy fd into a child before it is
	// close-on-exec. On Linux, SOCK_CLOEXEC|SOCK_NONBLOCK makes this atomic.
	syscall.ForkLock.RLock()
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM, 0)
	if err != nil {
		syscall.ForkLock.RUnlock()
		return nil, os.NewSyscallError("socket", err)
	}
	defer func() {
		if err != nil {
			if cerr := unix.Close(fd); cerr != nil {
				err = errors.Join(err, os.NewSyscallError("close", cerr))
			}
		}
	}()
	unix.CloseOnExec(fd)
	syscall.ForkLock.RUnlock()
	if err = unix.SetNonblock(fd, true); err != nil {
		return nil, os.NewSyscallError("setnonblock", err)
	}
	if err = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
		return nil, os.NewSyscallError("setsockopt", err)
	}
	err = unix.Bind(fd, sa)
	if err != nil {
		return nil, os.NewSyscallError("bind", err)
	}
	err = unix.Listen(fd, 128)
	if err != nil {
		return nil, os.NewSyscallError("listen", err)
	}
	// Ask the kernel for the bound address: with port 0, only the kernel knows
	// which port it picked.
	addr, err := localAddr(fd)
	if err != nil {
		return nil, err
	}
	listener = &Listener{
		fd:      fd,
		loop:    loop,
		addr:    addr,
		onConn:  onConn,
		onError: onError,
		readBuf: make([]byte, readBufSize),
	}

	if err = loop.Subscribe(fd, eventloop.Readable, listener.onReadable); err != nil {
		return nil, err
	}
	return listener, nil
}

func (l *Listener) onReadable() {
	for {
		// onConn and onError may have closed the listener. Stop before calling
		// accept on a closed fd.
		if l.fd == -1 {
			return
		}
		// macOS has no accept4: hold ForkLock so a fork in another goroutine
		// cannot copy connFd into a child before it is close-on-exec. On
		// Linux, accept4 with SOCK_CLOEXEC|SOCK_NONBLOCK sets both flags
		// atomically, so neither the lock nor SetNonblock is needed.
		syscall.ForkLock.RLock()
		connFd, remote, err := unix.Accept(l.fd)
		if err != nil {
			syscall.ForkLock.RUnlock()
			switch err {
			case unix.EINTR, unix.ECONNABORTED:
				continue
			case unix.EAGAIN:
				return
			}
			// TODO: handle EMFILE and ENFILE differently. Returning leaves
			// the connection in the queue, so the fd stays readable and the
			// loop spins until an fd is freed.
			l.onError(fmt.Errorf("accept tcp %s: %w", l.Addr(), os.NewSyscallError("accept", err)))
			return
		}
		unix.CloseOnExec(connFd)
		syscall.ForkLock.RUnlock()
		conn, err := newConn(l.loop, connFd, remote, l.readBuf)
		if err != nil {
			// Setting up this connection failed, and newConn has already
			// closed connFd. The failure only affects this one client, so
			// report it and keep accepting.
			l.onError(fmt.Errorf("accept tcp %s: %w", l.Addr(), err))
			continue
		}
		l.onConn(conn)
	}
}

// Close stops accepting connections and closes the listening socket.
// Connections that were already accepted stay open. Close returns ErrClosed if
// the listener is already closed.
func (l *Listener) Close() error {
	if l.fd == -1 {
		return ErrClosed
	}
	fd := l.fd
	l.fd = -1
	err := l.loop.Unsubscribe(fd, eventloop.Readable)
	if cerr := unix.Close(fd); cerr != nil {
		err = errors.Join(err, os.NewSyscallError("close", cerr))
	}
	if err != nil {
		return fmt.Errorf("close tcp %s: %w", l.Addr(), err)
	}
	return nil
}

// Addr returns the local address the listener is bound to. If Listen was
// called with port 0, Addr reports the port the kernel picked.
func (l *Listener) Addr() netip.AddrPort {
	return l.addr
}
