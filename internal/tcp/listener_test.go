package tcp

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/zain-saqer/tinynode/internal/eventloop"
	"golang.org/x/sys/unix"
)

func newTestLoop(t *testing.T) *eventloop.Loop {
	t.Helper()
	loop, err := eventloop.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := loop.Close(); err != nil {
			t.Error(err)
		}
	})
	return loop
}

func newTestListener(t *testing.T, loop *eventloop.Loop, address string, onConn func(*Conn), onError func(error)) *Listener {
	t.Helper()
	l, err := Listen(loop, address, onConn, onError)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := l.Close(); err != nil && !errors.Is(err, ErrClosed) {
			t.Error(err)
		}
	})
	return l
}

func runWithTimeout(t *testing.T, loop *eventloop.Loop) error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- loop.Run()
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return")
		return nil
	}
}

func dial(t *testing.T, address string) net.Conn {
	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return conn
}

func closeConn(t *testing.T) func(conn *Conn) {
	return func(conn *Conn) {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}
}

// failOnError returns an onError callback for tests that expect no errors. It
// reports the error and stops the loop: an accept error that persists is
// reported on every iteration, so without Stop the test would spin until
// runWithTimeout gives up and hide the error under a timeout.
func failOnError(t *testing.T, loop *eventloop.Loop) func(error) {
	return func(err error) {
		t.Errorf("onError called with %v", err)
		loop.Stop()
	}
}

func TestParseSocketAddressInet4(t *testing.T) {
	tests := []struct {
		address string
		want    netip.AddrPort // checked when wantErr is false
		wantErr bool
	}{
		{address: "127.0.0.1:80", want: netip.MustParseAddrPort("127.0.0.1:80")},
		// strconv.Atoi accepts a sign; harmless, so it is allowed.
		{address: "127.0.0.1:+80", want: netip.MustParseAddrPort("127.0.0.1:80")},
		{address: ":0", want: netip.MustParseAddrPort("0.0.0.0:0")},
		{address: "localhost:8080", want: netip.MustParseAddrPort("127.0.0.1:8080")},
		{address: "127.0.0.1:65535", want: netip.MustParseAddrPort("127.0.0.1:65535")},
		{address: "127.0.0.1:0", want: netip.MustParseAddrPort("127.0.0.1:0")},
		// An IPv4-mapped IPv6 address is IPv4 (To4 succeeds), like Go's net
		// does for tcp4.
		{address: "[::ffff:127.0.0.1]:80", want: netip.MustParseAddrPort("127.0.0.1:80")},
		{address: "127.0.0.1", wantErr: true},
		{address: "127.0.0.1:abc", wantErr: true},
		{address: "127.0.0.1:-1", wantErr: true},
		{address: "127.0.0.1:65536", wantErr: true},
		{address: "[::1]:80", wantErr: true},
		{address: "example.com:80", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.address, func(t *testing.T) {
			addr, err := parseSocketAddressInet4(tt.address)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseSocketAddressInet4(%q) error = %v, wantErr %v", tt.address, err, tt.wantErr)
			}
			if tt.wantErr {
				return
			}
			got, err := sockaddrToAddrPort(addr)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("parseSocketAddressInet4(%q) = %v, want %v", tt.address, got, tt.want)
			}
		})
	}
}

// recoverPanic calls f and returns the value it panicked with, or nil if it
// returned normally.
func recoverPanic(f func()) (r any) {
	defer func() { r = recover() }()
	f()
	return nil
}

// A nil onConn is a programming mistake, so Listen must panic right away,
// where the mistake was made, instead of at the first connection inside the
// loop.
func TestListenPanicsWithNilOnConn(t *testing.T) {
	loop := newTestLoop(t)
	fn := func() {
		listener, err := Listen(loop, "127.0.0.1:0", nil, failOnError(t, loop))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := listener.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	if r := recoverPanic(fn); r != panicNilOnConnCallback {
		t.Fatalf("panic = %v, want %v", r, panicNilOnConnCallback)
	}
}

// A nil onError is a programming mistake too, so Listen must panic right
// away, like it does for a nil onConn.
func TestListenPanicsWithNilOnError(t *testing.T) {
	loop := newTestLoop(t)
	fn := func() {
		newTestListener(t, loop, "127.0.0.1:0", func(*Conn) {}, nil)
	}
	if r := recoverPanic(fn); r != panicNilOnErrorCallback {
		t.Fatalf("panic = %v, want %v", r, panicNilOnErrorCallback)
	}
}

// Every readable event ends with EAGAIN from accept. That only means the
// queue is empty, so it must not reach onError.
func TestListenerDoesNotReportEAGAIN(t *testing.T) {
	loop := newTestLoop(t)
	onConnRuns := 0
	onConn := func(conn *Conn) {
		onConnRuns++
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}
	l := newTestListener(t, loop, "127.0.0.1:0", onConn, failOnError(t, loop))
	// Close the listener from a posted callback, not from onConn. Posted
	// callbacks run after the fd callbacks of the same iteration, so the accept
	// loop has already run to EAGAIN by then. Closing in onConn would make
	// onReadable stop at its closed check before it reaches EAGAIN.
	if err := loop.Post(func() {
		if err := l.Close(); err != nil {
			t.Error(err)
			loop.Stop()
		}
	}); err != nil {
		t.Fatal(err)
	}
	dial(t, l.Addr().String())
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if onConnRuns != 1 {
		t.Fatalf("onConn = %d, want 1", onConnRuns)
	}
}

// When the port is 0, the kernel must assign a port and the Listener must
// return it.
func TestListenOnPortZeroReportsKernelPort(t *testing.T) {
	loop := newTestLoop(t)
	listener := newTestListener(t, loop, "127.0.0.1:0", closeConn(t), failOnError(t, loop))
	addr := listener.Addr()
	if addr.Port() == 0 {
		t.Errorf("Addr().Port() = 0, want the port the kernel picked")
	}
	want := netip.MustParseAddr("127.0.0.1")
	if got := addr.Addr(); got != want {
		t.Errorf("Addr().Addr() = %v, want %v", got, want)
	}
}

func TestListenInvalidAddressReturnsError(t *testing.T) {
	loop := newTestLoop(t)
	l, err := Listen(loop, "127.0.0.1:foo", closeConn(t), failOnError(t, loop))
	if err == nil {
		if err := l.Close(); err != nil {
			t.Error(err)
		}
		t.Fatal("expected error")
	}
	if !strings.HasPrefix(err.Error(), "listen tcp 127.0.0.1:foo:") {
		t.Errorf("err = %v, want prefix %q", err, "listen tcp 127.0.0.1:foo:")
	}
}

// Listening on the address of a running listener fails with EADDRINUSE.
func TestListenAddressInUseReturnsEADDRINUSE(t *testing.T) {
	loop := newTestLoop(t)
	l := newTestListener(t, loop, "127.0.0.1:0", closeConn(t), failOnError(t, loop))
	l2, err := Listen(loop, l.Addr().String(), closeConn(t), failOnError(t, loop))
	if !errors.Is(err, unix.EADDRINUSE) {
		t.Errorf("err = %v, want %v", err, unix.EADDRINUSE)
	}
	if err == nil {
		if err := l2.Close(); err != nil {
			t.Error(err)
		}
	}
}

// A connection dialed before Run is accepted and passed to onConn exactly
// once. onConn closes the listener, so this also checks that onReadable stops
// after its callback closed the listener, and that Run then returns nil.
func TestListenerAcceptsConnection(t *testing.T) {
	loop := newTestLoop(t)
	accepted := 0
	var l *Listener
	onConn := func(conn *Conn) {
		accepted++
		if err := errors.Join(conn.Close(), l.Close()); err != nil {
			t.Error(err)
		}
	}
	l = newTestListener(t, loop, "127.0.0.1:0", onConn, failOnError(t, loop))
	dial(t, l.Addr().String())
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if accepted != 1 {
		t.Errorf("accepted = %d, want 1", accepted)
	}
}

// All connections queued before Run are accepted from a single readable event,
// in one loop iteration. Counting at the end is not enough: with
// level-triggered polling, accepting one connection per event would also reach
// 3, over three iterations. So the first onConn posts a callback. Posted
// callbacks run after the fd callbacks of the same iteration, so it sees all 3
// only if onReadable kept accepting until EAGAIN.
func TestListenerAcceptsAllQueuedConnections(t *testing.T) {
	loop := newTestLoop(t)
	accepted := 0
	var l *Listener
	onConn := func(conn *Conn) {
		accepted++
		err := conn.Close()
		switch accepted {
		case 1:
			err = errors.Join(err, loop.Post(func() {
				if accepted != 3 {
					t.Errorf("accepted = %d, want 3", accepted)
				}
			}))
		case 3:
			err = errors.Join(err, l.Close())
		}
		if err != nil {
			t.Error(err)
		}
	}
	l = newTestListener(t, loop, "127.0.0.1:0", onConn, failOnError(t, loop))
	dial(t, l.Addr().String())
	dial(t, l.Addr().String())
	dial(t, l.Addr().String())
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
}

// Closing an idle listener from inside the loop must unsubscribe it. Closing
// the fd drops the kernel's registration but not the loop's subscription, and
// that subscription alone would keep Run running forever. No client connects,
// so onReadable never runs: this covers Close on its own.
func TestRunReturnsAfterListenerClose(t *testing.T) {
	loop := newTestLoop(t)
	l := newTestListener(t, loop, "127.0.0.1:0", closeConn(t), failOnError(t, loop))
	if err := loop.Post(func() {
		if err := l.Close(); err != nil {
			t.Error(err)
			loop.Stop()
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
}

// A second Close returns ErrClosed and must not close the fd number again.
// After the first Close, the kernel gives the lowest free number, usually the
// listener's old fd, to the next file opened. The test opens /dev/null to take
// that number, then checks that the second Close left the file open.
func TestListenerCloseTwiceDoesNotCloseReusedFd(t *testing.T) {
	loop := newTestLoop(t)
	l := newTestListener(t, loop, "127.0.0.1:0", closeConn(t), failOnError(t, loop))
	fd := l.fd
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open("/dev/null")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := file.Close(); err != nil {
			t.Error(err)
		}
	})
	newFd := int(file.Fd())
	if newFd != fd {
		t.Skipf("fd %d was not reused (got %d), cannot check reuse", fd, newFd)
	}
	if err := l.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("second Close() = %v, want %v", err, ErrClosed)
	}
	if _, err := unix.FcntlInt(uintptr(newFd), unix.F_GETFD, 0); err != nil {
		t.Fatal(err)
	}
}
