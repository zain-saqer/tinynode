package tcp

import (
	"errors"
	"fmt"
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

func newTestListener(t *testing.T, loop *eventloop.Loop, address string, onConn func(*Conn) error) *Listener {
	t.Helper()
	l, err := Listen(loop, address, onConn)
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

func closeConn(conn *Conn) error { return conn.Close() }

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
		listener, err := Listen(loop, "127.0.0.1:0", nil)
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

// When the port is 0, the kernel must assign a port and the Listener must
// return it.
func TestListenOnPortZeroReportsKernelPort(t *testing.T) {
	loop := newTestLoop(t)
	listener := newTestListener(t, loop, "127.0.0.1:0", closeConn)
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
	_, err := Listen(loop, "127.0.0.1:foo", closeConn)
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.HasPrefix(err.Error(), "listen tcp 127.0.0.1:foo:") {
		t.Errorf("err = %v, want prefix %q", err, "listen tcp 127.0.0.1:foo:")
	}
}

func TestListenAddressInUseReturnsEADDRINUSE(t *testing.T) {
	// Listen on 127.0.0.1:0, then Listen again on the same Addr().
	// errors.Is(err, unix.EADDRINUSE) must be true.
	t.Skip("TODO")
}

// A connection dialed before Run is accepted and passed to onConn exactly
// once. onConn closes the listener, so this also checks that onReadable stops
// after its callback closed the listener, and that Run then returns nil.
func TestListenerAcceptsConnection(t *testing.T) {
	loop := newTestLoop(t)
	accepted := 0
	var l *Listener
	l = newTestListener(t, loop, "127.0.0.1:0", func(conn *Conn) error {
		accepted++
		return errors.Join(conn.Close(), l.Close())
	})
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
	l = newTestListener(t, loop, "127.0.0.1:0", func(conn *Conn) error {
		accepted++
		err := conn.Close()
		switch accepted {
		case 1:
			err = errors.Join(err, loop.Post(func() error {
				if accepted != 3 {
					return fmt.Errorf("accepted = %d, want 3", accepted)
				}
				return nil
			}))
		case 3:
			err = errors.Join(err, l.Close())
		}
		return err
	})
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
	l := newTestListener(t, loop, "127.0.0.1:0", closeConn)
	if err := loop.Post(func() error {
		return l.Close()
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
	l := newTestListener(t, loop, "127.0.0.1:0", closeConn)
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

// An error returned by onConn stops Run, and Run returns it so the caller can
// match it with errors.Is.
func TestOnConnErrorStopsRun(t *testing.T) {
	loop := newTestLoop(t)
	errSentinel := errors.New("sentinel error")
	var serverConn *Conn
	l := newTestListener(t, loop, "127.0.0.1:0", func(conn *Conn) error {
		serverConn = conn
		return errSentinel
	})
	t.Cleanup(func() {
		// serverConn is nil if the test failed before onConn ran.
		if serverConn == nil {
			return
		}
		if err := serverConn.Close(); err != nil {
			t.Error(err)
		}
	})
	dial(t, l.Addr().String())
	if err := runWithTimeout(t, loop); !errors.Is(err, errSentinel) {
		t.Fatalf("Run() = %v, want %v", err, errSentinel)
	}
}
