package tcp

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zain-saqer/tinynode/internal/eventloop"
	"github.com/zain-saqer/tinynode/internal/testutil"
	"golang.org/x/sys/unix"
)

// fail reports an error from a loop callback and stops the loop, so a
// broken conn does not keep it running until runWithTimeout gives up.
func fail(t *testing.T, loop *eventloop.Loop, format string, args ...any) {
	t.Helper()
	t.Errorf(format, args...)
	loop.Stop()
}

// listenAndDial listens on address and dials it once on 127.0.0.1. It returns
// the loop, not yet running, and the client side. Do what the test needs with
// the client, then run the loop with runWithTimeout: the kernel buffers what
// the client writes or closes before that.
//
// When the loop runs, it accepts the conn, calls onConn with it, and closes the
// listener when onConn returns. onConn runs on the loop's goroutine: use
// t.Error there, never t.Fatal or t.Skip. onConn owns the conn and must close
// it. address must accept connections on 127.0.0.1.
func listenAndDial(t *testing.T, address string, onConn func(*Conn)) (*eventloop.Loop, net.Conn) {
	t.Helper()
	loop := newTestLoop(t)
	var l *Listener
	onConnWrapper := func(conn *Conn) {
		defer func() {
			if err := l.Close(); err != nil {
				t.Error(err)
			}
		}()
		onConn(conn)
	}
	l = newTestListener(t, loop, address, onConnWrapper, failOnError(t, loop))
	client := dial(t, netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), l.Addr().Port()).String())
	return loop, client
}

func TestConnAddrsMatchClient(t *testing.T) {
	var connLAddr, connRAddr netip.AddrPort
	onConn := func(conn *Conn) {
		connLAddr = conn.LocalAddr()
		connRAddr = conn.RemoteAddr()
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}
	// Listen on every interface: the conn's local address must be the one the
	// client dialed (127.0.0.1), not the listener's 0.0.0.0.
	loop, client := listenAndDial(t, "0.0.0.0:0", onConn)
	clientLAddr := client.LocalAddr().(*net.TCPAddr).AddrPort()
	clientRAddr := client.RemoteAddr().(*net.TCPAddr).AddrPort()
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if connLAddr != clientRAddr {
		t.Errorf("conn.LocalAddr() = %v, want %v", connLAddr, clientRAddr)
	}
	if connRAddr != clientLAddr {
		t.Errorf("conn.RemoteAddr() = %v, want %v", connRAddr, clientLAddr)
	}
}

func TestAcceptedConnIsNonBlockingAndCloseOnExec(t *testing.T) {
	onConn := func(conn *Conn) {
		// On macOS (BSD), accept copies O_NONBLOCK from the listening socket,
		// so this check cannot fail here. It protects the Linux port, where
		// accept does not copy it. FD_CLOEXEC is never copied.
		if flags, err := unix.FcntlInt(uintptr(conn.fd), unix.F_GETFL, 0); err != nil {
			t.Error(err)
		} else if flags&unix.O_NONBLOCK == 0 {
			t.Errorf("F_GETFL = %#x, want O_NONBLOCK set", flags)
		}
		if fdFlags, err := unix.FcntlInt(uintptr(conn.fd), unix.F_GETFD, 0); err != nil {
			t.Error(err)
		} else if fdFlags&unix.FD_CLOEXEC == 0 {
			t.Errorf("F_GETFD = %#x, want FD_CLOEXEC set", fdFlags)
		}
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}
	loop, _ := listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
}

func TestConnCloseTwiceReturnsErrClosed(t *testing.T) {
	connFd, fileFd := -1, -1
	onConn := func(conn *Conn) {
		connFd = conn.fd
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
		file, err := os.Open("/dev/null")
		if err != nil {
			t.Error(err)
			return
		}
		t.Cleanup(func() {
			if err := file.Close(); err != nil {
				t.Error(err)
			}
		})
		fileFd = int(file.Fd())
		if err := conn.Close(); !errors.Is(err, ErrClosed) {
			t.Errorf("second conn.Close() = %v, want ErrClosed", err)
		}
	}
	loop, _ := listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if connFd == -1 {
		t.Fatal("onConn was not called")
	}
	if fileFd != connFd {
		t.Skipf("fd %d was not reused (got %d)", connFd, fileFd)
	}
	if _, err := unix.FcntlInt(uintptr(fileFd), unix.F_GETFD, 0); err != nil {
		t.Errorf("fd %d was closed by the second Close: %v", fileFd, err)
	}
}

// The server's close sends a FIN, which the client reads as EOF.
func TestConnCloseIsSeenByClient(t *testing.T) {
	loop, client := listenAndDial(t, "127.0.0.1:0", closeConn(t))
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var buf [1]byte
	if n, err := client.Read(buf[:]); n != 0 || err != io.EOF {
		t.Errorf("client.Read = %d, %v, want 0, io.EOF", n, err)
	}
}

// TCP is a byte stream: one write may arrive in several reads. So the client
// writes and then sends a FIN, and cb collects chunks until io.EOF.
func TestConnReadDeliversData(t *testing.T) {
	var got []byte
	sawEOF := false
	onConn := func(conn *Conn) {
		cb := func(data []byte, err error) {
			if err == io.EOF {
				sawEOF = true
				if err := conn.Close(); err != nil {
					t.Error(err)
				}
				return
			}
			if err != nil {
				t.Errorf("cb got err %v, want data or io.EOF", err)
				return
			}
			// data is only valid until cb returns, so copy it.
			got = append(got, data...)
		}
		if err := conn.StartReading(cb); err != nil {
			t.Error(err)
		}
	}
	loop, client := listenAndDial(t, "127.0.0.1:0", onConn)
	if _, err := client.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	// CloseWrite sends the FIN but keeps the client open, so dial's cleanup
	// can still close it.
	if err := client.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if !sawEOF {
		t.Error("cb did not get io.EOF")
	}
	if string(got) != "hello" {
		t.Errorf("read %q, want %q", got, "hello")
	}
}

func TestConnReadLargePayloadArrivesInOrder(t *testing.T) {
	var got []byte
	sawEOF := false
	onConn := func(conn *Conn) {
		cb := func(data []byte, err error) {
			if err == io.EOF {
				sawEOF = true
				if err := conn.Close(); err != nil {
					t.Error(err)
				}
				return
			}
			if err != nil {
				t.Error(err)
				return
			}
			got = append(got, data...)
		}
		if err := conn.StartReading(cb); err != nil {
			t.Error(err)
		}
	}
	loop, client := listenAndDial(t, "127.0.0.1:0", onConn)
	sent := make([]byte, 1<<20)
	for i := range len(sent) {
		sent[i] = byte(i % 251)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := client.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
			t.Error(err)
			return
		}
		if _, err := client.Write(sent); err != nil {
			t.Error(err)
			return
		}
		if err := client.(*net.TCPConn).CloseWrite(); err != nil {
			t.Error(err)
		}
	})
	defer wg.Wait()
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if !sawEOF {
		t.Error("cb did not get io.EOF")
	}
	if !bytes.Equal(got, sent) {
		// The payload is too large to print: report where it first differs.
		i := 0
		for i < len(got) && i < len(sent) && got[i] == sent[i] {
			i++
		}
		t.Errorf("read %d bytes, sent %d; first difference at byte %d", len(got), len(sent), i)
	}
}

func TestConnReadEOFOnce(t *testing.T) {
	cbRuns := 0
	sawEOF := false
	var c *Conn
	onConn := func(conn *Conn) {
		c = conn
		cb := func(data []byte, err error) {
			cbRuns++
			if err == io.EOF {
				sawEOF = true
				return
			}
			if err != nil {
				t.Error(err)
			}
		}
		if err := conn.StartReading(cb); err != nil {
			t.Error(err)
		}
	}
	loop, client := listenAndDial(t, "127.0.0.1:0", onConn)
	if err := client.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	// Let the loop run more iterations before checking: the fd stays readable
	// at EOF, so an EOF that is delivered again would show up here.
	timeoutRan := false
	loop.AddTimeout(50*time.Millisecond, func() {
		timeoutRan = true
		if c == nil {
			t.Error("onConn was not called")
			return
		}
		if cbRuns != 1 {
			t.Errorf("cbRuns = %d, want 1", cbRuns)
		}
		if !sawEOF {
			t.Error("expected cb to get io.EOF")
		}
		if err := c.Close(); err != nil {
			t.Errorf("Close after EOF = %v, want nil (EOF must leave the conn open)", err)
		}
	})
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if !timeoutRan {
		t.Error("expected timeout to run")
	}
}

// A reset makes read fail with ECONNRESET. A read error closes the conn before
// cb runs, so Close in cb returns ErrClosed.
func TestConnReadResetReportsECONNRESET(t *testing.T) {
	cbRuns := 0
	var readErr, closeErr error
	var wantPrefix string
	connected := make(chan struct{})
	onConnRuns := 0
	onConn := func(conn *Conn) {
		onConnRuns++
		if onConnRuns == 1 {
			close(connected)
		}
		cb := func(data []byte, err error) {
			cbRuns++
			readErr = err
			wantPrefix = fmt.Sprintf("read tcp %s->%s", conn.LocalAddr(), conn.RemoteAddr())
			closeErr = conn.Close()
		}
		if err := conn.StartReading(cb); err != nil {
			t.Error(err)
		}
	}
	loop, client := listenAndDial(t, "127.0.0.1:0", onConn)
	var wg sync.WaitGroup
	wg.Go(func() {
		select {
		case <-connected:
		case <-time.After(time.Second):
			t.Error("timed out waiting for onConn")
			return
		}
		if err := client.(*net.TCPConn).SetLinger(0); err != nil {
			t.Error(err)
		}
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	defer wg.Wait()
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if cbRuns != 1 {
		t.Errorf("cb ran %d times, want 1", cbRuns)
	}
	if !errors.Is(readErr, unix.ECONNRESET) {
		t.Errorf("cb err = %v, want ECONNRESET", readErr)
	}
	if readErr != nil && !strings.HasPrefix(readErr.Error(), wantPrefix) {
		t.Errorf("cb err = %q, want prefix %q", readErr, wantPrefix)
	}
	if !errors.Is(closeErr, ErrClosed) {
		t.Errorf("Close in cb = %v, want ErrClosed (a read error must close the conn)", closeErr)
	}
}

func TestConnsOfOneListenerGetOnlyTheirOwnData(t *testing.T) {
	loop := newTestLoop(t)
	var l *Listener
	received := make(map[netip.AddrPort]string)
	accepted := 0
	onConn := func(conn *Conn) {
		accepted++
		if accepted == 2 {
			if err := l.Close(); err != nil {
				t.Error(err)
			}
		}
		allData := ""
		cb := func(data []byte, err error) {
			if err == io.EOF {
				received[conn.RemoteAddr()] = allData
				if err := conn.Close(); err != nil {
					t.Error(err)
				}
				return
			}
			if err != nil {
				t.Errorf("cb err = %v, want nil or io.EOF", err)
				return
			}
			allData += string(data)
		}
		if err := conn.StartReading(cb); err != nil {
			t.Error(err)
		}
	}
	l = newTestListener(t, loop, "127.0.0.1:0", onConn, failOnError(t, loop))
	// send dials the listener, writes data and sends a FIN. It returns the
	// client's address, which is the conn's RemoteAddr on the server.
	send := func(data string) netip.AddrPort {
		t.Helper()
		client := dial(t, l.Addr().String())
		if _, err := client.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
		if err := client.(*net.TCPConn).CloseWrite(); err != nil {
			t.Fatal(err)
		}
		return client.LocalAddr().(*net.TCPAddr).AddrPort()
	}
	const first, second = "first", "second-longer"
	addr1 := send(first)
	addr2 := send(second)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if got := received[addr1]; got != first {
		t.Errorf("received[%v] = %q, want %q", addr1, got, first)
	}
	if got := received[addr2]; got != second {
		t.Errorf("received[%v] = %q, want %q", addr2, got, second)
	}
}

func TestConnCloseInReadCallback(t *testing.T) {
	var (
		cbRuns   int
		got      string // data of the first call; string copies it out of the shared buffer
		readErr  error  // err of the first call
		closeErr error
	)
	onConn := func(conn *Conn) {
		cb := func(data []byte, err error) {
			cbRuns++
			if cbRuns > 1 {
				return
			}
			got, readErr = string(data), err
			closeErr = conn.Close()
		}
		if err := conn.StartReading(cb); err != nil {
			t.Error(err)
		}
	}
	loop, client := listenAndDial(t, "127.0.0.1:0", onConn)
	if _, err := client.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if cbRuns != 1 {
		t.Errorf("cb called %d times, want 1", cbRuns)
	}
	if got != "hello" || readErr != nil {
		t.Errorf("cb got %q, %v, want %q, nil", got, readErr, "hello")
	}
	if closeErr != nil {
		t.Errorf("Close in cb = %v, want nil", closeErr)
	}
	buf := make([]byte, 1)
	if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := client.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("client.Read() = %d, %v, want 0, io.EOF", n, err)
	}
}

func TestConnStopReadingPausesDelivery(t *testing.T) {
	// cb stops reading after the first chunk. Data that arrives while stopped
	// stays in the kernel buffer and is delivered after StartReading.
	sawEOF := false
	stopped := false
	firstChunk := true
	var client net.Conn
	var loop *eventloop.Loop
	sent := "hello"
	received := ""
	onConn := func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		var cb func([]byte, error)
		cb = func(data []byte, err error) {
			if stopped {
				fail(t, loop, "cb called while stopped with %q, %v", data, err)
				return
			}
			if firstChunk {
				firstChunk = false
				if err != nil {
					fail(t, loop, "cb got err = %v, want nil", err)
					return
				}
				if err := conn.StopReading(); err != nil {
					fail(t, loop, "StopReading() = %v", err)
					return
				}
				stopped = true
				if _, err := client.Write([]byte(sent)); err != nil {
					fail(t, loop, "client.Write() = %v", err)
					return
				}
				if err := client.(*net.TCPConn).CloseWrite(); err != nil {
					fail(t, loop, "client.CloseWrite() = %v", err)
					return
				}
				loop.AddTimeout(10*time.Millisecond, func() {
					stopped = false
					if err := conn.StartReading(cb); err != nil {
						fail(t, loop, "StartReading() = %v", err)
					}
				})
				return
			}
			if err == io.EOF {
				sawEOF = true
				if err := conn.Close(); err != nil {
					fail(t, loop, "Close() = %v", err)
				}
				return
			}
			if err != nil {
				fail(t, loop, "cb got err = %v, want nil", err)
				return
			}
			received += string(data)
		}
		if err := conn.StartReading(cb); err != nil {
			fail(t, loop, "StartReading() = %v", err)
		}
	}
	loop, client = listenAndDial(t, "127.0.0.1:0", onConn)
	if _, err := client.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if !sawEOF {
		t.Error("cb never saw EOF")
	}
	if received != sent {
		t.Errorf("cb received %q, want %q", received, sent)
	}
}

func TestConnStopReadingWhenNotReading(t *testing.T) {
	// StopReading returns nil on a conn that never called StartReading, and
	// when called twice after StartReading.
	var loop *eventloop.Loop
	loop, _ = listenAndDial(t, "127.0.0.1:0", func(conn *Conn) {
		if err := conn.StopReading(); err != nil {
			fail(t, loop, "StopReading() before StartReading = %v, want nil", err)
		}
		if err := conn.StartReading(func([]byte, error) {}); err != nil {
			fail(t, loop, "StartReading() = %v, want nil", err)
		}
		if err := conn.StopReading(); err != nil {
			fail(t, loop, "first StopReading() = %v, want nil", err)
		}
		if err := conn.StopReading(); err != nil {
			fail(t, loop, "second StopReading() = %v, want nil", err)
		}
		if err := conn.Close(); err != nil {
			fail(t, loop, "Close() = %v, want nil", err)
		}
	})
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
}

func TestConnStartReadingReplacesCallback(t *testing.T) {
	// cb1 calls StartReading(cb2) on the first chunk. Data sent after that
	// goes only to cb2, and cb1 is never called again.
	var loop *eventloop.Loop
	var client net.Conn
	firstCbReplaced := false
	sent := "hello"
	received := ""
	loop, client = listenAndDial(t, "127.0.0.1:0", func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		cb1 := func(data []byte, err error) {
			if firstCbReplaced {
				fail(t, loop, "first callback was called after second StartReading()")
				return
			}
			if err != nil {
				fail(t, loop, "cb1 got err = %v, want nil", err)
				return
			}
			cb2 := func(data []byte, err error) {
				if err == io.EOF {
					if err := conn.Close(); err != nil {
						fail(t, loop, "conn.Close() = %v, want nil", err)
					}
					return
				}
				if err != nil {
					fail(t, loop, "cb2 got err = %v, want nil", err)
					return
				}
				received += string(data)
			}
			if err := conn.StartReading(cb2); err != nil {
				fail(t, loop, "second StartReading() = %v, want nil", err)
				return
			}
			firstCbReplaced = true
			if _, err := client.Write([]byte(sent)); err != nil {
				fail(t, loop, "client.Write() = %v, want nil", err)
				return
			}
			if err := client.(*net.TCPConn).CloseWrite(); err != nil {
				fail(t, loop, "client.CloseWrite() = %v, want nil", err)
			}
		}
		if err := conn.StartReading(cb1); err != nil {
			fail(t, loop, "first StartReading() = %v, want nil", err)
		}
	})
	if _, err := client.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if received != sent {
		t.Errorf("received = %q, want %q", received, sent)
	}
}

func TestConnStartReadingPanicsWithNilCallback(t *testing.T) {
	// StartReading(nil) panics with panicNilReadCallback. The panic is
	// recovered inside onConn, so it never unwinds through the loop.
	var loop *eventloop.Loop
	loop, _ = listenAndDial(t, "127.0.0.1:0", func(conn *Conn) {
		defer func() {
			if err := conn.Close(); err != nil {
				fail(t, loop, "conn.Close() = %v, want nil", err)
			}
		}()
		fn := func() {
			if err := conn.StartReading(nil); err != nil {
				fail(t, loop, "conn.StartReading() = %v, want panic", err)
			}
		}
		if r := testutil.RecoverPanic(fn); r != panicNilReadCallback {
			fail(t, loop, "recovered = %v, want %v", r, panicNilReadCallback)
		}
	})
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
}

func TestConnMethodsReturnErrClosedAfterClose(t *testing.T) {
	// Close a conn that is reading. After that, StartReading, StopReading and
	// Close return an error with errors.Is(err, ErrClosed), and LocalAddr and
	// RemoteAddr still return the addresses from before the close.
	var loop *eventloop.Loop
	loop, _ = listenAndDial(t, "127.0.0.1:0", func(conn *Conn) {
		raddr, laddr := conn.RemoteAddr(), conn.LocalAddr()
		cb := func(data []byte, err error) {}
		if err := conn.StartReading(cb); err != nil {
			fail(t, loop, "conn.StartReading() = %v, want nil", err)
		}
		if err := conn.Close(); err != nil {
			fail(t, loop, "conn.Close() = %v, want nil", err)
		}
		if raddr != conn.RemoteAddr() {
			fail(t, loop, "conn.RemoteAddr() = %v, want %v", conn.RemoteAddr(), raddr)
		}
		if laddr != conn.LocalAddr() {
			fail(t, loop, "conn.LocalAddr() = %v, want %v", conn.LocalAddr(), laddr)
		}
		if err := conn.StartReading(cb); !errors.Is(err, ErrClosed) {
			fail(t, loop, "conn.StartReading() = %v, want ErrClosed", err)
		}
		if err := conn.StopReading(); !errors.Is(err, ErrClosed) {
			fail(t, loop, "conn.StopReading() = %v, want ErrClosed", err)
		}
		if err := conn.Close(); !errors.Is(err, ErrClosed) {
			fail(t, loop, "conn.Close() = %v, want ErrClosed", err)
		}
	})
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
}
