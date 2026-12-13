package tcp

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"slices"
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

func failErr(t *testing.T, loop *eventloop.Loop, err error) {
	t.Helper()
	t.Error(err)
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

// A reset makes read fail with ECONNRESET.
func TestConnReadResetReportsECONNRESET(t *testing.T) {
	var loop *eventloop.Loop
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
			loop.AddTimeout(10*time.Millisecond, func() {
				closeErr = conn.Close()
			})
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
	if closeErr != nil {
		t.Errorf("Close after read error = %v, want nil", closeErr)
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
		if err := conn.Write([]byte{0}, func(error) {}); !errors.Is(err, ErrClosed) {
			fail(t, loop, "conn.Write() = %v, want ErrClosed", err)
		}
		if err := conn.Close(); !errors.Is(err, ErrClosed) {
			fail(t, loop, "conn.Close() = %v, want ErrClosed", err)
		}
		if err := conn.CloseWrite(func(error) {}); !errors.Is(err, ErrClosed) {
			fail(t, loop, "conn.CloseWrite() = %v, want ErrClosed", err)
		}
	})
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
}

// Closing a conn after its loop is closed is cleanup and must not panic, even
// with writes still pending. Loop.Close dropped everything queued, so the
// pending write callbacks are dropped too: they never run.
func TestConnCloseAfterLoopCloseDropsPendingWrites(t *testing.T) {
	var loop *eventloop.Loop
	var serverConn *Conn
	serverFD := -1
	cbRuns := 0
	onConn := func(conn *Conn) {
		serverConn = conn
		serverFD = conn.fd
		if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 100); err != nil {
			fail(t, loop, "fcntl(F_GETFD) after Close = %v, want EBADF", err)
			return
		}
		buf := make([]byte, 1<<20)
		if err := conn.Write(buf, func(err error) { cbRuns++ }); err != nil {
			failErr(t, loop, err)
			return
		}
		if len(conn.writeRequests) == 0 {
			fail(t, loop, "len(conn.writeRequests = %d), want > 0", len(conn.writeRequests))
			return
		}
		loop.Stop()
	}
	loop, _ = listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if serverConn == nil {
		t.Fatal("onConn was not called")
	}
	if err := loop.Close(); err != nil {
		t.Error(err)
	}
	fn := func() {
		if err := serverConn.Close(); err != nil {
			t.Error(err)
		}
	}
	if r := testutil.RecoverPanic(fn); r != nil {
		t.Errorf("Close panicked: %v", r)
	}
	if _, err := unix.FcntlInt(uintptr(serverFD), unix.F_GETFD, 0); !errors.Is(err, unix.EBADF) {
		t.Errorf("err = %v, want EBADF", err)
	}
	if cbRuns != 0 {
		t.Errorf("write callback ran %d times, want 0", cbRuns)
	}
}

// A small Write reaches the client, and cb runs once with nil. cb closes the
// conn, so the client then reads EOF: Close sends the FIN after the data.
func TestConnWriteDeliversData(t *testing.T) {
	var loop *eventloop.Loop
	sent := "hello"
	cbRuns := 0
	var cbErr error
	onConn := func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		cb := func(err error) {
			cbRuns++
			cbErr = err
			if err := conn.Close(); err != nil {
				failErr(t, loop, err)
				return
			}
		}
		if err := conn.Write([]byte(sent), cb); err != nil {
			failErr(t, loop, err)
			return
		}
	}
	loop, client := listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	received, err := io.ReadAll(client)
	if err != nil {
		t.Fatal(err)
	}
	if sent != string(received) {
		t.Errorf("client got %q, want %q", received, sent)
	}
	if cbRuns != 1 {
		t.Errorf("cbRuns = %d, want 1", cbRuns)
	}
	if cbErr != nil {
		t.Errorf("cbErr = %v, want nil", cbErr)
	}
}

// Writes that cannot finish at once complete on Writable events. SO_SNDBUF is
// shrunk so the kernel takes only a little at a time, and the writes have
// uneven sizes so they end at odd offsets within a kernel write. Every byte
// reaches the client once and in order, and each cb runs once, with nil, in
// Write order. The last cb closes the conn, so the client reads EOF after the
// data.
func TestConnWriteLargePayloadArrivesInOrder(t *testing.T) {
	sizes := []int{1, 1000, 64<<10 + 7, 3, 200 << 10, 1}
	total := 0
	for _, size := range sizes {
		total += size
	}
	// The pattern repeats every 251 bytes. 251 is prime and divides none of
	// the sizes, so writes delivered out of order change the stream.
	sent := make([]byte, total)
	for i := range sent {
		sent[i] = byte(i % 251)
	}

	// Exported fields, so %v prints the error text, not a pointer.
	type result struct {
		Write int
		Err   error
	}
	var loop *eventloop.Loop
	var results []result
	var watching bool
	onConn := func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 1000); err != nil {
			fail(t, loop, "setsockopt(SO_SNDBUF) = %v", err)
			return
		}
		offset := 0
		for i, size := range sizes {
			cb := func(err error) {
				results = append(results, result{i, err})
				// Close after the last cb, whatever the outcome: with
				// nothing left subscribed, Run returns.
				if len(results) == len(sizes) {
					if err := conn.Close(); err != nil {
						t.Error(err)
					}
				}
			}
			if err := conn.Write(sent[offset:offset+size], cb); err != nil {
				failErr(t, loop, err)
				return
			}
			offset += size
		}
		watching = conn.writeWatching
	}
	loop, client := listenAndDial(t, "127.0.0.1:0", onConn)

	// The client must read while the loop runs: the data does not fit in the
	// socket buffers. The goroutine only sets variables, never calls t, so it
	// is harmless if it outlives a failed test.
	var received []byte
	var readErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		if readErr = client.SetReadDeadline(time.Now().Add(3 * time.Second)); readErr != nil {
			return
		}
		received, readErr = io.ReadAll(client)
	})
	err := runWithTimeout(t, loop)
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}

	if !watching {
		t.Error("all writes finished at once; want some to wait for Writable")
	}
	if readErr != nil {
		t.Errorf("client read: %v", readErr)
	}
	if !bytes.Equal(received, sent) {
		i := 0
		for i < min(len(received), len(sent)) && received[i] == sent[i] {
			i++
		}
		t.Errorf("client got %d bytes, want %d; first difference at byte %d", len(received), len(sent), i)
	}
	want := make([]result, len(sizes))
	for i := range want {
		want[i] = result{Write: i}
	}
	if !slices.Equal(results, want) {
		t.Errorf("cb results = %v, want %v", results, want)
	}
}

// cb never runs inside Write: not for a write that completes at once, an empty
// write, or a Write after a write error.
func TestConnWriteCallbackRunsAfterWriteReturns(t *testing.T) {
	tests := []struct {
		name     string
		data     []byte
		writeErr error
	}{
		{"small", []byte{0}, nil},
		{"empty", []byte{}, nil},
		{"write-err", []byte{0}, errors.New("test write error")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var loop *eventloop.Loop
			cbRuns := 0
			var cbErr error
			onConn := func(conn *Conn) {
				t.Cleanup(func() {
					if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
						t.Error(err)
					}
				})
				returned := false
				conn.writeErr = tt.writeErr
				cb := func(err error) {
					cbRuns++
					cbErr = err
					if !returned {
						fail(t, loop, "cb called before Write returned")
						return
					}
					if err := conn.Close(); err != nil {
						failErr(t, loop, err)
					}
				}
				if err := conn.Write(tt.data, cb); err != nil {
					failErr(t, loop, err)
					return
				}
				returned = true
			}
			loop, _ = listenAndDial(t, "127.0.0.1:0", onConn)
			if err := runWithTimeout(t, loop); err != nil {
				t.Fatal(err)
			}
			if cbErr != tt.writeErr {
				t.Errorf("cb error = %v, want %v", cbErr, tt.writeErr)
			}
			if cbRuns != 1 {
				t.Errorf("cb called %d times, want 1", cbRuns)
			}
		})
	}
}

// Write(nil, cb) and Write([]byte{}, cb) return nil, and cb runs once
// with nil. Nothing reaches the client.
func TestConnWriteEmptyCallsCallback(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{"nil", nil},
		{"empty", []byte{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var loop *eventloop.Loop
			cbRuns := 0
			var cbErr error
			onConn := func(conn *Conn) {
				t.Cleanup(func() {
					if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
						t.Error(err)
					}
				})
				cb := func(err error) {
					cbRuns++
					cbErr = err
					if err := conn.Close(); err != nil {
						failErr(t, loop, err)
					}
				}
				if err := conn.Write(tt.data, cb); err != nil {
					failErr(t, loop, err)
					return
				}
			}
			var client net.Conn
			loop, client = listenAndDial(t, "127.0.0.1:0", onConn)
			if err := runWithTimeout(t, loop); err != nil {
				t.Fatal(err)
			}
			if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			if buf, err := io.ReadAll(client); err != nil || len(buf) != 0 {
				t.Errorf("io.ReadAll = %q, %v, want no data, nil", buf, err)
			}
			if cbErr != nil {
				t.Errorf("cb error = %v, want nil", cbErr)
			}
			if cbRuns != 1 {
				t.Errorf("cbRuns = %d, want 1", cbRuns)
			}
		})
	}
}

// A Write from a cb while an earlier write is still pending goes behind it.
// A completes at once and B stays pending (SO_SNDBUF is shrunk), so A's cb
// writes C while B is queued. The client gets A, B, C in order, and the cbs
// run A, B, C.
func TestConnWriteFromCallback(t *testing.T) {
	sizes := []int{1, 5000, 10}
	total := 0
	for _, size := range sizes {
		total += size
	}
	sent := make([]byte, total)
	for i := range sent {
		sent[i] = byte(i % 251)
	}
	var watching bool
	var loop *eventloop.Loop
	var order []string
	onConn := func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 1000); err != nil {
			fail(t, loop, "setsockopt(SO_SNDBUF) = %v", err)
			return
		}
		// send writes the next size bytes of sent, so the sends must run in
		// order: send(2) runs in cbA, after send(1).
		offset := 0
		send := func(i int, cb func(err error)) {
			size := sizes[i]
			if err := conn.Write(sent[offset:offset+size], cb); err != nil {
				failErr(t, loop, err)
				return
			}
			offset += size
		}
		cbC := func(err error) {
			if err != nil {
				failErr(t, loop, err)
				return
			}
			order = append(order, "C")
			if err := conn.Close(); err != nil {
				failErr(t, loop, err)
			}
		}
		cbB := func(err error) {
			if err != nil {
				failErr(t, loop, err)
				return
			}
			order = append(order, "B")
		}
		cbA := func(err error) {
			if err != nil {
				failErr(t, loop, err)
				return
			}
			order = append(order, "A")
			watching = conn.writeWatching
			send(2, cbC)
		}
		send(0, cbA)
		send(1, cbB)
	}
	loop, client := listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	received, err := io.ReadAll(client)
	if err != nil {
		t.Errorf("client read: %v", err)
	}
	if !watching {
		t.Errorf("conn wasn't watching Writable in cbA")
	}
	if !bytes.Equal(sent, received) {
		i := 0
		for i < min(len(sent), len(received)) && sent[i] == received[i] {
			i++
		}
		t.Errorf("client got %d bytes, want %d; first difference at byte %d", len(received), len(sent), i)
	}
	want := []string{"A", "B", "C"}
	if !slices.Equal(order, want) {
		t.Errorf("order = %v, want %v", order, want)
	}
}

// Write copies data, so the caller can reuse the buffer once Write returns.
// The test writes a buffer that stays pending, overwrites the buffer after
// Write returns, and the client still gets the original bytes.
func TestConnWriteCopiesData(t *testing.T) {
	var loop *eventloop.Loop
	var sent []byte
	var watching bool
	onConn := func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 100); err != nil {
			fail(t, loop, "setsockopt(SO_SNDBUF) = %v", err)
			return
		}
		cb := func(err error) {
			if err != nil {
				failErr(t, loop, err)
			}
			// Close even after an error, so the client's read ends.
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		}
		buf := make([]byte, 1000)
		for i := range buf {
			buf[i] = byte(i % 251)
		}
		sent = bytes.Clone(buf)
		if err := conn.Write(buf, cb); err != nil {
			failErr(t, loop, err)
			return
		}
		watching = conn.writeWatching
		for i := range buf {
			buf[i] = 'x'
		}
	}
	loop, client := listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	received, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	if !watching {
		t.Error("all writes finished at once; want some to wait for Writable")
	}
	if !bytes.Equal(received, sent) {
		i := 0
		for i < min(len(sent), len(received)) && sent[i] == received[i] {
			i++
		}
		t.Errorf("client got %d bytes, want %d; first difference at byte %d", len(received), len(sent), i)
	}
}

// Queue several writes that stay pending (SO_SNDBUF is shrunk), then Close.
// Each cb runs once with ErrCanceled, after Close returns.
func TestConnCloseCancelsPendingWrites(t *testing.T) {
	// Exported fields, so %v prints the error text, not a pointer.
	type result struct {
		Err        error
		AfterClose bool
	}
	var loop *eventloop.Loop
	var results []result
	n := 10
	onConn := func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 100); err != nil {
			fail(t, loop, "setsockopt(SO_SNDBUF) = %v", err)
			return
		}
		closed := false
		cb := func(err error) {
			results = append(results, result{err, closed})
		}
		buf := make([]byte, 1000)
		for i := range buf {
			buf[i] = byte(i % 251)
		}
		for range n {
			if err := conn.Write(buf, cb); err != nil {
				failErr(t, loop, err)
				return
			}
		}
		if len(conn.writeRequests) != n {
			fail(t, loop, "len(conn.writeRequests) = %d, want %d", len(conn.writeRequests), n)
			return
		}
		if err := conn.Close(); err != nil {
			failErr(t, loop, err)
			return
		}
		closed = true
	}
	loop, _ = listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	want := make([]result, n)
	for i := range want {
		want[i] = result{ErrCanceled, true}
	}
	if !slices.Equal(results, want) {
		t.Errorf("cb results = %v, want %v", results, want)
	}
}

// A write error fails every pending write with that error, and the conn stays
// open: closing it is up to the owner. The client closes with SO_LINGER 0,
// which sends a RST, so the server's next write fails. A Write made after the
// error fails with the same error.
func TestConnWriteResetFailsPendingWrites(t *testing.T) {
	// Exported fields, so %v prints the error text, not a pointer.
	type result struct {
		Err        error
		ConnClosed bool
	}
	var loop *eventloop.Loop
	var client net.Conn
	var results []result // the pending writes
	var later []result   // the Write made after the error
	n := 10
	onConn := func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 100); err != nil {
			fail(t, loop, "setsockopt(SO_SNDBUF) = %v", err)
			return
		}
		buf := make([]byte, 1000)
		for i := range buf {
			buf[i] = byte(i % 251)
		}
		laterCB := func(err error) {
			later = append(later, result{err, conn.fd == -1})
			if err := conn.Close(); err != nil {
				failErr(t, loop, err)
			}
		}
		cb := func(err error) {
			results = append(results, result{err, conn.fd == -1})
			if len(results) > 1 {
				return
			}
			// The first failure: writeErr is set and the queue is empty, so
			// this Write takes the sticky-error path. Its cb is queued after
			// the other pending cbs, so it runs last and closes the conn.
			if err := conn.Write(buf, laterCB); err != nil {
				failErr(t, loop, err)
			}
		}
		for range n {
			if err := conn.Write(buf, cb); err != nil {
				failErr(t, loop, err)
				return
			}
		}
		if len(conn.writeRequests) != n {
			fail(t, loop, "len(conn.writeRequests) = %d, want %d", len(conn.writeRequests), n)
			return
		}
		if err := client.(*net.TCPConn).SetLinger(0); err != nil {
			fail(t, loop, "client SetLinger(0) = %v", err)
			return
		}
		if err := client.Close(); err != nil {
			fail(t, loop, "client Close = %v", err)
			return
		}
	}
	loop, client = listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if len(results) != n {
		t.Fatalf("%d pending cbs ran, want %d: %v", len(results), n, results)
	}
	// macOS reports EPIPE for the first write after a RST. Linux may report
	// ECONNRESET instead.
	for i, r := range results {
		if !errors.Is(r.Err, unix.EPIPE) && !errors.Is(r.Err, unix.ECONNRESET) || r.ConnClosed {
			t.Errorf("results[%d] = %v, want EPIPE or ECONNRESET with the conn open", i, r)
		}
		if r.Err != results[0].Err {
			t.Errorf("results[%d].Err = %v, want the same error value as results[0]", i, r.Err)
		}
	}
	// Compare error values, not text: a write that is retried fails with a new
	// error that prints the same.
	switch {
	case len(later) != 1:
		t.Errorf("later Write: cb ran %d times, want 1", len(later))
	case later[0].Err != results[0].Err:
		t.Errorf("later Write: cb got a new error %v, want the pending writes' error value", later[0].Err)
	case later[0].ConnClosed:
		t.Error("later Write: conn closed in cb, want open")
	}
}

// Once the queue is drained, the Writable subscription is gone, so it no
// longer keeps Run running. The write needs Writable events, and the conn
// stays open until Run returns, so Run must return on its own.
func TestConnWriteUnsubscribesWhenDrained(t *testing.T) {
	var loop *eventloop.Loop
	var serverConn *Conn
	var sent []byte
	var watching bool
	var cbRuns int
	var cbErr error
	onConn := func(conn *Conn) {
		serverConn = conn
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 100); err != nil {
			fail(t, loop, "setsockopt(SO_SNDBUF) = %v", err)
			return
		}
		sent = make([]byte, 1000)
		for i := range sent {
			sent[i] = byte(i % 251)
		}
		cb := func(err error) {
			cbRuns++
			cbErr = err
		}
		if err := conn.Write(sent, cb); err != nil {
			failErr(t, loop, err)
			return
		}
		watching = conn.writeWatching
	}
	loop, client := listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if serverConn == nil {
		t.Fatal("serverConn is nil")
	}
	if !watching {
		t.Error("all writes finished at once; want some to wait for Writable")
	}
	if serverConn.writeWatching {
		t.Error("serverConn.writeWatching = true, want false")
	}
	if err := serverConn.Close(); err != nil {
		t.Errorf("serverConn.Close = %v, want nil", err)
	}
	if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	received, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	if !bytes.Equal(sent, received) {
		i := 0
		for i < len(received) && i < len(sent) && received[i] == sent[i] {
			i++
		}
		t.Errorf("read %d bytes, sent %d; first difference at byte %d", len(received), len(sent), i)
	}
	if cbRuns != 1 {
		t.Errorf("cbRuns = %d, want 1", cbRuns)
	}
	if cbErr != nil {
		t.Errorf("cbErr = %v, want nil", cbErr)
	}
}

// Write(data, nil) panics with panicNilWriteCallback, even on a closed conn:
// a nil cb is a programmer error, checked before the conn's state. The panic
// is recovered inside onConn, so it never unwinds through the loop.
func TestConnWritePanicsWithNilCallback(t *testing.T) {
	tests := []struct {
		name       string
		closeFirst bool
	}{
		{"open", false},
		{"closed", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var loop *eventloop.Loop
			var r any
			onConn := func(conn *Conn) {
				t.Cleanup(func() {
					if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
						t.Error(err)
					}
				})
				if tt.closeFirst {
					if err := conn.Close(); err != nil {
						failErr(t, loop, err)
						return
					}
				}
				fn := func() {
					if err := conn.Write([]byte{0}, nil); err != nil {
						fail(t, loop, "conn.Write(data, nil) = %v, want panic", err)
					}
				}
				r = testutil.RecoverPanic(fn)
			}
			loop, _ = listenAndDial(t, "127.0.0.1:0", onConn)
			if err := runWithTimeout(t, loop); err != nil {
				t.Fatal(err)
			}
			if r != panicNilWriteCallback {
				t.Errorf("conn.Write(data, nil) panicked with %v, want %v", r, panicNilWriteCallback)
			}
		})
	}
}

// CloseWrite with nothing pending: the client reads EOF, and cb runs once with
// nil, after CloseWrite returns.
func TestConnCloseWriteSendsEOF(t *testing.T) {
	var loop *eventloop.Loop
	var client net.Conn
	var closeWriteErr error
	var cbRuns int
	onConn := func(conn *Conn) {
		// Close only after the client has read, so its EOF can only come from
		// CloseWrite, not from Close.
		t.Cleanup(func() {
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		})
		returned := false
		cb := func(err error) {
			cbRuns++
			if !returned {
				fail(t, loop, "CloseWrite callback ran before CloseWrite returned")
				return
			}
			closeWriteErr = err
		}
		if err := conn.CloseWrite(cb); err != nil {
			failErr(t, loop, err)
			return
		}
		returned = true
	}
	loop, client = listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 100)
	if n, err := client.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Errorf("client.Read = %d, %v, want 0, io.EOF", n, err)
	}
	if cbRuns != 1 {
		t.Errorf("CloseWrite callback runs = %d, want 1", cbRuns)
	}
	if closeWriteErr != nil {
		t.Errorf("CloseWrite callback error = %v, want nil", closeWriteErr)
	}
}

// Write more than a shrunk send buffer holds, so writes are pending, then call
// CloseWrite. The client reads all the data, in order, then EOF. The write
// callback runs before the CloseWrite callback, and both get nil.
//
// The client reads only after the loop stops, so sent must fit in its receive
// buffer, or the queue never drains and the loop times out.
func TestConnCloseWriteSendsPendingWritesBeforeEOF(t *testing.T) {
	var loop *eventloop.Loop
	sent := make([]byte, 1000)
	var watching bool
	var events []string
	for i := range sent {
		sent[i] = byte(i % 251)
	}
	onConn := func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		})
		if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 100); err != nil {
			fail(t, loop, "setsockopt(SO_SNDBUF) = %v", err)
			return
		}
		writeCb := func(err error) {
			events = append(events, "write cb")
			if err != nil {
				fail(t, loop, "Write callback error = %v, want nil", err)
			}
		}
		if err := conn.Write(sent, writeCb); err != nil {
			failErr(t, loop, err)
			return
		}
		watching = conn.writeWatching
		closeWriteCb := func(err error) {
			events = append(events, "close write cb")
			if err != nil {
				fail(t, loop, "CloseWrite callback error = %v, want nil", err)
			}
		}
		if err := conn.CloseWrite(closeWriteCb); err != nil {
			failErr(t, loop, err)
			return
		}
	}
	loop, client := listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if !watching {
		t.Error("all writes finished at once; want some to wait for Writable")
	}
	want := []string{"write cb", "close write cb"}
	if !slices.Equal(events, want) {
		t.Errorf("events = %q, want %q", events, want)
	}
	if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	received, err := io.ReadAll(client)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(received, sent) {
		i := 0
		for i < min(len(sent), len(received)) && sent[i] == received[i] {
			i++
		}
		t.Fatalf("read %d bytes, sent %d; first difference at byte %d", len(received), len(sent), i)
	}
}

// After CloseWrite, the conn still reads what the client sends, then io.EOF.
// The client sends only after the CloseWrite callback ran, so the data arrives
// after the server's FIN: a real half-close.
func TestConnReadAfterCloseWrite(t *testing.T) {
	var loop *eventloop.Loop
	sent := make([]byte, 1000)
	for i := range sent {
		sent[i] = byte(i % 251)
	}
	var received []byte
	gotEOF := false
	closed := make(chan struct{})
	onConn := func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		})
		closeWriteCb := func(err error) {
			close(closed)
			if err != nil {
				fail(t, loop, "CloseWrite callback error = %v, want nil", err)
				return
			}
			cb := func(data []byte, err error) {
				if gotEOF {
					fail(t, loop, "Read callback ran after io.EOF with %d bytes, %v", len(data), err)
					return
				}
				if errors.Is(err, io.EOF) {
					gotEOF = true
					return
				}
				if err != nil {
					fail(t, loop, "Read callback error = %v, want nil", err)
					return
				}
				received = append(received, data...)
			}
			if err := conn.StartReading(cb); err != nil {
				failErr(t, loop, err)
				return
			}
		}
		if err := conn.CloseWrite(closeWriteCb); err != nil {
			failErr(t, loop, err)
		}
	}
	loop, client := listenAndDial(t, "127.0.0.1:0", onConn)
	var wg sync.WaitGroup
	wg.Go(func() {
		select {
		case <-closed:
		case <-time.After(time.Second):
			t.Error("client goroutine timed out waiting for CloseWrite")
			return
		}
		if _, err := client.Write(sent); err != nil {
			t.Error(err)
			return
		}
		if err := client.(*net.TCPConn).CloseWrite(); err != nil {
			t.Error(err)
			return
		}
	})
	defer wg.Wait()
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if !gotEOF {
		t.Error("server did not see EOF")
	}
	if !bytes.Equal(received, sent) {
		i := 0
		for i < min(len(sent), len(received)) && sent[i] == received[i] {
			i++
		}
		t.Fatalf("read %d bytes, sent %d; first difference at byte %d", len(received), len(sent), i)
	}
}

// checkWriteClosed checks that Write and CloseWrite return ErrWriteClosed and
// never run their callbacks.
func checkWriteClosed(t *testing.T, loop *eventloop.Loop, conn *Conn) {
	t.Helper()
	writeCb := func(error) {
		fail(t, loop, "Write callback ran after CloseWrite")
	}
	if err := conn.Write([]byte{0}, writeCb); !errors.Is(err, ErrWriteClosed) {
		fail(t, loop, "conn.Write() = %v, want ErrWriteClosed", err)
	}
	closeWriteCb := func(error) {
		fail(t, loop, "second CloseWrite callback ran")
	}
	if err := conn.CloseWrite(closeWriteCb); !errors.Is(err, ErrWriteClosed) {
		fail(t, loop, "second conn.CloseWrite() = %v, want ErrWriteClosed", err)
	}
}

// After CloseWrite, Write and a second CloseWrite return ErrWriteClosed and
// never run their callbacks. Cases: while writes are pending, and after the
// CloseWrite callback ran. The client reads only the data written before.
func TestConnWriteAfterCloseWriteReturnsErrWriteClosed(t *testing.T) {
	tests := []struct {
		name string
		// setup reaches the state under test and returns the data the client
		// should read.
		setup func(*testing.T, *eventloop.Loop, *Conn) []byte
	}{
		{
			name: "while writes are pending",
			setup: func(t *testing.T, loop *eventloop.Loop, conn *Conn) []byte {
				sent := make([]byte, 1000)
				for i := range sent {
					sent[i] = byte(i % 251)
				}
				if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 100); err != nil {
					fail(t, loop, "setsockopt(SO_SNDBUF) = %v", err)
					return sent
				}
				writeCb := func(err error) {
					if err != nil {
						fail(t, loop, "Write callback error = %v, want nil", err)
					}
				}
				if err := conn.Write(sent, writeCb); err != nil {
					failErr(t, loop, err)
					return sent
				}
				if !conn.writeWatching {
					fail(t, loop, "all writes finished at once; want some to wait for Writable")
					return sent
				}
				closeWriteCb := func(err error) {
					if err != nil {
						fail(t, loop, "CloseWrite callback error = %v, want nil", err)
					}
				}
				if err := conn.CloseWrite(closeWriteCb); err != nil {
					failErr(t, loop, err)
					return sent
				}
				checkWriteClosed(t, loop, conn)
				return sent
			},
		},
		{
			name: "after CloseWrite finished",
			setup: func(t *testing.T, loop *eventloop.Loop, conn *Conn) []byte {
				cb := func(err error) {
					if err != nil {
						failErr(t, loop, err)
						return
					}
					checkWriteClosed(t, loop, conn)
				}
				if err := conn.CloseWrite(cb); err != nil {
					failErr(t, loop, err)
				}
				return nil
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var loop *eventloop.Loop
			var sent []byte
			onConn := func(conn *Conn) {
				t.Cleanup(func() {
					if err := conn.Close(); err != nil {
						t.Error(err)
					}
				})
				sent = tt.setup(t, loop, conn)
			}
			loop, client := listenAndDial(t, "127.0.0.1:0", onConn)
			if err := runWithTimeout(t, loop); err != nil {
				t.Fatal(err)
			}
			if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			received, err := io.ReadAll(client)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(received, sent) {
				i := 0
				for i < min(len(sent), len(received)) && sent[i] == received[i] {
					i++
				}
				t.Fatalf("read %d bytes, sent %d; first difference at byte %d", len(received), len(sent), i)
			}
		})
	}
}

// Close while a CloseWrite waits for pending writes: the write callback, then
// the CloseWrite callback, get ErrCanceled, once each.
func TestConnCloseCancelsPendingCloseWrite(t *testing.T) {
	var loop *eventloop.Loop
	var events []string
	onConn := func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 100); err != nil {
			fail(t, loop, "setsockopt(SO_SNDBUF) = %v", err)
			return
		}
		writeCb := func(err error) {
			events = append(events, "write cb")
			if !errors.Is(err, ErrCanceled) {
				fail(t, loop, "Write callback error = %v, want ErrCanceled", err)
			}
		}
		buf := make([]byte, 1000)
		if err := conn.Write(buf, writeCb); err != nil {
			failErr(t, loop, err)
			return
		}
		if !conn.writeWatching {
			fail(t, loop, "all writes finished at once; want some to wait for Writable")
			return
		}
		closeWriteCb := func(err error) {
			events = append(events, "close write cb")
			if !errors.Is(err, ErrCanceled) {
				fail(t, loop, "CloseWrite callback error = %v, want ErrCanceled", err)
			}
		}
		if err := conn.CloseWrite(closeWriteCb); err != nil {
			failErr(t, loop, err)
			return
		}
		if err := conn.Close(); err != nil {
			failErr(t, loop, err)
			return
		}
		events = append(events, "close")
	}
	loop, _ = listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	want := []string{"close", "write cb", "close write cb"}
	if !slices.Equal(events, want) {
		t.Errorf("got events = %q, want %q", events, want)
	}
}

// The client resets while a CloseWrite waits for pending writes: the CloseWrite
// callback gets the same error as the write callback.
func TestConnResetFailsPendingCloseWrite(t *testing.T) {
	var loop *eventloop.Loop
	var client net.Conn
	var writeCbErr error
	var closeWriteCbErr error
	onConn := func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 100); err != nil {
			fail(t, loop, "setsockopt(SO_SNDBUF) = %v", err)
			return
		}
		buf := make([]byte, 1000)
		if err := conn.Write(buf, func(err error) { writeCbErr = err }); err != nil {
			failErr(t, loop, err)
			return
		}
		if !conn.writeWatching {
			fail(t, loop, "all writes finished at once; want some to wait for Writable")
			return
		}
		if err := conn.CloseWrite(func(err error) { closeWriteCbErr = err }); err != nil {
			failErr(t, loop, err)
			return
		}
		if err := client.(*net.TCPConn).SetLinger(0); err != nil {
			failErr(t, loop, err)
			return
		}
		if err := client.Close(); err != nil {
			failErr(t, loop, err)
			return
		}
	}
	loop, client = listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(writeCbErr, unix.EPIPE) && !errors.Is(writeCbErr, unix.ECONNRESET) {
		t.Fatalf("write callback err = %v, want EPIPE or ECONNRESET", writeCbErr)
	}
	if writeCbErr != closeWriteCbErr {
		t.Errorf("CloseWrite callback err = %v, want the write error %v", closeWriteCbErr, writeCbErr)
	}
}

// A write fails before CloseWrite is called: CloseWrite returns nil and its
// callback gets the write error. After that, Write returns ErrWriteClosed.
func TestConnCloseWriteAfterWriteErrorReportsIt(t *testing.T) {
	var loop *eventloop.Loop
	var client net.Conn
	writeCbRuns := 0
	closeWriteCbRuns := 0
	onConn := func(conn *Conn) {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 100); err != nil {
			fail(t, loop, "setsockopt(SO_SNDBUF) = %v", err)
			return
		}
		if err := client.(*net.TCPConn).SetLinger(0); err != nil {
			failErr(t, loop, err)
			return
		}
		if err := client.Close(); err != nil {
			failErr(t, loop, err)
			return
		}
		writeCb := func(writeErr error) {
			writeCbRuns++
			if !errors.Is(writeErr, unix.EPIPE) && !errors.Is(writeErr, unix.ECONNRESET) {
				fail(t, loop, "write callback err = %v, want EPIPE or ECONNRESET", writeErr)
				return
			}
			closeWriteCb := func(closeWriteErr error) {
				closeWriteCbRuns++
				if closeWriteErr != writeErr {
					fail(t, loop, "CloseWrite callback err = %v, want %v", closeWriteErr, writeErr)
					return
				}
				if err := conn.Write([]byte{0}, func(error) {}); !errors.Is(err, ErrWriteClosed) {
					fail(t, loop, "Write after CloseWrite returns %v, want ErrWriteClosed", err)
					return
				}
			}
			if err := conn.CloseWrite(closeWriteCb); err != nil {
				failErr(t, loop, err)
				return
			}
		}
		buf := make([]byte, 1000)
		if err := conn.Write(buf, writeCb); err != nil {
			failErr(t, loop, err)
			return
		}
	}
	loop, client = listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if writeCbRuns != 1 {
		t.Errorf("write callback ran %d times, want 1", writeCbRuns)
	}
	if closeWriteCbRuns != 1 {
		t.Errorf("CloseWrite callback ran %d times, want 1", closeWriteCbRuns)
	}
}

// Closing a conn after its loop is closed must not panic with a CloseWrite
// pending. The CloseWrite callback never runs.
func TestConnCloseAfterLoopCloseDropsPendingCloseWrite(t *testing.T) {
	var loop *eventloop.Loop
	var serverConn *Conn
	closeWriteCbRuns := 0
	onConn := func(conn *Conn) {
		serverConn = conn
		t.Cleanup(func() {
			if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
				t.Error(err)
			}
		})
		if err := unix.SetsockoptInt(conn.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 100); err != nil {
			fail(t, loop, "setsockopt(SO_SNDBUF) = %v", err)
			return
		}
		buf := make([]byte, 1000)
		if err := conn.Write(buf, func(error) {}); err != nil {
			failErr(t, loop, err)
			return
		}
		if !conn.writeWatching {
			fail(t, loop, "all writes finished at once; want some to wait for Writable")
			return
		}
		closeWriteCb := func(error) { closeWriteCbRuns++ }
		if err := conn.CloseWrite(closeWriteCb); err != nil {
			failErr(t, loop, err)
			return
		}
		loop.Stop()
	}
	loop, _ = listenAndDial(t, "127.0.0.1:0", onConn)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if serverConn == nil {
		t.Fatal("onConn was not called")
	}
	if serverConn.writeState != writeClosing {
		t.Fatalf("serverConn.writeState = %v, want writeClosing", serverConn.writeState)
	}
	if err := loop.Close(); err != nil {
		t.Fatal(err)
	}
	fn := func() {
		if err := serverConn.Close(); err != nil {
			t.Error(err)
		}
	}
	if r := testutil.RecoverPanic(fn); r != nil {
		t.Errorf("serverConn.Close panicked = %v, want no panic", r)
	}
	if closeWriteCbRuns != 0 {
		t.Errorf("CloseWrite callback ran %d times, want 0", closeWriteCbRuns)
	}
}

// CloseWrite(nil) panics with panicNilCloseWriteCallback, on an open and on a
// closed conn.
func TestConnCloseWritePanicsWithNilCallback(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*testing.T, *eventloop.Loop, *Conn)
	}{
		{
			name:  "open",
			setup: func(*testing.T, *eventloop.Loop, *Conn) {},
		},
		{
			name: "closed",
			setup: func(t *testing.T, loop *eventloop.Loop, conn *Conn) {
				if err := conn.Close(); err != nil {
					failErr(t, loop, err)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var loop *eventloop.Loop
			var r any
			onConn := func(conn *Conn) {
				t.Cleanup(func() {
					if err := conn.Close(); err != nil && !errors.Is(err, ErrClosed) {
						t.Error(err)
					}
				})
				tt.setup(t, loop, conn)
				fn := func() {
					if err := conn.CloseWrite(nil); err != nil {
						fail(t, loop, "conn.CloseWrite(nil) = %v, want panic", err)
					}
				}
				r = testutil.RecoverPanic(fn)
			}
			loop, _ = listenAndDial(t, "127.0.0.1:0", onConn)
			if err := runWithTimeout(t, loop); err != nil {
				t.Fatal(err)
			}
			if r != panicNilCloseWriteCallback {
				t.Errorf("conn.CloseWrite(nil) panicked with %v, want %q", r, panicNilCloseWriteCallback)
			}
		})
	}
}
