package tcp

import "testing"

func TestConnAddrsMatchClient(t *testing.T) {
	// Accept one connection. conn.RemoteAddr() must equal the client's
	// LocalAddr(), and conn.LocalAddr() must equal the client's RemoteAddr().
	// The client gives net.Addr; netip.ParseAddrPort(addr.String()) converts it.
	t.Skip("TODO")
}

func TestAcceptedConnIsNonBlockingAndCloseOnExec(t *testing.T) {
	// In onConn, check conn.fd directly (this is an internal test):
	//   unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0) has unix.O_NONBLOCK set
	//   unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0) has unix.FD_CLOEXEC set
	t.Skip("TODO")
}

func TestConnCloseTwiceReturnsErrClosed(t *testing.T) {
	// The second conn.Close returns an error with errors.Is(err, ErrClosed).
	t.Skip("TODO")
}

func TestConnCloseIsSeenByClient(t *testing.T) {
	// Close the conn in onConn. The client's Read must return io.EOF: the
	// server's close sends a FIN. (Set a read deadline on the client so a bug
	// fails the test instead of hanging it.)
	t.Skip("TODO")
}
