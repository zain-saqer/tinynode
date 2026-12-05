package eventloop

import (
	"container/heap"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrClosed is returned when a Loop is used after Close.
var ErrClosed = errors.New("loop is closed")

// ErrRunning is returned by Close when Run is running.
var ErrRunning = errors.New("loop is running")

const panicLoopClosed = "eventloop: loop is closed"
const panicLoopRunning = "eventloop: loop is running"

// Interest is the kind of readiness to watch a file descriptor for.
type Interest int

const (
	// Readable means the fd has data to read, or the peer closed its side
	// (a read then returns 0 bytes).
	Readable Interest = iota
	// Writable means the fd has room in its send buffer for a write.
	Writable
)

// valid reports whether i is one of the defined interests.
func (i Interest) valid() bool {
	return i == Readable || i == Writable
}

// String returns the name of the interest, or Interest(n) for an unknown
// value.
func (i Interest) String() string {
	switch i {
	case Readable:
		return "Readable"
	case Writable:
		return "Writable"
	default:
		return fmt.Sprintf("Interest(%d)", int(i))
	}
}

// Callback is a function that the Loop runs on the goroutine running Run.
// AddTimeout and AddInterval run one when a timer is due; Subscribe runs one
// when a file descriptor is ready; Post, Queue and Pending.Done queue one to
// run after the fd events of the current or next iteration.
//
// A Callback has no way to report an error to the Loop. The code that owns the
// resource handles its errors itself, for example by passing them to an error
// callback of its own, the way libuv passes a status to its callbacks and Node
// emits an 'error' event.
//
// If a Callback panics, the panic propagates out of Run. The Loop is then left
// in an inconsistent state (callbacks may be lost and Pendings never
// released), so it must not be used again, even if the panic is recovered.
type Callback func()

// watcher holds the callbacks subscribed for one file descriptor. A nil field
// means that interest is not subscribed. The Loop deletes a watcher once both
// fields are nil.
type watcher struct {
	readable Callback
	writable Callback
}

// slot returns a pointer to the field that holds the callback for interest, so
// callers can read and set it in one place. It panics on an unknown interest;
// callers check interest.valid first.
func (w *watcher) slot(interest Interest) *Callback {
	switch interest {
	case Readable:
		return &w.readable
	case Writable:
		return &w.writable
	default:
		panic(fmt.Sprintf("eventloop: watcher.slot: unknown interest %v", interest))
	}
}

// Loop represents an event loop. A Loop is not safe for concurrent use, except
// for Post and Pending.Done, which may be called from any goroutine. Queue is
// the variant of Post for the goroutine that owns the Loop.
type Loop struct {
	// These fields are only used on the goroutine running Run.
	timers      timerHeap
	now         func() time.Duration
	nextTimerID int64
	nextSeq     int64
	timerBatch  []*timer   // the batch runDueTimers is running
	taskBatch   []Callback // the batch runTasks is running; swapped with tasks each call
	poller      poller
	holds       int  // number of Pendings whose Done callback has not run yet
	running     bool // set while Run is running; guards against re-entry and Close from a Callback
	watchers    map[int]*watcher
	stop        bool // set by Stop; Run polls without blocking, returns after the iteration, and clears it

	// mu guards tasks and closed, which Post reads and writes from other
	// goroutines, so every access needs it, including Queue's on the loop's
	// goroutine. Holding mu in both Post and Close also keeps poller.wake
	// from running during or after poller.close.
	mu     sync.Mutex
	tasks  []Callback // callbacks added by Post or Queue since the last runTasks
	closed bool
}

// Now returns the loop's current time from a monotonic clock.
func (l *Loop) Now() time.Duration {
	return l.now()
}

// New creates a new event loop.
func New() (*Loop, error) {
	p, err := newPoller()
	if err != nil {
		return nil, fmt.Errorf("eventloop new: %w", err)
	}
	loop := &Loop{
		now:      sinceStart,
		poller:   p,
		watchers: make(map[int]*watcher),
	}
	heap.Init(&loop.timers)
	return loop, nil
}

// Stop makes Run return nil at the end of the current iteration, like libuv's
// uv_stop. Run does not block to wait for events after Stop: if Stop is called
// from a timer callback, Run still polls for fd events once without blocking
// and runs their callbacks and the queued callbacks, then returns. Timers,
// queued callbacks, Pendings and subscriptions that are left are kept, so a
// later Run carries on where this one stopped.
//
// Each Stop ends one Run, as with uv_stop: if Stop is called while Run is not
// running, the next Run returns right away.
//
// Stop must be called on the goroutine that owns the Loop: before Run or from
// a Callback. To stop the Loop from another goroutine, Post a callback that
// calls Stop.
func (l *Loop) Stop() {
	l.stop = true
}

// isAlive reports whether the loop still has work: a pending timer, a
// callback queued by Post or Queue, a Pending whose Done callback has not run yet, or an fd
// subscription.
func (l *Loop) isAlive() bool {
	return l.aliveWith(l.hasTasks())
}

// aliveWith is isAlive for a caller that already read hasTasks, so it does not
// take mu again.
func (l *Loop) aliveWith(hasTasks bool) bool {
	return len(l.timers) > 0 || hasTasks || l.holds > 0 || len(l.watchers) > 0
}

// hasTasks reports whether callbacks queued by Post or Queue are waiting to
// run.
func (l *Loop) hasTasks() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.tasks) > 0
}

// Close releases the loop's resources. Callbacks queued by Post or Queue that
// have not run yet, timers that have not fired and subscriptions are dropped.
// The subscribed file descriptors are not closed, because the caller owns them.
// After Close, Run, Post and Pending.Done return ErrClosed, AddTimeout,
// AddInterval, Hold and Queue panic, CancelTimer does nothing, and Unsubscribe
// returns nil. If Run is running (for example, Close is called from a
// Callback), Close returns ErrRunning and does nothing, like libuv's
// uv_loop_close returning UV_EBUSY. Calling Close more than once returns nil.
func (l *Loop) Close() error {
	if l.running {
		return fmt.Errorf("eventloop close: %w", ErrRunning)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	l.tasks = nil
	for _, tmr := range l.timers {
		tmr.index = -1
		tmr.canceled = true
	}
	l.timers = nil
	l.watchers = nil
	if err := l.poller.close(); err != nil {
		return fmt.Errorf("eventloop close: %w", err)
	}
	return nil
}

// IsClosed reports whether the loop has been closed. The result is reliable
// only on the goroutine that owns the Loop. On other goroutines it may be out
// of date by the time it is used; check Post's error instead.
func (l *Loop) IsClosed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closed
}

// Subscribe arranges for cb to run on the loop's goroutine each time fd is
// ready for interest. Call it before Run or from a Callback. Subscribing the
// same fd and interest again replaces the callback.
//
// A subscription keeps Run running until it is removed with Unsubscribe.
//
// Subscriptions are level-triggered: cb runs again on every iteration for as
// long as fd stays ready. Unsubscribe Writable when there is nothing left to
// write, or the loop spins. Readiness is only a hint: a read or write in cb
// can still fail with EAGAIN.
//
// cb cannot return an error, so it must handle every I/O error itself:
// expected ones, such as ECONNRESET, EPIPE and EAGAIN, and unexpected ones,
// which it should report to its owner and usually follow by unsubscribing fd,
// or a level-triggered fd that stays ready makes the loop spin.
//
// If Subscribe returns an error, for example EBADF because fd is not open,
// nothing is subscribed. Subscribe panics if the loop is closed.
func (l *Loop) Subscribe(fd int, interest Interest, cb Callback) error {
	if !interest.valid() {
		panic(fmt.Sprintf("eventloop: Subscribe: unknown interest %v", interest))
	}
	if cb == nil {
		panic(panicNilCallback)
	}
	if l.IsClosed() {
		panic(panicLoopClosed)
	}
	if err := l.poller.add(fd, interest); err != nil {
		return fmt.Errorf("eventloop subscribe: %w", err)
	}
	w := l.watchers[fd]
	if w == nil {
		w = &watcher{}
		l.watchers[fd] = w
	}
	*w.slot(interest) = cb
	return nil
}

// Unsubscribe removes the subscription for fd and interest. A subscription for
// the other interest on the same fd is not affected. Call it before Run or from
// a Callback. Once no subscriptions are left, they no longer keep Run running.
//
// After Unsubscribe returns, the callback never runs again for that
// subscription.
//
// Unsubscribe fd before closing it. Closing fd drops its registration in the
// kernel but not the subscription, so the callback never runs again and the
// subscription keeps Run running forever. And once fd is closed, the kernel can
// give its number to a new file or socket, and a late Unsubscribe would remove
// that one's registration instead.
//
// Unsubscribing something that is not subscribed does nothing and returns nil,
// and so does Unsubscribe on a closed loop. If fd is already closed, the
// subscription is still removed and Unsubscribe returns nil on every platform:
// kqueue drops a closed fd's registrations itself and cannot tell it apart
// from an fd that was never registered. For any other error from the kernel,
// the subscription is still removed and the error is returned.
func (l *Loop) Unsubscribe(fd int, interest Interest) error {
	if !interest.valid() {
		panic(fmt.Sprintf("eventloop: Unsubscribe: unknown interest %v", interest))
	}
	if l.IsClosed() {
		return nil
	}
	w := l.watchers[fd]
	if w == nil {
		return nil
	}
	cb := w.slot(interest)
	if *cb == nil {
		return nil
	}
	*cb = nil
	if w.readable == nil && w.writable == nil {
		delete(l.watchers, fd)
		l.poller.invalidate(fd)
	}
	if err := l.poller.remove(fd, interest); err != nil {
		return fmt.Errorf("eventloop unsubscribe: %w", err)
	}
	return nil
}

// handleReady is called by poller.wait for each fd that is ready. It runs the
// callback subscribed for fd and interest.
//
// If nothing is subscribed, it removes the registration from the poller. That
// happens when poller.remove failed in Unsubscribe: the subscription is gone,
// but the kernel keeps reporting fd, and without the remove the loop would
// spin. libuv does the same in uv__io_poll. The error is ignored on purpose:
// it is usually ENOENT (already removed), and if the remove fails again, the
// next event retries it, which is better than failing Run over cleanup.
func (l *Loop) handleReady(fd int, interest Interest) {
	if !interest.valid() {
		return
	}
	var cb Callback
	if w := l.watchers[fd]; w != nil {
		cb = *w.slot(interest)
	}
	if cb == nil {
		// Nothing is subscribed: remove the leftover registration (see above).
		_ = l.poller.remove(fd, interest)
		return
	}
	cb()
}

// Run runs the loop until no timers, queued callbacks, Pendings or
// subscriptions are left, or until Stop is called. Each iteration runs the due
// timers, waits for fd events, a wake from Post, or the next timer, and then
// runs the callbacks queued by Post and Queue. It does not wait if callbacks
// are already queued.
//
// Run returns ErrClosed if the Loop is closed. If waiting for events fails,
// Run returns that error; timers, queued callbacks and subscriptions are kept,
// so Run can be called again to retry. Run panics if it is called while Run is
// running, for example from a Callback. If a Callback panics, the panic
// propagates out of Run and the Loop must not be used again (see Callback).
func (l *Loop) Run() error {
	if l.running {
		panic(panicLoopRunning)
	}
	if l.IsClosed() {
		return ErrClosed
	}
	l.running = true
	defer func() { l.running = false; l.stop = false }()
	for {
		if l.stop {
			return nil
		}
		now := l.now()
		l.runDueTimers(now)

		// Read the queue (tasks) once: the same answer decides both whether the loop
		// is alive and whether wait may block. A callback posted after this
		// read is not lost, because Post wakes the poller. Queue does not
		// wake it and needs not: only this goroutine calls Queue, so a
		// callback queued before this point is seen here, and one queued
		// during wait, from an fd callback, runs in runTasks below.
		hasTasks := l.hasTasks()
		if !l.aliveWith(hasTasks) {
			return nil
		}

		timeout := blockForever
		if len(l.timers) > 0 {
			timeout = max(l.timers[0].runAt-l.now(), 0)
		}
		if hasTasks || l.stop {
			timeout = 0
		}
		// Not wrapped: wait only returns poller errors, and they already
		// carry "poller wait:".
		if err := l.poller.wait(timeout, l.handleReady); err != nil {
			return err
		}

		l.runTasks()
	}
}

// Queue queues cb to run on the goroutine running Run, like Post, but it must
// be called on that goroutine: before Run or from a Callback. Run runs queued
// callbacks after the fd events of each iteration, in the order Post and Queue
// added them. A callback queued while queued callbacks are running waits for
// the next iteration, so a callback that queues itself does not starve timers
// and fd events. A queued callback keeps the Loop alive until it has run.
//
// Queue does not wake the poller, because Run checks the queue before it
// waits, so unlike Post it cannot fail. Use it to defer work from a Callback
// to later in the loop, for example to run a completion callback after the
// code that started the operation has returned, as libuv does with its
// pending queue. From other goroutines, use Post.
//
// Queue panics if cb is nil or the Loop is closed.
func (l *Loop) Queue(cb Callback) {
	if cb == nil {
		panic(panicNilCallback)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		panic(panicLoopClosed)
	}
	l.tasks = append(l.tasks, cb)
}
