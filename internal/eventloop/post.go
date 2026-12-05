package eventloop

import (
	"errors"
	"fmt"
	"sync/atomic"
)

// ErrAlreadyDone is wrapped by the error Pending.Done returns when Done was
// already called.
var ErrAlreadyDone = errors.New("pending already done")

const panicNilCallback = "eventloop: nil callback"

// pending is the state shared by all copies of a Pending.
type pending struct {
	released atomic.Bool // set by the first Done; later calls fail
	l        *Loop
}

// Pending keeps a Loop alive while work that will report back to it is still
// running, for example on another goroutine. Only Hold creates a valid
// Pending; the zero value must not be used. Copies of a Pending refer to the
// same hold.
type Pending struct {
	p *pending
}

// Done posts cb to the Loop and releases the hold once cb has run. Done may be
// called from any goroutine. Once a call has succeeded, later calls return an
// error wrapping ErrAlreadyDone and do not post cb.
//
// If Done returns any other error, cb was not posted and the hold is still
// held, so Done can be called again. If the Loop is closed, the error wraps
// ErrClosed, and calling Done again fails the same way.
//
// Calls to Done on copies of the same Pending must not overlap: while one call
// is posting cb, another gets ErrAlreadyDone, even if the first call then
// fails and the hold is not released.
func (p Pending) Done(cb Callback) error {
	if p.p == nil {
		panic("eventloop: Done on zero Pending")
	}
	if cb == nil {
		panic(panicNilCallback)
	}
	if !p.p.released.CompareAndSwap(false, true) {
		return fmt.Errorf("eventloop pending done: %w", ErrAlreadyDone)
	}
	wrapper := func() {
		p.p.l.holds--
		cb()
	}
	if err := p.p.l.Post(wrapper); err != nil {
		p.p.released.Store(false)
		// Not wrapped: Post's error already says what failed.
		return err
	}

	return nil
}

// Hold returns a Pending that keeps the Loop alive until the callback passed to
// its Done has run, so Run does not return while other goroutines are still
// working on something they will report back. Like AddTimeout, Hold must be
// called on the goroutine that owns the Loop: before Run, or from a Callback.
// Hold panics if the Loop is closed.
func (l *Loop) Hold() Pending {
	if l.isClosed() {
		panic(panicLoopClosed)
	}
	l.holds++
	return Pending{
		&pending{
			l: l,
		},
	}
}

// Post queues cb to run on the goroutine running Run, and wakes Run if it is
// blocked waiting. Post may be called from any goroutine, including from a
// Callback; a callback posted while callbacks are running runs in the next
// iteration. Post returns ErrClosed if the Loop is closed. Code that already
// runs on the loop's goroutine can use Queue instead, which cannot fail.
//
// A queued callback keeps the Loop alive, but nothing keeps it alive while
// another goroutine is still working on something it will Post later: Run may
// return first. To prevent that, take a Pending with Hold before starting the
// work, and report the result with Pending.Done.
//
// The queue has no size limit: if other goroutines post faster than the loop
// runs callbacks, memory grows without bound. Post never blocks to apply
// backpressure, the same as Node's setImmediate.
func (l *Loop) Post(cb Callback) error {
	if cb == nil {
		panic(panicNilCallback)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if len(l.tasks) == 0 {
		if err := l.poller.wake(); err != nil {
			return fmt.Errorf("eventloop post: %w", err)
		}
	}
	l.tasks = append(l.tasks, cb)
	return nil
}

// runTasks runs the callbacks queued by Post and Queue so far, in the order
// they were added. It swaps the queue out under the lock and runs the
// callbacks without it, so a callback can call Post or Queue without
// deadlocking; callbacks added meanwhile wait for the next call.
func (l *Loop) runTasks() {
	l.mu.Lock()
	l.tasks, l.taskBatch = l.taskBatch, l.tasks
	l.tasks = l.tasks[:0]
	defer func() { clear(l.taskBatch) }()
	l.mu.Unlock()
	for _, task := range l.taskBatch {
		task()
	}
}
