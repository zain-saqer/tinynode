package eventloop

import (
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/zain-saqer/tinynode/internal/testutil"
)

// A callback queued before Run keeps the loop alive and runs, even with no
// timers, holds or subscriptions.
func TestQueueBeforeRunRunsCallback(t *testing.T) {
	loop := newTestLoop(t)
	runs := 0
	loop.Queue(func() { runs++ })
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if runs != 1 {
		t.Errorf("runs = %d, want 1", runs)
	}
}

// Queue does not wake the poller, so Run must see the queued callback before
// it blocks. An idle Readable subscription keeps the loop alive and would let
// Run block forever; the queued callback removes it. If Run blocked with the
// callback still queued, runWithTimeout would fail.
//
// Cases: Queue called before Run, from a timer callback, from a queued
// callback, and from a posted callback.
func TestQueueDoesNotLetRunBlock(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*testing.T, *Loop, Callback)
	}{
		{
			name: "queue called before Run",
			setup: func(t *testing.T, loop *Loop, cb Callback) {
				loop.Queue(cb)
			},
		},
		{
			name: "queue called from a timer callback",
			setup: func(t *testing.T, loop *Loop, cb Callback) {
				loop.AddTimeout(time.Millisecond, func() {
					loop.Queue(cb)
				})
			},
		},
		{
			name: "queue called from a queued callback",
			setup: func(t *testing.T, loop *Loop, cb Callback) {
				loop.Queue(func() {
					loop.Queue(cb)
				})
			},
		},
		{
			name: "queue called from a posted callback",
			setup: func(t *testing.T, loop *Loop, cb Callback) {
				if err := loop.Post(func() { loop.Queue(cb) }); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loop := newTestLoop(t)
			r, _ := newPipe(t)
			if err := loop.Subscribe(r, Readable, func() { t.Error("idle pipe became readable"); loop.Stop() }); err != nil {
				t.Fatal(err)
			}
			runs := 0
			cb := func() {
				runs++
				if err := loop.Unsubscribe(r, Readable); err != nil {
					t.Error(err)
					loop.Stop()
				}
			}
			tt.setup(t, loop, cb)
			if err := runWithTimeout(t, loop); err != nil {
				t.Fatal(err)
			}
			if runs != 1 {
				t.Errorf("runs = %d, want 1", runs)
			}
		})
	}
}

// Queue from an fd callback: the callback runs in the same iteration, after
// the fd events. The fd callback also calls Stop, and Run returns at the end
// of that iteration, so the queued callback has run only if Run runs queued
// callbacks after the fd events, not at the start of the next iteration.
func TestQueueFromFdCallbackRuns(t *testing.T) {
	loop := newTestLoop(t)
	_, w := newPipe(t)
	fdCallbackRuns := 0
	queueCallbackRuns := 0
	cb := func() {
		fdCallbackRuns++
		loop.Queue(func() {
			queueCallbackRuns++
		})
		if err := loop.Unsubscribe(w, Writable); err != nil {
			t.Error(err)
		}
		loop.Stop()
	}
	if err := loop.Subscribe(w, Writable, cb); err != nil {
		t.Fatal(err)
	}
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if fdCallbackRuns != 1 {
		t.Errorf("fdCallbackRuns = %d, want 1", fdCallbackRuns)
	}
	if queueCallbackRuns != 1 {
		t.Errorf("queueCallbackRuns = %d, want 1", queueCallbackRuns)
	}
}

// Queue and Post share one queue: callbacks added from the same goroutine run
// in the order they were added, whichever of Queue and Post added them.
func TestQueueAndPostRunInOrder(t *testing.T) {
	loop := newTestLoop(t)
	var events []string
	loop.Queue(func() { events = append(events, "queue 1") })
	if err := loop.Post(func() { events = append(events, "post 1") }); err != nil {
		t.Fatal(err)
	}
	fail := func(err error) {
		t.Error(err)
		loop.Stop()
	}
	loop.Queue(func() {
		events = append(events, "queue 2")
		loop.Queue(func() { events = append(events, "queue 3") })
		if err := loop.Post(func() { events = append(events, "post 3") }); err != nil {
			fail(err)
		}
		loop.Queue(func() { events = append(events, "queue 4") })
		if err := loop.Post(func() { events = append(events, "post 4") }); err != nil {
			fail(err)
		}
	})
	if err := loop.Post(func() { events = append(events, "post 2") }); err != nil {
		t.Fatal(err)
	}
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	want := []string{"queue 1", "post 1", "queue 2", "post 2", "queue 3", "post 3", "queue 4", "post 4"}
	if !slices.Equal(events, want) {
		t.Errorf("events = %v, want %v", events, want)
	}
}

// A callback that keeps queuing itself runs once per iteration, not in a loop
// within one batch, so timers still fire.
//
// The first run adds a 1ms timer and moves the fake clock forward 1ms, so the
// timer is due at the start of the next iteration. It must run between the
// two callback runs; if Run ran the requeued callback in the same batch, the
// timer would come after both.
func TestRequeuingCallbackDoesNotStarveTimers(t *testing.T) {
	loop := newTestLoop(t)
	offset := time.Duration(0)
	loop.now = func() time.Duration { return offset }
	var events []string
	runs := 0
	var cb Callback
	cb = func() {
		runs++
		events = append(events, fmt.Sprintf("queue %d", runs))
		if runs == 2 {
			return
		}
		n := runs
		loop.AddTimeout(time.Millisecond, func() {
			events = append(events, fmt.Sprintf("timer %d", n))
		})
		offset += time.Millisecond
		loop.Queue(cb)
	}
	loop.Queue(cb)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	want := []string{"queue 1", "timer 1", "queue 2"}
	if !slices.Equal(events, want) {
		t.Errorf("events = %v, want %v", events, want)
	}
}

// The mirror of TestRequeuingCallbackDoesNotStarveTimers: a timer that keeps
// rescheduling itself, and takes at least as long as its own delay, runs once
// per iteration, so a queued callback still runs between two runs.
//
// Each run adds a new 1ms timer, then moves the fake clock forward 1ms to
// stand for a slow callback, so the new timer is already due when the run
// returns. runDueTimers must only run timers that were due at the start of
// its pass (it collects them first, against the now read once per
// iteration). If it kept running whatever is due by the live clock, the
// second run would come before the queued callback, and in real code a slow
// self-rescheduling timer would block fd events and queued callbacks forever.
func TestReschedulingTimerDoesNotStarveQueue(t *testing.T) {
	loop := newTestLoop(t)
	offset := time.Duration(0)
	loop.now = func() time.Duration { return offset }
	var events []string
	runs := 0
	var tick Callback
	tick = func() {
		runs++
		events = append(events, fmt.Sprintf("timer %d", runs))
		if runs == 2 {
			return
		}
		loop.AddTimeout(time.Millisecond, tick)
		offset += time.Millisecond
	}
	loop.AddTimeout(time.Millisecond, tick)
	loop.Queue(func() {
		events = append(events, "queue")
	})
	offset = time.Millisecond // the first timer is due on the first iteration
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	want := []string{"timer 1", "queue", "timer 2"}
	if !slices.Equal(events, want) {
		t.Errorf("events = %v, want %v", events, want)
	}
}

// Queue on the loop's goroutine while other goroutines Post: every callback
// runs exactly once. Queue and Post both append to tasks, so this fails under
// -race if Queue does not hold mu. Check that it does fail against an
// unlocked Queue before trusting it.
func TestQueueConcurrentWithPost(t *testing.T) {
	loop := newTestLoop(t)
	queueRuns := 0
	queueCalls := 0
	postRuns := 0
	var postFinish atomic.Bool
	started := make(chan struct{})
	startedOnce := false
	var cb Callback
	cb = func() {
		if !startedOnce {
			startedOnce = true
			close(started)
		}
		if postFinish.Load() {
			return
		}
		for range 100 {
			queueCalls++
			loop.Queue(func() {
				queueRuns++
			})
		}
		loop.Queue(cb)
	}
	loop.Queue(cb)
	pending := loop.Hold()
	abort := make(chan struct{})
	var wg sync.WaitGroup
	for range 1000 {
		wg.Go(func() {
			select {
			case <-started:
			case <-abort:
				return
			}
			if err := loop.Post(func() { postRuns++ }); err != nil {
				t.Error(err)
			}
		})
	}
	var wg2 sync.WaitGroup
	wg2.Go(func() {
		wg.Wait()
		postFinish.Store(true)
		if err := pending.Done(func() {}); err != nil {
			t.Error(err)
		}
	})
	defer wg2.Wait()
	defer close(abort)
	if err := runWithTimeout(t, loop); err != nil {
		t.Fatal(err)
	}
	if queueRuns != queueCalls {
		t.Errorf("queueRuns = %d, want %d", queueRuns, queueCalls)
	}
	if postRuns != 1000 {
		t.Errorf("postRuns = %d, want 1000", postRuns)
	}
}

// Close drops callbacks that were queued but have not run and releases them,
// so whatever they capture can be garbage-collected.
func TestCloseDropsCallbacksFromQueue(t *testing.T) {
	loop := newTestLoop(t)
	runs := 0
	// The tracked object must contain a pointer. Go packs tiny pointer-free
	// objects (16 bytes or less, such as new(int)) together into one block,
	// and the GC frees the block only when every object in it is unreachable,
	// so a weak pointer to such an object may never become nil even after
	// Close drops the callback (see the weak package docs).
	p := new(*int)
	wr := weak.Make(p)
	loop.Queue(func() {
		*p = nil
		runs++
	})
	if err := loop.Close(); err != nil {
		t.Fatal(err)
	}
	if err := runWithTimeout(t, loop); !errors.Is(err, ErrClosed) {
		t.Fatalf("Run() = %v, want ErrClosed", err)
	}
	runtime.GC()
	if wr.Value() != nil {
		t.Errorf("queued callback still reachable after Close; Close must drop it")
	}
	if runs != 0 {
		t.Errorf("runs = %d, want 0", runs)
	}
}

// Queue with a nil callback panics on the caller's side, instead of later
// when Run calls it.
func TestQueuePanicsWithNilCallback(t *testing.T) {
	loop := newTestLoop(t)
	fn := func() {
		loop.Queue(nil)
	}
	if r := testutil.RecoverPanic(fn); r != panicNilCallback {
		t.Fatalf("panic = %q, want %q", r, panicNilCallback)
	}
}

// Queue after Close panics, like Subscribe and Hold: it is only called on the
// loop's goroutine, where using a closed loop is a bug. Queue panics while
// holding mu, so this also checks that the panic releases mu: otherwise the
// Close in newTestLoop's cleanup would deadlock.
func TestQueueAfterClosePanics(t *testing.T) {
	loop := newTestLoop(t)
	if err := loop.Close(); err != nil {
		t.Fatal(err)
	}
	fn := func() {
		loop.Queue(func() {})
	}
	if r := testutil.RecoverPanic(fn); r != panicLoopClosed {
		t.Fatalf("panic = %q, want %q", r, panicLoopClosed)
	}
}
