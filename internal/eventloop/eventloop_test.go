package eventloop

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/zain-saqer/tinynode/internal/testutil"
)

func newTestLoop(t *testing.T) *Loop {
	t.Helper()
	loop, err := New()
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

// runWithTimeout runs loop with testutil.RunWithTimeout. Stop must run on the
// loop's goroutine, so the timeout posts it.
func runWithTimeout(t *testing.T, loop *Loop) error {
	t.Helper()
	return testutil.RunWithTimeout(t, loop.Run, func() error { return loop.Post(loop.Stop) })
}

// Timeouts run in deadline order, across loop iterations. The timers are added
// at 1ms, so their deadlines are 2ms and 11ms. Run starts at 5ms, so only
// timer 1 is due; it moves the fake clock to 30ms, so timer 2 is due on the
// next iteration. Without that move the clock would stay at 5ms, timer 2
// would never be due, and Run would not return before runWithTimeout fails.
func TestTimeoutRunInOrder(t *testing.T) {
	loop := newTestLoop(t)
	offset := time.Millisecond
	loop.now = func() time.Duration {
		return offset
	}
	events := make([]int, 0)
	loop.AddTimeout(time.Millisecond,
		func() {
			events = append(events, 1)
			offset += 25 * time.Millisecond
		})
	loop.AddTimeout(10*time.Millisecond,
		func() {
			events = append(events, 2)
		})
	offset = 5 * time.Millisecond
	err := runWithTimeout(t, loop)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(events, []int{1, 2}) {
		t.Fatalf("got events %v, want %v", events, []int{1, 2})
	}
}

func TestRunWaitsForTimer(t *testing.T) {
	loop := newTestLoop(t)
	fired := false
	start := loop.Now()
	loop.AddTimeout(20*time.Millisecond,
		func() {
			fired = true
		})
	err := runWithTimeout(t, loop)
	if err != nil {
		t.Fatal(err)
	}
	if !fired {
		t.Fatal("expected timer to fire")
	}
	if elapsed := loop.Now() - start; elapsed < 20*time.Millisecond {
		t.Fatalf("got elapsed %v, want at least 20ms", elapsed)
	}
}

// Run returns right away on a loop with no timers.
func TestRunReturnsOnEmptyLoop(t *testing.T) {
	loop := newTestLoop(t)
	err := runWithTimeout(t, loop)
	if err != nil {
		t.Fatal(err)
	}
}

// Run on a closed loop with a pending timer must fail with ErrClosed instead
// of blocking or touching a reused fd.
func TestRunAfterCloseReturnsErrClosed(t *testing.T) {
	l := newTestLoop(t)
	l.now = func() time.Duration {
		return 0
	}
	l.AddTimeout(time.Millisecond, func() {})
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := runWithTimeout(t, l); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want %v", err, ErrClosed)
	}
}

// Calling Close twice on a Loop returns nil both times.
func TestLoopCloseTwiceReturnsNil(t *testing.T) {
	l := newTestLoop(t)
	if err := l.Close(); err != nil {
		t.Fatalf("Close() = %v, want nil", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close() = %v, want nil", err)
	}
}

// Run on a closed loop with no timers, tasks or holds must return ErrClosed,
// not nil. Before the closed check, isAlive was false, so Run returned nil
// without ever reaching the poller.
func TestRunOnClosedEmptyLoopReturnsErrClosed(t *testing.T) {
	l := newTestLoop(t)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := runWithTimeout(t, l); !errors.Is(err, ErrClosed) {
		t.Fatalf("runWithTimeout() = %v, want %v", err, ErrClosed)
	}
}

// Close drops the timers that have not fired: the heap is empty afterwards,
// so the callbacks (and anything they captured) can be garbage collected.
func TestCloseDropsPendingTimers(t *testing.T) {
	l := newTestLoop(t)
	l.AddTimeout(time.Millisecond, func() {})
	l.AddInterval(time.Millisecond, func() {})
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if len(l.timers) != 0 {
		t.Fatalf("len(l.timers) = %d, want 0", len(l.timers))
	}
}

// Run called from a Callback panics with panicLoopRunning instead of starting
// a second loop over the same timer and task batches.
func TestRunFromCallbackPanics(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration { return offset }
	l.AddTimeout(time.Millisecond, func() {
		// l.Run() must panic here
		_ = l.Run()
	})
	offset += time.Millisecond
	recovered := make(chan any, 1)
	go func() {
		recovered <- testutil.RecoverPanic(func() {
			if err := l.Run(); err != nil {
				t.Errorf("Run() = %v, want a panic", err)
			}
		})
	}()
	select {
	case r := <-recovered:
		if r != panicLoopRunning {
			t.Fatalf("panic value = %v, want %v", r, panicLoopRunning)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return")
	}
	if l.running {
		t.Errorf("l.running = %v, want false", l.running)
	}
}

// Close called from a Callback returns ErrRunning and does nothing: the loop
// keeps its timers and its poller, so a later timer still fires.
func TestCloseFromCallbackReturnsErrRunning(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration { return offset }
	l.AddTimeout(time.Millisecond, func() {
		offset += time.Millisecond
		if err := l.Close(); !errors.Is(err, ErrRunning) {
			t.Errorf("l.Close() = %v, want %v", err, ErrRunning)
		}
	})
	runs := 0
	l.AddTimeout(2*time.Millisecond, func() { runs++ })
	offset += time.Millisecond
	if err := runWithTimeout(t, l); err != nil {
		t.Fatal(err)
	}
	if runs != 1 {
		t.Errorf("runs = %d, want 1", runs)
	}
}

// A Callback cannot return an error, so a panic is its only way to fail, and
// Run must not swallow it: the panic propagates out of Run with the same
// value, whichever kind of callback panicked.
func TestCallbackPanicPropagatesOutOfRun(t *testing.T) {
	panicValue := "test panic"
	tests := []struct {
		name  string
		setup func(t *testing.T, l *Loop)
	}{
		{
			name: "timer",
			setup: func(t *testing.T, l *Loop) {
				l.AddTimeout(time.Millisecond, func() {
					panic(panicValue)
				})
				l.now = func() time.Duration {
					return time.Millisecond
				}
			},
		},
		{
			name: "posted",
			setup: func(t *testing.T, l *Loop) {
				if err := l.Post(func() { panic(panicValue) }); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "Pending.Done",
			setup: func(t *testing.T, l *Loop) {
				if err := l.Hold().Done(func() { panic(panicValue) }); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "subscription",
			setup: func(t *testing.T, l *Loop) {
				_, w := newPipe(t)
				if err := l.Subscribe(w, Writable, func() { panic(panicValue) }); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newTestLoop(t)
			l.now = func() time.Duration {
				return 0
			}
			tt.setup(t, l)
			recovered := make(chan any, 1)
			go func() {
				recovered <- testutil.RecoverPanic(func() {
					if err := l.Run(); err != nil {
						t.Errorf("Run = %v, want a panic", err)
					}
				})
			}()
			select {
			case r := <-recovered:
				if r != panicValue {
					t.Fatalf("panic = %v, want %v", r, panicValue)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Run() didn't return")
			}
			if l.running {
				t.Error("l.running = true after the panic, want false")
			}
		})
	}
}

// errInjectedWait is the error failFirstWaitPoller returns from its first
// wait.
var errInjectedWait = errors.New("injected wait error")

// failFirstWaitPoller wraps a poller. Its first wait returns errInjectedWait
// without waiting or reporting any event, like a kevent call that failed;
// later waits go to the wrapped poller.
type failFirstWaitPoller struct {
	poller
	failed bool
}

func (p *failFirstWaitPoller) wait(timeout time.Duration, ready readyFunc) error {
	if !p.failed {
		p.failed = true
		return errInjectedWait
	}
	return p.poller.wait(timeout, ready)
}

// If wait fails, Run returns the error unchanged and keeps the loop's work, so
// calling Run again retries. wait comes before runTasks in an iteration, so a
// failed wait returns before the posted callback runs: it is still queued
// after the first Run, and the second Run runs it.
func TestRunReturnsWaitErrorAndCanRunAgain(t *testing.T) {
	l := newTestLoop(t)
	l.poller = &failFirstWaitPoller{poller: l.poller}
	runs := 0
	if err := l.Post(func() { runs++ }); err != nil {
		t.Fatal(err)
	}
	if err := runWithTimeout(t, l); err != errInjectedWait {
		t.Fatalf("Run() = %v, want %v", err, errInjectedWait)
	}
	if runs != 0 {
		t.Fatalf("runs = %d, want 0", runs)
	}
	if err := runWithTimeout(t, l); err != nil {
		t.Fatalf("second Run() = %v, want nil", err)
	}
	if runs != 1 {
		t.Fatalf("runs = %d, want 1", runs)
	}
}

// Stop from a timer callback makes wait poll with a zero timeout instead of
// blocking. The only subscription is never ready, and nothing else is pending
// (no posted callback, no ready fd, no other timer), so without that zero
// timeout wait would block forever and runWithTimeout would fail. The
// subscription also keeps the loop alive, so Run returning nil means Stop
// ended it.
func TestStopFromTimerDoesNotBlock(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration {
		return offset
	}
	r, _ := newPipe(t)
	if err := l.Subscribe(r, Readable, func() {
		t.Error("Readable callback ran, but the pipe is never written")
	}); err != nil {
		t.Fatal(err)
	}
	l.AddTimeout(time.Millisecond, l.Stop)
	offset += time.Millisecond
	if err := runWithTimeout(t, l); err != nil {
		t.Fatal(err)
	}
}

// Stop from a timer callback lets Run finish the iteration, like libuv's
// uv_stop: wait still polls once, so ready fd callbacks run, then the posted
// callbacks run, and then Run returns. The idle Readable subscription keeps
// the loop alive, so Run returning nil means Stop ended it. Here the posted
// callback and the ready Writable fd already keep wait from blocking, so this
// test does not cover blocking; TestStopFromTimerDoesNotBlock does.
func TestStopFromTimerFinishesIteration(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration {
		return offset
	}
	r, _ := newPipe(t)
	if err := l.Subscribe(r, Readable, func() { t.Error("Readable callback ran") }); err != nil {
		t.Fatal(err)
	}
	_, w := newPipe(t)
	writableRuns := 0
	postCalls := 0
	if err := l.Subscribe(w, Writable, func() {
		writableRuns++
		if err := l.Unsubscribe(w, Writable); err != nil {
			t.Error(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	l.AddTimeout(time.Millisecond, func() {
		if err := l.Post(func() { postCalls++ }); err != nil {
			t.Error(err)
		}
		l.Stop()
	})
	offset += time.Millisecond
	if err := runWithTimeout(t, l); err != nil {
		t.Error(err)
	}
	if writableRuns != 1 {
		t.Errorf("writableRuns = %d, want 1", writableRuns)
	}
	if postCalls != 1 {
		t.Errorf("postCalls = %d, want 1", postCalls)
	}
}

// Each Stop ends one Run: the flag is cleared when Run returns, so the next
// Run runs the work that is still pending. The fake clock stays at 1ms during
// the first Run, so the second timer (due at 2ms) is never due there and keeps
// the loop alive: the first Run can only return because the first timer
// called Stop. Then the clock moves to 2ms, and the second Run runs the second
// timer. If the flag were not cleared, the second Run would return right away
// and the second timer would never run.
func TestRunAfterStopRunsPendingWork(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration {
		return offset
	}
	l.AddTimeout(time.Millisecond, l.Stop)
	secondTimerRuns := 0
	l.AddTimeout(2*time.Millisecond, func() {
		secondTimerRuns++
	})
	offset = time.Millisecond
	if err := runWithTimeout(t, l); err != nil {
		t.Fatal(err)
	}
	if l.stop != false {
		t.Errorf("l.stop = %v, want false", l.stop)
	}
	if secondTimerRuns != 0 {
		t.Errorf("secondTimerRuns = %d after the first Run, want 0", secondTimerRuns)
	}
	offset = 2 * time.Millisecond
	if err := runWithTimeout(t, l); err != nil {
		t.Fatalf("second Run() = %v, want nil", err)
	}
	if secondTimerRuns != 1 {
		t.Errorf("secondTimerRuns = %d after the second Run, want 0", secondTimerRuns)
	}
}

// Stop before Run makes that Run return right away, and is used up by it. A
// timer is due and a callback is posted, so both would run in the first
// iteration if Run got past its first stop check. Neither running in the
// first Run shows Run returned before its first phase, which is where the
// stop check has to be. The second Run runs both: the flag was cleared and
// nothing was dropped.
func TestStopBeforeRunReturnsRightAway(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration { return offset }
	tmrRuns := 0
	l.AddTimeout(time.Millisecond, func() {
		tmrRuns++
	})
	postRuns := 0
	if err := l.Post(func() { postRuns++ }); err != nil {
		t.Fatal(err)
	}
	l.Stop()
	offset = time.Millisecond
	if err := runWithTimeout(t, l); err != nil {
		t.Fatal(err)
	}
	if l.stop {
		t.Errorf("l.stop = %t after first Run, want false", l.stop)
	}
	if tmrRuns != 0 {
		t.Errorf("tmrRuns = %d after first Run, want 0", tmrRuns)
	}
	if postRuns != 0 {
		t.Errorf("postRuns = %d after first Run, want 0", postRuns)
	}
	if err := runWithTimeout(t, l); err != nil {
		t.Fatal(err)
	}
	if tmrRuns != 1 {
		t.Errorf("tmrCalls = %d after second Run, want 1", tmrRuns)
	}
	if postRuns != 1 {
		t.Errorf("runs = %d after second Run, want 1", postRuns)
	}
}

// Another goroutine stops the loop by posting l.Stop, which also wakes a Run
// that is blocked in wait. The idle Readable subscription keeps the loop
// alive, and with no timers wait blocks forever, so the wake from Post is the
// only thing that can unblock Run. The sleep is best effort to let Run block
// first; if Post wins the race, Run sees the queued task and still returns,
// but the wake is not tested that time. Stop is not safe for concurrent use,
// which is why it is posted instead of called. Run with -race.
func TestPostStopFromAnotherGoroutineStopsBlockedRun(t *testing.T) {
	l := newTestLoop(t)
	r, _ := newPipe(t)
	if err := l.Subscribe(r, Readable, func() {
		t.Error("Readable callback ran, but the pipe is never written")
	}); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		// the sleep is best effort to let Run block first but not a guarantee
		time.Sleep(50 * time.Millisecond)
		result <- l.Post(l.Stop)
	}()
	if err := runWithTimeout(t, l); err != nil {
		t.Fatal(err)
	}
	if l.stop {
		t.Errorf("l.stop = %t, want false", l.stop)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}
