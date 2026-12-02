package eventloop

import (
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/zain-saqer/tinynode/internal/testutil"
)

// Clamping

func TestAddTimeoutMaxBoundary(t *testing.T) {
	l := newTestLoop(t)
	l.now = func() time.Duration {
		return 0
	}
	// max timeout
	timeout := (1<<31 - 1) * time.Millisecond
	h1 := l.AddTimeout(timeout, func() {})
	if h1.t.timeout != timeout {
		t.Fatalf("got timeout %v, want %v", h1.t.timeout, timeout)
	}
	// 1 ms above the timeout clamps to 1 ms
	timeout2 := (1 << 31) * time.Millisecond
	h2 := l.AddTimeout(timeout2, func() {})
	if h2.t.timeout != time.Millisecond {
		t.Fatalf("got timeout %v, want %v", h2.t.timeout, time.Millisecond)
	}
}

func TestAddTimeoutClampsNonPositiveTimeout(t *testing.T) {
	tests := []struct {
		name    string
		timeout time.Duration
	}{
		{"zero", 0},
		{"negative 1ns", -1},
		{"negative 5ms", -5 * time.Millisecond},
		{"min int64", math.MinInt64},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newTestLoop(t)
			l.now = func() time.Duration {
				return 0
			}
			runs := 0
			l.AddTimeout(tt.timeout, func() {
				runs++
			})
			l.runDueTimers(time.Duration(0))
			if runs != 0 {
				t.Fatalf("got %d runs, want 0", runs)
			}
			l.runDueTimers(time.Millisecond)
			if runs != 1 {
				t.Fatalf("got %d runs, want 1", runs)
			}
		})
	}
}

// setTimeout(a, 0) then setTimeout(b, -5): both clamp to 1ms, so a runs first.
func TestClampedTimeoutsRunInInsertionOrder(t *testing.T) {
	l := newTestLoop(t)
	l.now = func() time.Duration {
		return 0
	}
	events := make([]int, 0)
	l.AddTimeout(0, func() {
		events = append(events, 1)
	})
	l.AddTimeout(-5*time.Millisecond, func() {
		events = append(events, 2)
	})
	l.runDueTimers(time.Millisecond)
	if !slices.Equal(events, []int{1, 2}) {
		t.Fatalf("got events %v, want [1 2]", events)
	}
}

// runDueTimersWithTimeout runs runDueTimers on another goroutine and fails
// the test if it doesn't return within 2 seconds.
func runDueTimersWithTimeout(t *testing.T, l *Loop, now time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		l.runDueTimers(now)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("runDueTimers did not return")
	}
}

// A 0ms interval with a frozen clock fires once per runDueTimers pass
// instead of looping forever.
func TestAddIntervalClampsZeroTimeout(t *testing.T) {
	l := newTestLoop(t)
	l.now = func() time.Duration {
		return 0
	}
	runs := 0
	l.AddInterval(0, func() {
		runs++
	})
	runDueTimersWithTimeout(t, l, time.Millisecond)
	if runs != 1 {
		t.Fatalf("got %d runs, want 1", runs)
	}
}

func TestAddTimeoutHugeTimeoutDoesNotOverflow(t *testing.T) {
	l := newTestLoop(t)
	l.now = func() time.Duration {
		return 0
	}
	runs := 0
	h := l.AddTimeout(math.MaxInt64, func() {
		runs++
	})
	if h.t.timeout != time.Millisecond {
		t.Fatalf("got timeout %v, want %v", h.t.timeout, time.Millisecond)
	}
	l.runDueTimers(time.Millisecond)
	if runs != 1 {
		t.Fatalf("got %d runs, want 1", runs)
	}
}

// Ordering

func TestRunDueTimersRunsDueTimersInOrder(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration {
		return offset
	}
	var events []int
	add := func(id int, timeout time.Duration) {
		l.AddTimeout(timeout, func() {
			events = append(events, id)
		})
	}
	add(1, 0*time.Millisecond)
	add(2, 10*time.Millisecond)
	add(3, 5*time.Millisecond)
	add(4, 0*time.Millisecond)

	l.runDueTimers(5 * time.Millisecond)
	expectedEvents := []int{1, 4, 3}
	if !slices.Equal(events, expectedEvents) {
		t.Fatalf("got events %v, want %v", events, expectedEvents)
	}
}

// A timeout added from inside another timer's callback is scheduled from
// Now(), keeps the loop alive, and runs on a later pass, not in the same one.
func TestAddTimeoutWorksInsideAddTimeoutCallback(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration {
		return offset
	}
	runs := 0
	var a *Timer
	var b *Timer
	a = l.AddTimeout(1*time.Millisecond, func() {
		runs++
		b = l.AddTimeout(1*time.Millisecond, func() {
			runs++
		})
	})
	if len(l.timers) != 1 {
		t.Fatalf("got %d timers, want 1", len(l.timers))
	}
	if l.timers[0].id != a.ID() {
		t.Fatalf("got timer id %d, want %d", l.timers[0].id, a.ID())
	}
	offset = 1 * time.Millisecond
	l.runDueTimers(offset)
	if len(l.timers) != 1 {
		t.Fatalf("got %d timers, want 1", len(l.timers))
	}
	if l.timers[0].id != b.ID() {
		t.Fatalf("got timer id %d, want %d", l.timers[0].id, b.ID())
	}
	if runs != 1 {
		t.Fatalf("got %d runs, want 1", runs)
	}
	offset = 2 * time.Millisecond
	l.runDueTimers(offset)
	if runs != 2 {
		t.Fatalf("got %d runs, want 2", runs)
	}
}

// runDueTimers reuses its batch buffer and doesn't allocate once warmed up.
func TestRunDueTimersDoesNotAllocate(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration {
		return offset
	}
	l.AddInterval(time.Millisecond, func() {})
	l.AddInterval(time.Millisecond, func() {})
	l.AddInterval(time.Millisecond, func() {})
	allocs := testing.AllocsPerRun(100, func() {
		offset += time.Millisecond
		l.runDueTimers(offset)
	})
	if allocs != 0 {
		t.Fatalf("got %v allocs, want 0", allocs)
	}
}

// Several timers with the same deadline run in the order they were added.
func TestEqualDeadlinesRunInInsertionOrder(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration {
		return offset
	}
	var events []int
	add := func(id int, timeout time.Duration) {
		l.AddTimeout(timeout, func() {
			events = append(events, id)
		})
	}
	add(1, 2*time.Millisecond)
	add(2, 1*time.Millisecond)
	add(3, 1*time.Millisecond)
	add(4, 2*time.Millisecond)

	l.runDueTimers(5 * time.Millisecond)
	expectedEvents := []int{2, 3, 1, 4}
	if !slices.Equal(events, expectedEvents) {
		t.Fatalf("got events %v, want %v", events, expectedEvents)
	}
}

// Repeating

func TestRunDueTimersReschedulesRepeatingTimer(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	runs := 0
	l.now = func() time.Duration {
		return offset
	}
	l.AddInterval(time.Millisecond, func() {
		runs++
		offset += time.Millisecond
	})
	for range 5 {
		l.runDueTimers(5 * time.Millisecond)
	}
	if runs != 5 {
		t.Fatalf("got %d runs, want 5", runs)
	}
}

func TestRescheduledIntervalRunsAfterTimersWithSameDeadline(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration {
		return offset
	}
	events := ""
	l.AddInterval(time.Millisecond, func() {
		events += "A"
	})
	l.AddTimeout(2*time.Millisecond, func() {
		events += "B"
	})
	offset = time.Millisecond
	l.runDueTimers(offset)
	offset = 2 * time.Millisecond
	l.runDueTimers(offset)
	// A is re-inserted at 2ms after B, so B runs first.
	if events != "ABA" {
		t.Fatalf("got events %s, want ABA", events)
	}
}

// Cancelling

// CancelTimer ignores timers this loop didn't create (nil, a zero Timer, or a
// timer from another loop), even when the timer's index doesn't fit this
// loop's heap. Nothing is removed and nothing panics.
func TestCancelTimerNoOpOnInvalidTimers(t *testing.T) {
	assertOnlyTimer := func(t *testing.T, loop *Loop, tm *timer) {
		t.Helper()
		if len(loop.timers) != 1 {
			t.Fatalf("got %d timers, want 1", len(loop.timers))
		}
		if loop.timers[0] != tm {
			t.Fatalf("got timer ID %d in the heap, want %d", loop.timers[0].id, tm.id)
		}
	}
	t.Run("nil", func(t *testing.T) {
		loop := newTestLoop(t)
		loop.now = func() time.Duration { return 0 }
		h := loop.AddTimeout(time.Millisecond, func() {})
		loop.CancelTimer(nil)
		assertOnlyTimer(t, loop, h.t)
	})
	t.Run("no *timer inside", func(t *testing.T) {
		loop := newTestLoop(t)
		loop.now = func() time.Duration { return 0 }
		h := loop.AddTimeout(time.Millisecond, func() {})
		loop.CancelTimer(&Timer{})
		assertOnlyTimer(t, loop, h.t)
	})
	t.Run("other loop Timer", func(t *testing.T) {
		loop := newTestLoop(t)
		loop.now = func() time.Duration { return 0 }
		h1 := loop.AddTimeout(time.Millisecond, func() {})
		loop2 := newTestLoop(t)
		h2 := loop2.AddTimeout(time.Millisecond, func() {})
		loop.CancelTimer(h2)
		assertOnlyTimer(t, loop, h1.t)
	})

	t.Run("zero Timer on empty loop", func(t *testing.T) {
		loop := newTestLoop(t)
		loop.now = func() time.Duration { return 0 }
		loop.CancelTimer(&Timer{})
		if len(loop.timers) != 0 {
			t.Fatalf("got %d timers, want 0", len(loop.timers))
		}
	})

	t.Run("other loop Timer past heap end", func(t *testing.T) {
		loop := newTestLoop(t)
		loop.now = func() time.Duration { return 0 }
		h := loop.AddTimeout(time.Millisecond, func() {})
		loop2 := newTestLoop(t)
		loop2.now = func() time.Duration { return 0 }
		loop2.CancelTimer(h)
		if len(loop2.timers) != 0 {
			t.Fatalf("got %d timers, want 0", len(loop2.timers))
		}
		assertOnlyTimer(t, loop, h.t)
		if h.t.canceled {
			t.Fatalf("expected timer not to be canceled")
		}
	})
}

// Cancelling a timer through the wrong loop doesn't mark it canceled. Timer B
// cancels interval A through loop2 while A is popped and waiting in loop1's
// batch, and A still runs and is rescheduled.
func TestCancelTimerDoesNotChangeOtherLoopTimers(t *testing.T) {
	loop1 := newTestLoop(t)
	loop1.now = func() time.Duration { return 0 }
	loop2 := newTestLoop(t)
	loop2.now = func() time.Duration { return 0 }
	runs := 0
	var intervalA *Timer
	loop1.AddTimeout(time.Millisecond, func() {
		runs++
		loop2.CancelTimer(intervalA)
	})
	intervalA = loop1.AddInterval(time.Millisecond, func() {
		runs++
	})
	loop1.runDueTimers(time.Millisecond)
	if runs != 2 {
		t.Fatalf("got %d runs, want 2", runs)
	}
	if len(loop1.timers) != 1 {
		t.Fatalf("got %d timers, want 1", len(loop1.timers))
	}
	if loop1.timers[0] != intervalA.t {
		t.Fatalf("got timer ID %d in the heap, want %d (A)", loop1.timers[0].id, intervalA.ID())
	}
}

// A timer canceled before its deadline never runs, and the loop is no
// longer alive because of it.
func TestCancelTimerBeforeItFires(t *testing.T) {
	l := newTestLoop(t)
	l.now = func() time.Duration {
		return 0
	}
	runs := 0
	timer := l.AddTimeout(time.Millisecond, func() {
		runs++
	})
	l.CancelTimer(timer)
	l.runDueTimers(2 * time.Millisecond)
	if runs != 0 {
		t.Fatal("expected timer to not run")
	}
	if l.isAlive() {
		t.Fatal("expected loop to not be alive")
	}
}

// An interval that cancels itself inside its callback is not rescheduled.
func TestCancelTimerFromOwnCallback(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration {
		return offset
	}
	runs := 0
	var h *Timer
	h = l.AddInterval(time.Millisecond, func() {
		runs++
		l.CancelTimer(h)
		offset += time.Millisecond
	})
	l.runDueTimers(1 * time.Millisecond)
	if runs != 1 {
		t.Fatalf("got %d runs, want 1", runs)
	}
	l.runDueTimers(2 * time.Millisecond)
	if runs != 1 {
		t.Fatalf("got %d runs, want 1", runs)
	}
}

// A timer that cancels another due timer in the same pass stops it from
// running.
func TestCancelTimerFromAnotherTimersCallback(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration {
		return offset
	}
	runs := 0
	timer := l.AddTimeout(2*time.Millisecond, func() {
		runs++
	})
	l.AddTimeout(time.Millisecond, func() {
		l.CancelTimer(timer)
	})
	l.runDueTimers(3 * time.Millisecond)
	if runs != 0 {
		t.Fatalf("expected canceled timer to not run")
	}
}

// Cancelling the same timer twice is a no-op the second time.
func TestCancelTimerTwice(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration {
		return offset
	}
	runs := 0
	timer := l.AddTimeout(2*time.Millisecond, func() {
		runs++
	})
	l.CancelTimer(timer)
	l.CancelTimer(timer)
	l.runDueTimers(3 * time.Millisecond)
	if runs != 0 {
		t.Fatalf("expected canceled timer to not run")
	}
}

// Cancelling a timeout that has already fired is a no-op and leaves the
// other timers in the heap alone.
func TestCancelTimerAfterItFired(t *testing.T) {
	l := newTestLoop(t)
	offset := time.Duration(0)
	l.now = func() time.Duration {
		return offset
	}
	runs := 0
	h1 := l.AddTimeout(1*time.Millisecond, func() {
		runs++
	})
	h2 := l.AddTimeout(2*time.Millisecond, func() {
		runs++
	})
	l.runDueTimers(1 * time.Millisecond)
	if runs != 1 {
		t.Fatalf("got %d runs, want 1", runs)
	}
	l.CancelTimer(h1)
	if len(l.timers) != 1 {
		t.Fatalf("got %d timers, want 1", len(l.timers))
	}
	if l.timers[0].id != h2.t.id {
		t.Fatalf("got timer ID %d in the heap, want %d (timer2)", l.timers[0].id, h2.ID())
	}
}

// Cancelling a copy of a Timer (cp := *timer) cancels the same timer, even
// after the heap has reordered since the copy was made, and leaves the other
// timers alone.
func TestCancelTimerCopyCancelsSameTimer(t *testing.T) {
	l := newTestLoop(t)
	l.now = func() time.Duration {
		return 0
	}
	aRan := false
	bRan := false
	a := l.AddTimeout(20*time.Millisecond, func() { aRan = true })
	cp := *a
	b := l.AddTimeout(10*time.Millisecond, func() { bRan = true })
	l.CancelTimer(&cp)
	l.CancelTimer(a)
	if len(l.timers) != 1 {
		t.Fatalf("got %d timers, want 1", len(l.timers))
	}
	if l.timers[0] != b.t {
		t.Fatalf("got timer ID %d in the heap, want %d (b)", l.timers[0].id, b.ID())
	}
	l.runDueTimers(20 * time.Millisecond)
	if aRan {
		t.Fatal("a ran")
	}
	if !bRan {
		t.Fatal("b didn't run")
	}
}

// IDs

// ID returns 1, 2, … in creation order for timers on one loop, starts again
// at 1 on another loop, and returns 0 for a nil or zero Timer.
func TestTimerID(t *testing.T) {
	l := newTestLoop(t)
	zeroTimer := &Timer{}
	if zeroTimer.ID() != 0 {
		t.Fatalf("got ID %d, want 0", zeroTimer.ID())
	}
	var nilTimer *Timer
	if nilTimer.ID() != 0 {
		t.Fatalf("got ID %d, want 0", nilTimer.ID())
	}
	tm1 := l.AddTimeout(time.Millisecond, func() {})
	if tm1.ID() != 1 {
		t.Fatalf("got ID %d, want 1", tm1.ID())
	}
	tm2 := l.AddTimeout(time.Millisecond, func() {})
	if tm2.ID() != 2 {
		t.Fatalf("got ID %d, want 2", tm2.ID())
	}
	l2 := newTestLoop(t)
	tm3 := l2.AddTimeout(time.Millisecond, func() {})
	if tm3.ID() != 1 {
		t.Fatalf("got ID %d, want 1", tm3.ID())
	}
}

// Per-loop state

// Two loops running on two goroutines don't share timer counters
// (run with -race).
func TestLoopsRunConcurrently(t *testing.T) {
	l1 := newTestLoop(t)
	l1.now = func() time.Duration {
		return 0
	}
	l2 := newTestLoop(t)
	l2.now = func() time.Duration {
		return 0
	}
	add := func(l *Loop, event int, timeout time.Duration, events *[]int) {
		l.AddTimeout(timeout, func() {
			*events = append(*events, event)
		})
	}
	l1Events := make([]int, 0)
	l2Events := make([]int, 0)
	var wg sync.WaitGroup
	wg.Go(func() {
		add(l1, 1, time.Millisecond, &l1Events)
		add(l1, 2, time.Millisecond, &l1Events)
		add(l1, 3, time.Millisecond, &l1Events)
		l1.runDueTimers(1 * time.Millisecond)
	})
	wg.Go(func() {
		add(l2, 4, time.Millisecond, &l2Events)
		add(l2, 5, time.Millisecond, &l2Events)
		add(l2, 6, time.Millisecond, &l2Events)
		l2.runDueTimers(1 * time.Millisecond)
	})
	wg.Wait()
	if !slices.Equal(l1Events, []int{1, 2, 3}) {
		t.Fatalf("got l1Events %v, want [1 2 3]", l1Events)
	}
	if !slices.Equal(l2Events, []int{4, 5, 6}) {
		t.Fatalf("got l2Events %v, want [4 5 6]", l2Events)
	}
}

// Nil callbacks

// AddTimeout and AddInterval panic right away on a nil callback, at the
// caller's line, instead of later when the timer fires. Nothing is added to
// the heap and no ID is used up.
func TestAddTimerPanicsOnNilCallback(t *testing.T) {
	tests := []struct {
		name string
		add  func(l *Loop) *Timer
	}{
		{"timeout", func(l *Loop) *Timer { return l.AddTimeout(time.Millisecond, nil) }},
		{"interval", func(l *Loop) *Timer { return l.AddInterval(time.Millisecond, nil) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newTestLoop(t)
			l.now = func() time.Duration { return 0 }
			if r := testutil.RecoverPanic(func() { tt.add(l) }); r != panicNilCallback {
				t.Fatalf("got panic %v, want %v", r, panicNilCallback)
			}
			if len(l.timers) != 0 {
				t.Fatalf("got %d timers, want 0", len(l.timers))
			}
			h := l.AddTimeout(time.Millisecond, func() {})
			if h.ID() != 1 {
				t.Fatalf("got ID %d, want 1", h.ID())
			}
		})
	}
}

// AddTimeout and AddInterval panic on a closed loop instead of adding a timer
// that can never fire. Nothing is added to the heap.
func TestAddTimerAfterClosePanics(t *testing.T) {
	l := newTestLoop(t)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if r := testutil.RecoverPanic(func() {
		l.AddTimeout(time.Millisecond, func() {})
	}); r != panicLoopClosed {
		t.Fatalf("got panic %v, want %v", r, panicLoopClosed)
	}
	if r := testutil.RecoverPanic(func() {
		l.AddInterval(time.Millisecond, func() {})
	}); r != panicLoopClosed {
		t.Fatalf("got panic %v, want %v", r, panicLoopClosed)
	}
	if len(l.timers) != 0 {
		t.Fatalf("len(l.timers) = %d, want 0", len(l.timers))
	}
}

// CancelTimer on a closed loop is a no-op: it must not panic, and cancelling
// a timer that was added before Close must not fail either.
func TestCancelTimerAfterCloseIsNoOp(t *testing.T) {
	l := newTestLoop(t)
	tmr := l.AddTimeout(time.Millisecond, func() {})
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if r := testutil.RecoverPanic(func() {
		l.CancelTimer(tmr)
	}); r != nil {
		t.Fatalf("got panic %v, want nil", r)
	}
}
