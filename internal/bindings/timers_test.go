package bindings

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/dop251/goja"
	"github.com/zain-saqer/tinynode/internal/eventloop"
	"github.com/zain-saqer/tinynode/internal/testutil"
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

func newTestRuntime(t *testing.T) *Runtime {
	t.Helper()
	rt, err := NewRuntime(newTestLoop(t))
	if err != nil {
		t.Fatal(err)
	}
	return rt
}

func runWithTimeout(t *testing.T, rt *Runtime, src string) error {
	t.Helper()
	return testutil.RunWithTimeout(t, func() error { return rt.Run(src) }, rt.Stop)
}

// mustGetInt returns the global JS variable name as an integer. It fails the
// test if the variable is not defined, so a script that never declared it
// (or threw before declaring it) doesn't look like a count of 0.
func mustGetInt(t *testing.T, rt *Runtime, name string) int64 {
	t.Helper()
	v := rt.vm.Get(name)
	if v == nil {
		t.Fatalf("%s is not defined", name)
	}
	return v.ToInteger()
}

func mustReadFile(t *testing.T, path string) string {
	t.Helper()
	script, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(script)
}

// NewRuntime

func TestNewRuntime_BindsTimers(t *testing.T) {
	for _, name := range []string{"setTimeout", "clearTimeout", "setInterval", "clearInterval"} {
		t.Run(name, func(t *testing.T) {
			rt := newTestRuntime(t)
			value, err := rt.vm.RunString(fmt.Sprintf("typeof %s", name))
			if err != nil {
				t.Fatal(err)
			}
			if got, want := value.String(), "function"; got != want {
				t.Errorf("typeof %s = %q, want %q", name, got, want)
			}
		})
	}
}

// Scheduling

func TestSetTimeout_RunsCallbackOnce(t *testing.T) {
	// The callback runs exactly once, and only after the loop runs
	rt := newTestRuntime(t)
	runs := 0
	cb := func() {
		runs++
	}
	if err := rt.vm.Set("cb", cb); err != nil {
		t.Fatal(err)
	}
	if err := rt.vm.Set("runCount", func() int { return runs }); err != nil {
		t.Fatal(err)
	}
	script := `setTimeout(cb, 0); if (runCount() !== 0) throw new Error("ran during script")`
	if err := runWithTimeout(t, rt, script); err != nil {
		t.Fatal(err)
	}
	if runs != 1 {
		t.Fatalf("runs = %d after Run, want 1", runs)
	}
	if len(rt.timers) != 0 {
		t.Fatalf("len(rt.timers) = %d after Run, want 0", len(rt.timers))
	}
}

func TestSetTimeout_ReturnsDistinctIDs(t *testing.T) {
	// Each call returns a number, and no two calls return the same number, also
	// when setTimeout and setInterval calls are mixed (they share one ID space).
	rt := newTestRuntime(t)
	script := `
let ids = new Set()
for (let i = 0; i < 100; i++) {
    let id
    if (i % 2 === 0) {
        id = setTimeout(() => {}, 0)
    } else {
        id = setInterval(() => {}, 0)
    }
    if (typeof id !== "number") {
        throw new Error("id " + id + " was not a number")
    }
    if (!Number.isInteger(id) || id < 1) {
        throw new Error("id " + id + " was not a positive integer")
    }
    if (ids.has(id)) {
        throw new Error("id " + id + " was created twice")
    }
    ids.add(id)
}
// IDs are not reused after a clear.
for (const id of [...ids].slice(0, 10)) {
    clearTimeout(id)
}
for (let i = 0; i < 10; i++) {
    const id = setTimeout(() => {}, 0)
    if (ids.has(id)) {
        throw new Error("id " + id + " was reused after clearTimeout")
    }
}
`
	// RunString, not Run: IDs are assigned when a timer is scheduled, so the
	// loop doesn't need to run, and Run would never return because the
	// intervals are never cleared. loop.Close in cleanup cancels them.
	//
	// This breaks the rule that all JS runs on the loop's goroutine: the
	// script runs on the test goroutine. That is safe only because Run is
	// never called, so no other goroutine touches the loop or the VM. Don't
	// copy this pattern into a test that also runs the loop.
	if _, err := rt.vm.RunString(script); err != nil {
		t.Fatal(err)
	}
}

func TestSetTimeout_RunsInDelayOrder(t *testing.T) {
	// setTimeout(b, 20) then setTimeout(a, 10): a runs before b.
	var events []string
	rt := newTestRuntime(t)
	record := func(name string) {
		events = append(events, name)
	}
	if err := rt.vm.Set("record", record); err != nil {
		t.Fatal(err)
	}
	script := `setTimeout(() => record("b"), 20); setTimeout(() => record("a"), 10);`
	if err := runWithTimeout(t, rt, script); err != nil {
		t.Fatal(err)
	}
	want := []string{"a", "b"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestSetTimeout_SameDelayRunsInInsertionOrder(t *testing.T) {
	// Several timers with the same delay run in the order they were added.
	//
	// This checks the JS-level behavior, not timerHeap's tie-breaker on
	// schedule: Loop.Now reads the live clock, so each timer usually gets a
	// slightly later runAt and the heap orders them by runAt alone. Usually,
	// not always: on Apple Silicon the monotonic clock ticks at 24 MHz (about
	// 42ns), so two timers added in a row can get the same runAt, and then the
	// tie-breaker decides. The tie-breaker is tested in eventloop with a fake
	// clock. 20 timers rather than 3, so a broken Less or Swap is more likely
	// to show.
	const n = 20
	var events []string
	rt := newTestRuntime(t)
	record := func(name string) {
		events = append(events, name)
	}
	if err := rt.vm.Set("record", record); err != nil {
		t.Fatal(err)
	}
	script := fmt.Sprintf(`
for (let i = 0; i < %d; i++) {
    setTimeout(() => record(String(i)), 10)
}
`, n)
	if err := runWithTimeout(t, rt, script); err != nil {
		t.Fatal(err)
	}
	var want []string
	for i := range n {
		want = append(want, strconv.Itoa(i))
	}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestSetTimeout_NestedFromCallback(t *testing.T) {
	// A callback that calls setTimeout schedules another timer that also runs
	// before Run returns.
	rt := newTestRuntime(t)
	runs := 0
	cb := func() { runs++ }
	if err := rt.vm.Set("cb", cb); err != nil {
		t.Fatal(err)
	}
	script := `
setTimeout(() => {
    setTimeout(cb, 0)
}, 0)
`
	if err := runWithTimeout(t, rt, script); err != nil {
		t.Fatal(err)
	}
	if runs != 1 {
		t.Fatalf("runs = %d after Run, want 1", runs)
	}
}

func TestSetTimeout_NestedChain(t *testing.T) {
	// A callback that reschedules itself keeps the loop alive through several
	// rounds of new work, not just one.
	rt := newTestRuntime(t)
	script := `
var runs = 0
function tick() {
    runs++
    if (runs < 5) {
        setTimeout(tick, 0)
    }
}
setTimeout(tick, 0)
`
	if err := runWithTimeout(t, rt, script); err != nil {
		t.Fatal(err)
	}
	if got, want := mustGetInt(t, rt, "runs"), int64(5); got != want {
		t.Errorf("runs = %d, want %d", got, want)
	}
}

func TestSetTimeout_AddedDuringCallbackRunsAfterDueTimers(t *testing.T) {
	// A and C are both due when the loop checks timers. A schedules B with
	// delay 0, then blocks long enough that B is due too before C runs. As in
	// Node, B still runs after C: a timer added from a callback never jumps
	// ahead of timers that were already due.
	//
	// This holds because B's runAt is at least the time A scheduled it, which
	// is later than C's runAt (C was already due), and the heap orders by
	// runAt. So the test catches broken ordering, such as running new timers
	// first. It does not test the 1ms minimum or that runDueTimers collects
	// due timers before running them: from JS, B runs after C either way.
	//
	// The first timer blocks for 15ms so that A and C are due in the same
	// check, as in TestTimers_NoCallbacksAfterUncaughtException.
	var events []string
	rt := newTestRuntime(t)
	record := func(name string) {
		events = append(events, name)
	}
	if err := rt.vm.Set("record", record); err != nil {
		t.Fatal(err)
	}
	script := `
function block(ms) {
    const end = Date.now() + ms
    while (Date.now() < end) {}
}
setTimeout(() => block(15), 1)
setTimeout(() => {
    record("A")
    setTimeout(() => record("B"), 0)
    block(3)
}, 5)
setTimeout(() => record("C"), 5)
`
	if err := runWithTimeout(t, rt, script); err != nil {
		t.Fatal(err)
	}
	want := []string{"A", "C", "B"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestSetTimeout_MicrotasksRunAfterEachCallback(t *testing.T) {
	// Two timers with the same delay. The first does
	// Promise.resolve().then(...). The .then callback runs before the second
	// timer's callback.
	var events []string
	rt := newTestRuntime(t)
	record := func(name string) {
		events = append(events, name)
	}
	if err := rt.vm.Set("record", record); err != nil {
		t.Fatal(err)
	}
	script := `
setTimeout(() => {
    const end = Date.now() + 15
    while (Date.now() < end) {}
}, 1)
setTimeout(() => {
    record("A")
    Promise.resolve().then(() => record("B1")).then(() => record("B2"))
}, 10)
setTimeout(() => record("C"), 10)
`
	if err := runWithTimeout(t, rt, script); err != nil {
		t.Fatal(err)
	}
	want := []string{"A", "B1", "B2", "C"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

// setInterval

func TestSetInterval_RepeatsUntilCleared(t *testing.T) {
	// The callback counts its runs and calls clearInterval on the 3rd. Run
	// returns (nothing keeps the loop alive) and the count is exactly 3.
	rt := newTestRuntime(t)
	script := `
let runs = 0
let interval = setInterval(() => {
    runs++
    if (runs === 3) {
        clearInterval(interval)
    }
}, 1)
`
	if err := runWithTimeout(t, rt, script); err != nil {
		t.Fatal(err)
	}
	if got, want := mustGetInt(t, rt, "runs"), int64(3); got != want {
		t.Fatalf("runs = %d, want %d", got, want)
	}
	if len(rt.timers) != 0 {
		t.Fatalf("len(rt.timers) = %d after Run, want 0", len(rt.timers))
	}
}

func TestSetInterval_PassesArgumentsEveryTick(t *testing.T) {
	// setInterval(fn, 1, "a", 2) calls fn("a", 2) on every tick, not only the
	// first. Clear it after a few ticks.
	rt := newTestRuntime(t)
	script := mustReadFile(t, "testdata/setinterval_passes_arguments_every_tick.js")
	if err := runWithTimeout(t, rt, script); err != nil {
		t.Fatal(err)
	}
	if got, want := mustGetInt(t, rt, "runs"), int64(10); got != want {
		t.Fatalf("runs = %d, want %d", got, want)
	}
}

// Arguments and delay (setTimeout and setInterval)

func TestTimers_NoDelayArgument(t *testing.T) {
	// Table over setTimeout and setInterval: fn(cb) with no second argument does
	// not crash, and cb runs. The interval case clears itself in cb.
	tests := []struct {
		name   string
		script string
	}{
		{
			name:   "setTimeout",
			script: `let runs = 0; setTimeout(() => runs++);`,
		},
		{
			name:   "setInterval",
			script: `let runs = 0; let interval = setInterval(() => {runs++; clearInterval(interval);});`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rt := newTestRuntime(t)
			if err := runWithTimeout(t, rt, tt.script); err != nil {
				t.Fatal(err)
			}
			if got, want := mustGetInt(t, rt, "runs"), int64(1); got != want {
				t.Fatalf("runs = %d, want %d", got, want)
			}
		})
	}
}

func TestValueToDuration(t *testing.T) {
	// valueToDuration applies Node's rule for timer delays: coerce with
	// ToNumber, truncate to whole milliseconds, and use 1ms for NaN, values
	// below 1 and values above 2^31-1. It must never overflow time.Duration.
	vm := goja.New()
	tests := []struct {
		name  string
		value goja.Value
		want  time.Duration
	}{
		{name: "0", value: vm.ToValue(0), want: time.Millisecond},
		{name: "-5", value: vm.ToValue(-5), want: time.Millisecond},
		{name: "1 (smallest valid)", value: vm.ToValue(1), want: time.Millisecond},
		{name: "1.7", value: vm.ToValue(1.7), want: time.Millisecond},
		{name: "10.9 (truncated)", value: vm.ToValue(10.9), want: 10 * time.Millisecond},
		{name: "2**31-1 (largest valid)", value: vm.ToValue(1<<31 - 1), want: (1<<31 - 1) * time.Millisecond},
		{name: "2**31", value: vm.ToValue(1 << 31), want: time.Millisecond},
		{name: "Infinity", value: goja.PositiveInf(), want: time.Millisecond},
		{name: "-Infinity", value: goja.NegativeInf(), want: time.Millisecond},
		{name: "NaN", value: goja.NaN(), want: time.Millisecond},
		{name: "string 10", value: vm.ToValue("10"), want: 10 * time.Millisecond},
		{name: "string abc", value: vm.ToValue("abc"), want: time.Millisecond},
		{name: "{}", value: vm.NewObject(), want: time.Millisecond},
		{name: "undefined", value: goja.Undefined(), want: time.Millisecond},
		{name: "null", value: goja.Null(), want: time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := valueToDuration(tt.value); got != tt.want {
				t.Errorf("valueToDuration(%v) = %v, want %v", tt.value, got, tt.want)
			}
		})
	}
}

func TestSetTimeout_PassesExtraArguments(t *testing.T) {
	// setTimeout(cb, delay, ...args) calls cb(...args): exactly those
	// arguments, none when there are none, and the same objects (not copies).
	// setInterval is covered by TestSetInterval_PassesArgumentsEveryTick.
	for _, name := range []string{"two_args", "no_args", "same_object"} {
		t.Run(name, func(t *testing.T) {
			script := mustReadFile(t, fmt.Sprintf("testdata/settimeout_passes_extra_arguments_%s.js", name))
			rt := newTestRuntime(t)
			if err := runWithTimeout(t, rt, script); err != nil {
				t.Fatal(err)
			}
			if got, want := mustGetInt(t, rt, "runs"), int64(1); got != want {
				t.Fatalf("runs = %d, want %d", got, want)
			}
		})
	}
}

func TestTimers_ExtraArgumentsSurviveLaterCalls(t *testing.T) {
	// Schedule setTimeout(cb, 1, "a", 2), then call other JS functions with
	// different arguments before the loop runs. cb must still get ("a", 2).
	script := mustReadFile(t, "testdata/settimeout_extra_arguments_survive_later_calls.js")
	rt := newTestRuntime(t)
	if err := runWithTimeout(t, rt, script); err != nil {
		t.Fatal(err)
	}
	if got, want := mustGetInt(t, rt, "runs"), int64(1); got != want {
		t.Fatalf("runs = %d, want %d", got, want)
	}
}

func TestTimers_NonFunctionThrowsTypeError(t *testing.T) {
	// Table over setTimeout and setInterval, with non-function callbacks: each
	// throws a TypeError that JS can catch with try/catch, and no timer is
	// scheduled (Run returns instead of timing out on an interval).
	fns := []string{"setTimeout", "setInterval"}
	cbs := []string{"undefined", "null", "1", `"code"`, "{}"}
	for _, fn := range fns {
		for _, cb := range cbs {
			t.Run(fmt.Sprintf("%s(%s)", fn, cb), func(t *testing.T) {
				script := fmt.Sprintf(`
let result = "no throw"
try {
    %s(%s)
} catch (e) {
    result = e instanceof TypeError ? "TypeError" : String(e)
}
`, fn, cb)
				rt := newTestRuntime(t)
				if err := runWithTimeout(t, rt, script); err != nil {
					t.Fatal(err)
				}
				result := rt.vm.Get("result")
				if result == nil {
					t.Fatal("result is not defined")
				}
				if got, want := result.String(), "TypeError"; got != want {
					t.Errorf("result = %q, want %q", got, want)
				}
			})
		}
	}
}

// Clearing

func TestTimers_ClearPreventsCallback(t *testing.T) {
	// A timer cleared before the loop runs never runs its callback, and is
	// removed from rt.timers. As in Node, the ID may also be passed as a
	// string.
	setTimeoutScript := `
let runs = 0
let timeout = setTimeout(() => {
    runs++
}, 1)
clearTimeout(timeout)
`
	setIntervalScript := `
let runs = 0
let interval = setInterval(() => {
    runs++
}, 1)
clearInterval(interval)
`
	tests := []struct {
		name   string
		script string
	}{
		{"setTimeout", setTimeoutScript},
		{"setInterval", setIntervalScript},
		{"setTimeout string ID", `let runs = 0; let id = setTimeout(() => runs++, 1); clearTimeout(String(id))`},
		{"setInterval string ID", `let runs = 0; let id = setInterval(() => runs++, 1); clearInterval(String(id))`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rt := newTestRuntime(t)
			if err := runWithTimeout(t, rt, tt.script); err != nil {
				t.Fatal(err)
			}
			if got, want := mustGetInt(t, rt, "runs"), int64(0); got != want {
				t.Fatalf("runs = %d, want %d", got, want)
			}
			if n := len(rt.timers); n != 0 {
				t.Errorf("len(rt.timers) = %d after clear, want 0", n)
			}
		})
	}
}

func TestTimers_ClearFromAnotherCallback(t *testing.T) {
	// Timers a (1ms) and b (20ms). a clears b. b never runs, and is removed
	// from rt.timers. The sameBatch case clears b after runDueTimers has
	// already collected it, so only the canceled check stops it.
	setTimeoutScript := `
let runs = 0
let timeoutB = setTimeout(() => {
    runs++
}, 20)
setTimeout(() => {
    clearTimeout(timeoutB)
}, 1)
`
	setIntervalScript := `
let runs = 0
let intervalB = setInterval(() => {
    runs++
}, 20)
setTimeout(() => {
    clearInterval(intervalB)
}, 1)
`
	// The first timer blocks for 15ms, so when the loop next checks timers,
	// a and b are both due and runDueTimers collects them in one batch.
	sameBatchScript := `
let runs = 0
setTimeout(() => {
    const end = Date.now() + 15
    while (Date.now() < end) {}
}, 1)
setTimeout(() => {
    clearTimeout(timeoutB)
}, 5)
let timeoutB = setTimeout(() => {
    runs++
}, 5)
`
	// The interval ticks before another timer clears it. Regression test:
	// interval IDs must stay in rt.timers after a tick, or a later
	// clearInterval can't find them and the loop never ends. runs counts ticks
	// after the clear, so it must stay 0 like in the other cases.
	afterFirstTickScript := `
let runs = 0
let ticks = 0
let cleared = false
let intervalB = setInterval(() => {
    if (cleared) {
        runs++
    } else {
        ticks++
    }
}, 1)
setTimeout(() => {
    if (ticks === 0) {
        throw new Error("interval did not tick before the clear")
    }
    clearInterval(intervalB)
    cleared = true
}, 20)
`
	tests := []struct {
		name   string
		script string
	}{
		{"setTimeout", setTimeoutScript},
		{"setInterval", setIntervalScript},
		{"sameBatch", sameBatchScript},
		{"setIntervalAfterFirstTick", afterFirstTickScript},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rt := newTestRuntime(t)
			if err := runWithTimeout(t, rt, tt.script); err != nil {
				t.Fatal(err)
			}
			if got, want := mustGetInt(t, rt, "runs"), int64(0); got != want {
				t.Fatalf("runs = %d, want %d", got, want)
			}
			if n := len(rt.timers); n != 0 {
				t.Errorf("len(rt.timers) = %d after clear, want 0", n)
			}
		})
	}
}

func TestTimers_ClearIgnoresUnknownIDs(t *testing.T) {
	// clearTimeout and clearInterval with an ID that isn't a live timer
	// (unknown, missing, undefined, null, already fired or cleared, or a value
	// that only coerces to a live ID) don't throw, return undefined, and don't
	// cancel any other timer.
	const prelude = `
let ran = false
setTimeout(() => { ran = true }, 30)
function check(r) {
    if (r !== undefined) {
        throw new Error("returned " + r + ", want undefined")
    }
}
`
	type testCase struct {
		name   string
		script string
	}
	tests := []testCase{
		{name: `clearTimeout(12345)`, script: `check(clearTimeout(12345))`},
		{name: `clearTimeout()`, script: `check(clearTimeout())`},
		{name: `clearTimeout(undefined)`, script: `check(clearTimeout(undefined))`},
		{name: `clearTimeout(null)`, script: `check(clearTimeout(null))`},
		{name: `clearTimeout(fired id)`, script: `let id = setTimeout(() => {}, 1); setTimeout(() => check(clearTimeout(id)), 20)`},
		{name: `clearInterval(12345)`, script: `check(clearInterval(12345))`},
		{name: `clearInterval()`, script: `check(clearInterval())`},
		{name: `clearInterval(undefined)`, script: `check(clearInterval(undefined))`},
		{name: `clearInterval(null)`, script: `check(clearInterval(null))`},
		{name: `clearInterval(cleared id)`, script: `let id = setInterval(() => clearInterval(id), 1); setTimeout(() => check(clearInterval(id)), 20)`},
	}
	// Values that ToInteger would turn into 1, the prelude timer's ID. As in
	// Node, only a number or a canonical integer string is looked up, so each
	// of these must be ignored.
	coercibleToOne := []string{
		`true`,
		`1.5`,
		`1n`,
		`({ valueOf() { return 1 } })`,
		`"1.5"`,
		`"01"`,
		`" 1"`,
		`"+1"`,
		`"0x1"`,
		`new Number(1)`,
	}
	for _, fn := range []string{"clearTimeout", "clearInterval"} {
		for _, v := range coercibleToOne {
			call := fmt.Sprintf("%s(%s)", fn, v)
			tests = append(tests, testCase{name: call, script: fmt.Sprintf("check(%s)", call)})
		}
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rt := newTestRuntime(t)
			if err := runWithTimeout(t, rt, prelude+tt.script); err != nil {
				t.Fatalf("Run = %v, want nil", err)
			}
			ran := rt.vm.Get("ran")
			if ran == nil {
				t.Fatal("ran is not defined")
			}
			if !ran.ToBoolean() {
				t.Error("the other timer did not run; the clear canceled it")
			}
		})
	}
}

func TestTimers_ClearInterchangeable(t *testing.T) {
	// As in Node, clearTimeout stops an interval and clearInterval stops a
	// timeout.
	tests := []struct {
		name   string
		script string
	}{
		{
			name:   "clearTimeout stops an interval",
			script: `let runs = 0; let id = setInterval(() => runs++, 1); clearTimeout(id)`,
		},
		{
			name:   "clearInterval stops a timeout",
			script: `let runs = 0; let id = setTimeout(() => runs++, 1); clearInterval(id)`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rt := newTestRuntime(t)
			if err := runWithTimeout(t, rt, tt.script); err != nil {
				t.Fatal(err)
			}
			if got, want := mustGetInt(t, rt, "runs"), int64(0); got != want {
				t.Fatalf("runs = %d, want %d", got, want)
			}
			if n := len(rt.timers); n != 0 {
				t.Errorf("len(rt.timers) = %d after clear, want 0", n)
			}
		})
	}
}

// Uncaught exceptions

func TestTimers_CallbackThrows(t *testing.T) {
	// A callback throws. Run returns that exception (a *goja.Exception with
	// the thrown message), not ErrStopped, and a timer due later does not run,
	// because the exception stops the loop.
	const later = `let laterRan = false; setTimeout(() => { laterRan = true }, 20);`
	tests := []struct {
		name   string
		script string
	}{
		{
			name:   "setTimeout",
			script: `let runs = 0; setTimeout(() => {runs++; throw new Error("boom") }, 1)`,
		},
		{
			name:   "setInterval",
			script: `let runs = 0;setInterval(() => { runs++; throw new Error("boom") }, 1)`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rt := newTestRuntime(t)
			err := runWithTimeout(t, rt, later+tt.script)
			var e *goja.Exception
			if !errors.As(err, &e) {
				t.Fatalf("Run() = %v, want a *goja.Exception", err)
			}
			if got, want := e.Value().ToObject(rt.vm).Get("message").String(), "boom"; got != want {
				t.Errorf("exception message = %q, want %q", got, want)
			}
			if got, want := mustGetInt(t, rt, "runs"), int64(1); got != want {
				t.Fatalf("runs = %d, want %d", got, want)
			}
			laterRan := rt.vm.Get("laterRan")
			if laterRan == nil {
				t.Fatal("laterRan is not defined")
			}
			if laterRan.ToBoolean() {
				t.Error("timer due after the exception ran; the loop did not stop")
			}
		})
	}
}

func TestTimers_NoCallbacksAfterUncaughtException(t *testing.T) {
	// Two timers due in the same batch both throw. As in Node, only the first
	// runs: after an uncaught exception no more JS runs, and Run returns that
	// exception. The first timer blocks for 15ms so that a and b are both due
	// when runDueTimers next collects timers.
	var events []string
	rt := newTestRuntime(t)
	record := func(name string) {
		events = append(events, name)
	}
	if err := rt.vm.Set("record", record); err != nil {
		t.Fatal(err)
	}
	script := `
setTimeout(() => {
    const end = Date.now() + 15
    while (Date.now() < end) {}
}, 1)
setTimeout(() => {
    record("a")
    throw new Error("boom a")
}, 5)
setTimeout(() => {
    record("b")
    throw new Error("boom b")
}, 5)
`
	err := runWithTimeout(t, rt, script)
	var e *goja.Exception
	if !errors.As(err, &e) {
		t.Fatalf("Run() = %v, want a *goja.Exception", err)
	}
	if got, want := e.Value().ToObject(rt.vm).Get("message").String(), "boom a"; got != want {
		t.Errorf("exception message = %q, want %q", got, want)
	}
	if want := []string{"a"}; !slices.Equal(events, want) {
		t.Errorf("events = %v, want %v", events, want)
	}
}

func TestTimers_MicrotasksQueuedBeforeUncaughtExceptionStillRun(t *testing.T) {
	// A callback queues a microtask and then throws. Unlike Node, where the
	// process exits on an uncaught exception and the microtask never runs,
	// the microtask does run here. The top-level case does the same from the
	// script itself. This is a known, accepted difference.
	//
	// The cause is goja: when the outermost call returns, runWrapped calls
	// leave(), which drains the job queue even if the call threw. That
	// happens inside the call, before callJS sees the error, so callJS's
	// early return can't prevent it. Only uncatchable exceptions (such as
	// vm.Interrupt) take leaveAbrupt(), which drops pending jobs.
	//
	// Where tinynode does stop JS: a timer that the microtask schedules never
	// runs, because callJS refuses to call it once rt.err is set. Run still
	// returns the original exception.
	tests := []struct {
		name   string
		script string
	}{
		{
			name: "timer callback",
			script: `
setTimeout(() => {
    Promise.resolve().then(() => {
        record("micro")
        setTimeout(() => record("timer"), 1)
    })
    throw new Error("boom")
}, 1)
`,
		},
		{
			name: "top-level script",
			script: `
Promise.resolve().then(() => {
    record("micro")
    setTimeout(() => record("timer"), 1)
})
throw new Error("boom")
`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var events []string
			rt := newTestRuntime(t)
			record := func(name string) {
				events = append(events, name)
			}
			if err := rt.vm.Set("record", record); err != nil {
				t.Fatal(err)
			}
			err := runWithTimeout(t, rt, tt.script)
			var e *goja.Exception
			if !errors.As(err, &e) {
				t.Fatalf("Run() = %v, want a *goja.Exception", err)
			}
			if got, want := e.Value().ToObject(rt.vm).Get("message").String(), "boom"; got != want {
				t.Errorf("exception message = %q, want %q", got, want)
			}
			// If "micro" goes missing, goja stopped draining jobs after an
			// exception: tinynode now matches Node, so update this test.
			if want := []string{"micro"}; !slices.Equal(events, want) {
				t.Errorf("events = %v, want %v", events, want)
			}
		})
	}
}

// this

func TestTimers_CallbackThis(t *testing.T) {
	// tinynode calls timer callbacks with this = undefined, as browsers'
	// strict-mode callbacks see it. Node passes its Timeout object instead;
	// tinynode returns number IDs, so it has no such object. In sloppy mode,
	// undefined this becomes globalThis, as in any JS function call.
	tests := []struct {
		name   string
		script string
	}{
		{
			name: "strict",
			script: `
let result
setTimeout(function () { "use strict"; result = this === undefined ? "undefined" : String(this) }, 1)
`,
		},
		{
			name: "sloppy",
			script: `
let result
setTimeout(function () { result = this === globalThis ? "globalThis" : String(this) }, 1)
`,
		},
	}
	want := map[string]string{"strict": "undefined", "sloppy": "globalThis"}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rt := newTestRuntime(t)
			if err := runWithTimeout(t, rt, tt.script); err != nil {
				t.Fatal(err)
			}
			result := rt.vm.Get("result")
			if result == nil {
				t.Fatal("result is not defined")
			}
			if got := result.String(); got != want[tt.name] {
				t.Errorf("this = %q, want %q", got, want[tt.name])
			}
		})
	}
}
