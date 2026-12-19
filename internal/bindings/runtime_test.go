package bindings

import (
	"errors"
	"testing"

	"github.com/dop251/goja"
)

// Run

func TestRun_ReturnsTopLevelException(t *testing.T) {
	// The top-level script throws after scheduling a timer. Run returns that
	// exception, and the timer never runs: the exception stops the loop
	// before the timer is due.
	rt := newTestRuntime(t)
	script := `
let ran = false
setTimeout(() => { ran = true }, 1)
throw new Error("top")
`
	err := runWithTimeout(t, rt, script)
	var e *goja.Exception
	if !errors.As(err, &e) {
		t.Fatalf("Run() = %v, want a *goja.Exception", err)
	}
	if got, want := e.Value().ToObject(rt.vm).Get("message").String(), "top"; got != want {
		t.Errorf("exception message = %q, want %q", got, want)
	}
	ran := rt.vm.Get("ran")
	if ran == nil {
		t.Fatal("ran is not defined")
	}
	if ran.ToBoolean() {
		t.Error("timer scheduled before the exception ran; the loop did not stop")
	}
}

func TestRun_ReturnsSyntaxError(t *testing.T) {
	// A script that doesn't parse never runs. Run returns the compile error,
	// not nil and not ErrStopped. RunString reports it the way JS would see
	// it: as a *goja.Exception holding a SyntaxError, not as a
	// *goja.CompilerSyntaxError.
	rt := newTestRuntime(t)
	err := runWithTimeout(t, rt, `let ran = true; let = ;`)
	var e *goja.Exception
	if !errors.As(err, &e) {
		t.Fatalf("Run() = %v (%T), want a *goja.Exception", err, err)
	}
	if got, want := e.Value().ToObject(rt.vm).Get("name").String(), "SyntaxError"; got != want {
		t.Errorf("exception name = %q, want %q", got, want)
	}
	if ran := rt.vm.Get("ran"); ran != nil {
		t.Error("part of the script ran; a script with a syntax error must not run at all")
	}
}

// Stop

func TestStop_RunReturnsErrStopped(t *testing.T) {
	// The script starts an interval that never ends, then tells the test it
	// is running. The test calls Stop from another goroutine, and Run returns
	// ErrStopped.
	rt := newTestRuntime(t)
	started := make(chan struct{})
	if err := rt.vm.Set("started", func() { close(started) }); err != nil {
		t.Fatal(err)
	}
	stopErr := make(chan error, 1)
	go func() {
		<-started
		stopErr <- rt.Stop()
	}()
	err := runWithTimeout(t, rt, `setInterval(() => {}, 1); started()`)
	if !errors.Is(err, ErrStopped) {
		t.Fatalf("Run() = %v, want ErrStopped", err)
	}
	if err := <-stopErr; err != nil {
		t.Errorf("Stop() = %v, want nil", err)
	}
}

func TestStop_ExceptionFirstWins(t *testing.T) {
	// A timer callback calls Stop and then throws, in the same callback. The
	// exception ends the run first, because Stop's posted callback only runs
	// later in the iteration. Run returns the exception, not ErrStopped.
	rt := newTestRuntime(t)
	stop := func() {
		if err := rt.Stop(); err != nil {
			panic(rt.vm.NewGoError(err))
		}
	}
	if err := rt.vm.Set("stop", stop); err != nil {
		t.Fatal(err)
	}
	script := `
setTimeout(() => {
    stop()
    throw new Error("boom")
}, 1)
`
	err := runWithTimeout(t, rt, script)
	if errors.Is(err, ErrStopped) {
		t.Fatal("Run() = ErrStopped, want the exception: Stop overwrote it")
	}
	var e *goja.Exception
	if !errors.As(err, &e) {
		t.Fatalf("Run() = %v, want a *goja.Exception", err)
	}
	if got, want := e.Value().ToObject(rt.vm).Get("message").String(), "boom"; got != want {
		t.Errorf("exception message = %q, want %q", got, want)
	}
}
