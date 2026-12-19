package bindings

import (
	"errors"
	"fmt"

	"github.com/dop251/goja"
	"github.com/zain-saqer/tinynode/internal/eventloop"
)

// ErrStopped is returned by Run when Stop ended it.
var ErrStopped = errors.New("runtime stopped")

// Runtime is a JavaScript VM bound to an event loop. All JS runs on the
// loop's goroutine.
type Runtime struct {
	vm     *goja.Runtime
	loop   *eventloop.Loop
	err    error
	timers map[int64]*eventloop.Timer
}

// NewRuntime returns a Runtime that runs on loop, with the global functions
// (timers) installed.
func NewRuntime(loop *eventloop.Loop) (*Runtime, error) {
	r := &Runtime{
		vm:     goja.New(),
		loop:   loop,
		timers: make(map[int64]*eventloop.Timer),
	}
	if err := r.bindTimers(); err != nil {
		return nil, fmt.Errorf("bind timers: %w", err)
	}
	return r, nil
}

// Run runs source on the loop, then runs the loop until it has no more work.
// The first uncaught JS exception stops the loop and is returned. If Stop
// ended the run first, Run returns ErrStopped. A Runtime can be run only once.
func (rt *Runtime) Run(source string) error {
	fn := func() {
		_, err := rt.vm.RunString(source)
		if err != nil {
			rt.err = err
			rt.loop.Stop()
		}
	}
	rt.loop.Queue(fn)
	if err := rt.loop.Run(); err != nil {
		return err
	}
	return rt.err
}

// Stop stops Run, which then returns ErrStopped unless a JS exception ended it
// first. It is safe to call from any goroutine. It returns an error if the
// loop is closed.
func (rt *Runtime) Stop() error {
	return rt.loop.Post(func() {
		if rt.err == nil {
			rt.err = ErrStopped
		}
		rt.loop.Stop()
	})
}

// callJS calls fn from the loop. Every async callback into JS goes through it.
// An uncaught exception is saved for Run to return and stops the loop. After
// that, callJS does nothing: as in Node, no later callback runs after a fatal
// error, even though the loop only stops at the end of its current iteration.
//
// Unlike Node, microtasks queued before the exception still run: goja drains
// its job queue when fn returns, even if fn threw, and that happens before
// callJS sees the error.
func (rt *Runtime) callJS(fn goja.Callable, this goja.Value, args []goja.Value) {
	if rt.err != nil {
		return
	}
	if _, err := fn(this, args...); err != nil {
		rt.err = err
		rt.loop.Stop()
	}
}
