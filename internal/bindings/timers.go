package bindings

import (
	"math"
	"strconv"
	"time"

	"github.com/dop251/goja"
	"github.com/zain-saqer/tinynode/internal/eventloop"
)

// scheduleTimer implements setTimeout (repeat false) and setInterval (repeat
// true): fn(callback, delay, ...args). It returns the timer's ID and throws a
// TypeError if callback is not a function.
func (rt *Runtime) scheduleTimer(call goja.FunctionCall, repeat bool) goja.Value {
	callback, ok := goja.AssertFunction(call.Argument(0))
	if !ok {
		panic(rt.vm.NewTypeError("first argument must be a function"))
	}
	timeoutArg := call.Argument(1)
	var args []goja.Value
	if len(call.Arguments) > 2 {
		args = append(args, call.Arguments[2:]...)
	}
	addTimer := rt.loop.AddTimeout
	if repeat {
		addTimer = rt.loop.AddInterval
	}
	var tmr *eventloop.Timer
	tmr = addTimer(valueToDuration(timeoutArg), func() {
		if !repeat {
			delete(rt.timers, tmr.ID())
		}
		rt.callJS(callback, goja.Undefined(), args)
	})
	rt.timers[tmr.ID()] = tmr
	return rt.vm.ToValue(tmr.ID())
}

// valueToDuration converts a JS delay in milliseconds to a Duration. As in
// Node, NaN, values below 1 and values above 2^31-1 become 1ms.
func valueToDuration(v goja.Value) time.Duration {
	f := v.ToFloat()
	if math.IsNaN(f) || f < 1 || f > 1<<31-1 {
		return time.Millisecond
	}
	return time.Millisecond * time.Duration(f)
}

// clearTimer implements clearTimeout and clearInterval. As in Node, the ID
// must be an integer number or its canonical decimal string ("1", not "01",
// "+1" or "1.0"). Any other value, including wrapper objects such as
// new Number(1), and an ID with no live timer are ignored.
func (rt *Runtime) clearTimer(call goja.FunctionCall) goja.Value {
	arg := call.Argument(0)
	// Checked before Export, which unwraps new Number(1) to int64.
	if _, ok := arg.(*goja.Object); ok {
		return nil
	}
	var id int64
	switch v := arg.Export().(type) {
	case int64:
		id = v
	case string:
		i, err := strconv.ParseInt(v, 10, 64)
		if err != nil || strconv.FormatInt(i, 10) != v {
			return nil
		}
		id = i
	default: // undefined, null, bool, non-integer numbers, BigInt: ignore
		return nil
	}
	tmr, ok := rt.timers[id]
	if !ok {
		return nil
	}
	delete(rt.timers, id)
	rt.loop.CancelTimer(tmr)
	return nil
}

// bindTimers installs setTimeout, setInterval, clearTimeout and clearInterval
// as globals.
func (rt *Runtime) bindTimers() error {
	timeoutFunc := func(call goja.FunctionCall) goja.Value {
		return rt.scheduleTimer(call, false)
	}
	if err := rt.vm.Set("setTimeout", timeoutFunc); err != nil {
		return err
	}
	intervalFunc := func(call goja.FunctionCall) goja.Value {
		return rt.scheduleTimer(call, true)
	}
	if err := rt.vm.Set("setInterval", intervalFunc); err != nil {
		return err
	}
	if err := rt.vm.Set("clearTimeout", rt.clearTimer); err != nil {
		return err
	}
	if err := rt.vm.Set("clearInterval", rt.clearTimer); err != nil {
		return err
	}
	return nil
}
