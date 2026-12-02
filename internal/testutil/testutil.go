// Package testutil has helpers shared by the tests of several packages.
//
// It must not import eventloop or tcp: eventloop's tests are in package
// eventloop, and an internal test cannot import a package that imports the
// package under test (that is an import cycle). Helpers take functions
// instead, such as loop.Run.
package testutil

import (
	"testing"
	"time"
)

// RunWithTimeout calls run, a loop's Run, on a new goroutine and returns its
// error. If run does not return within 2s, RunWithTimeout calls stop, which
// must make run return (for example by posting the loop's Stop), and fails the
// test. It waits for run to return before failing, so cleanup does not close
// the loop while run still uses it.
func RunWithTimeout(t testing.TB, run func() error, stop func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- run()
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
	}
	if err := stop(); err != nil {
		t.Fatalf("Run did not return within 2s, and stopping it failed: %v", err)
	}
	select {
	case err := <-done:
		t.Fatalf("Run did not return within 2s (then returned %v after Stop)", err)
	case <-time.After(time.Second):
		t.Fatal("Run did not return after Stop; a callback is blocked")
	}
	return nil
}

// RecoverPanic calls f and returns the value it panicked with, or nil if it
// did not panic.
func RecoverPanic(f func()) (r any) {
	defer func() { r = recover() }()
	f()
	return nil
}
