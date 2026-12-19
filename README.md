# tinynode

A small JavaScript runtime in Go, built to learn how Node.js works inside.

The plan: [goja](https://github.com/dop251/goja), a JavaScript engine written in pure Go, runs the JavaScript, and everything else is written from scratch: the event loop, timers, non-blocking TCP sockets, and the bindings that expose them to JavaScript. The loop talks to the kernel directly through `kqueue`.

## Why

I'm building this to learn how the Node.js event loop works and to get better at Go.

## Status

Work in progress. Planned milestones:

- [x] **Event loop with timers:** a loop that runs due timers from a min-heap and exits when no work is left.
- [x] **kqueue poller:** wait in `kevent` until a file descriptor is ready or the next timer is due.
- [x] **Non-blocking TCP:** `socket` / `bind` / `listen` / `accept`, reads, queued writes, half-close (`shutdown`), close.
- [ ] **JavaScript bindings:** `log`, `setTimeout`, `net.createServer`, sockets, with Go errors thrown as JS errors.
- [ ] **CLI:** `tinynode script.js` that behaves like `node` (exit codes, uncaught exceptions).
- [ ] **Tests:** unit tests per package and an end-to-end test script.

## Layout

```
main.go             (planned) reads the script, creates the loop and the goja runtime, runs both
internal/
  eventloop/        the event loop (the libuv part): timers, clock, polling
  tcp/              non-blocking TCP on top of the loop
  bindings/         the JavaScript API, built as goja functions and objects (timers so far)
  testutil/         helpers shared by tests; imports no tinynode package
```

Dependencies should go one way: `main → bindings → tcp → eventloop`.

## Requirements

macOS (for kqueue; Linux with epoll is planned), and Go 1.27+. goja is pure Go, so no cgo is needed.

## Building and testing

```bash
go build ./...
go vet ./... && go test -race ./...
```
