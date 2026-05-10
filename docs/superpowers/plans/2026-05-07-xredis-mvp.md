# xredis MVP Implementation Plan

> **For agentic workers:** REQUIRED: Use superpowers:subagent-driven-development (if subagents available) or superpowers:executing-plans to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a runnable Go Redis-compatible MVP that supports RESP2 over TCP, in-memory string storage, key expiration, and `PING`, `GET`, `SET`, `DEL`, `EXISTS`, `EXPIRE`, `TTL`.

**Architecture:** Implement small internal packages with one-directional flow: `server` reads RESP requests, `command` validates and dispatches, `store` owns in-memory data and TTL behavior, and `resp` owns wire format parsing/encoding. Keep persistence, replication, and cluster out of the MVP.

**Tech Stack:** Go 1.24, standard library only, `testing`, `net`, `bufio`, `sync`, `time`.

---

## File Structure

- Create `internal/store/value.go`: internal value representation and expiration helpers.
- Create `internal/store/store.go`: thread-safe store API for `Get`, `Set`, `Del`, `Exists`, `Expire`, `TTL`, cleanup, and cleanup stop behavior.
- Create `internal/store/store_test.go`: unit tests for key-value and TTL semantics.
- Create `internal/resp/types.go`: RESP value types and constructors.
- Create `internal/resp/reader.go`: RESP2 request array parser.
- Create `internal/resp/writer.go`: RESP2 response encoder.
- Create `internal/resp/resp_test.go`: parser and encoder unit tests.
- Create `internal/command/dispatcher.go`: command registry and dispatch entry point.
- Create `internal/command/commands.go`: MVP command handlers.
- Create `internal/command/dispatcher_test.go`: command behavior and error tests.
- Create `internal/server/server.go`: listener lifecycle, address exposure, shutdown.
- Create `internal/server/connection.go`: per-client RESP read/dispatch/write loop.
- Create `internal/server/server_test.go`: TCP-level behavior using random local port.
- Modify `internal/config/config.go`: add address formatting and optional flag parsing only if needed by `main`.
- Modify `cmd/xredis-server/main.go`: wire config, store, dispatcher, and server.
- Modify `README.md`: add run and manual `redis-cli` verification commands.
- Create `tests/integration/xredis_test.go`: required end-to-end integration test for the MVP command flow.

## Testing Conventions

- Unit tests that exercise public APIs from outside the package should use external test packages such as `package store_test`, `package resp_test`, and `package command_test`.
- Internal implementation details can be tested with same-package tests only when needed.
- RESP error strings are fixed for TDD assertions:
  - Unknown command: `ERR unknown command`
  - Wrong arity: `ERR wrong number of arguments`
  - Invalid integer: `ERR value is not an integer or out of range`
  - Protocol error: `ERR protocol error`
- `PING message` returns a RESP bulk string containing `message`.
- `SET key value EX 1` is outside the MVP and must return `ERR wrong number of arguments`.
- Key and value bytes must remain binary-safe. Only command names are normalized.

## Chunk 1: In-Memory Store

### Task 1: Store Values And Basic Operations

**Files:**
- Create: `internal/store/value.go`
- Create: `internal/store/store.go`
- Create: `internal/store/store_test.go`

- [ ] **Step 1: Write failing tests for set/get/delete/exists**

```go
package store_test

import (
	"testing"

	"xredis/internal/store"
)

func TestStoreSetGetDelExists(t *testing.T) {
	s := store.New()
	s.Set([]byte("hello"), []byte("world"))

	got, ok := s.Get([]byte("hello"))
	if !ok {
		t.Fatal("expected key to exist")
	}
	if string(got) != "world" {
		t.Fatalf("expected world, got %q", got)
	}

	if n := s.Exists([]byte("hello"), []byte("missing")); n != 1 {
		t.Fatalf("expected 1 existing key, got %d", n)
	}
	if n := s.Del([]byte("hello"), []byte("missing")); n != 1 {
		t.Fatalf("expected 1 deleted key, got %d", n)
	}
	if _, ok := s.Get([]byte("hello")); ok {
		t.Fatal("expected key to be deleted")
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/store -run TestStoreSetGetDelExists -v`

Expected: FAIL because `store.New` and methods are not implemented.

- [ ] **Step 3: Implement minimal store**

Implement:

```go
type Store struct {
	mu   sync.RWMutex
	data map[string]Value
}

func New() *Store
func (s *Store) Set(key, value []byte)
func (s *Store) Get(key []byte) ([]byte, bool)
func (s *Store) Del(keys ...[]byte) int
func (s *Store) Exists(keys ...[]byte) int
```

Copy input values on write and output values on read so callers cannot mutate store state.

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/store -run TestStoreSetGetDelExists -v`

Expected: PASS.

### Task 2: Expiration And TTL

**Files:**
- Modify: `internal/store/value.go`
- Modify: `internal/store/store.go`
- Modify: `internal/store/store_test.go`

- [ ] **Step 1: Write failing tests for expire and ttl**

Cover:

- Missing key returns `false` or `0` for expire and `-2` for ttl.
- Key without expiration returns `-1`.
- Positive expiration returns `1` and a non-negative TTL.
- Zero or negative expiration deletes an existing key.
- Expired keys behave as missing for `Get`, `Del`, `Exists`, `Expire`, and `TTL`.
- `Del` on an expired key returns `0`.
- `Expire` on an expired key returns `false`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/store -run 'TestStore(Expire|TTL)' -v`

Expected: FAIL because expiration is not implemented.

- [ ] **Step 3: Implement expiration**

Implement:

```go
func (s *Store) Expire(key []byte, ttl time.Duration) bool
func (s *Store) TTL(key []byte) int64
func (s *Store) DeleteExpired() int
func (s *Store) StartCleanup(interval time.Duration) func()
```

Use lazy expiration inside `Get`, `Del`, `Exists`, `Expire`, and `TTL`. Return `-2` for missing or expired keys, `-1` for keys without expiration, and floor remaining duration to seconds.

`StartCleanup` owns the periodic cleanup goroutine and returns an idempotent stop function. Tests must call the stop function and verify it returns without leaking work.

- [ ] **Step 4: Run store package tests**

Run: `go test ./internal/store -v`

Expected: PASS.

## Chunk 2: RESP Protocol

### Task 3: RESP Types And Encoder

**Files:**
- Create: `internal/resp/types.go`
- Create: `internal/resp/writer.go`
- Create: `internal/resp/resp_test.go`

- [ ] **Step 1: Write failing encoder tests**

Cover:

- Simple string: `+OK\r\n`
- Error: `-ERR unknown command\r\n`
- Integer: `:1\r\n`
- Bulk string: `$5\r\nhello\r\n`
- Null bulk string: `$-1\r\n`
- Array: `*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n`

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/resp -run TestEncode -v`

Expected: FAIL because encoder types are not implemented.

- [ ] **Step 3: Implement RESP value constructors and encoder**

Implement constructors such as:

```go
func SimpleString(value string) Value
func Error(message string) Value
func Integer(value int64) Value
func BulkString(value []byte) Value
func NullBulkString() Value
func Array(values ...Value) Value
func Encode(w io.Writer, value Value) error
```

- [ ] **Step 4: Run encoder tests**

Run: `go test ./internal/resp -run TestEncode -v`

Expected: PASS.

### Task 4: RESP Request Parser

**Files:**
- Create: `internal/resp/reader.go`
- Modify: `internal/resp/resp_test.go`

- [ ] **Step 1: Write failing parser tests**

Cover:

- `*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n` parses into two byte arguments.
- `*2\r\n+PING\r\n$5\r\nhello\r\n` accepts a simple string command name.
- Binary-safe bulk strings preserve bytes unchanged.
- Empty array is rejected.
- Nested arrays are rejected.
- Null bulk string arguments are rejected.
- Malformed bulk length returns an error.

- [ ] **Step 2: Run parser tests to verify they fail**

Run: `go test ./internal/resp -run TestReadRequest -v`

Expected: FAIL because parser is not implemented.

- [ ] **Step 3: Implement parser**

Implement:

```go
type Request struct {
	Args [][]byte
}

func ReadRequest(r *bufio.Reader) (Request, error)
```

MVP accepts RESP arrays containing bulk strings and simple strings only.

- [ ] **Step 4: Run RESP package tests**

Run: `go test ./internal/resp -v`

Expected: PASS.

## Chunk 3: Command Dispatcher

### Task 5: Command Dispatch And Core Commands

**Files:**
- Create: `internal/command/dispatcher.go`
- Create: `internal/command/commands.go`
- Create: `internal/command/dispatcher_test.go`

- [ ] **Step 1: Write failing command tests**

Cover:

- `PING` returns simple string `PONG`; `PING message` returns a bulk string containing `message`.
- `SET key value` returns simple string `OK`; unsupported `SET key value EX 1` returns RESP error `ERR wrong number of arguments`.
- `GET` returns bulk string or null.
- `DEL` and `EXISTS` return integer counts.
- `DEL` treats already expired keys as missing and returns `0` for them.
- `EXPIRE` parses integer seconds, handles missing keys, returns `0` for already expired keys, and returns `ERR value is not an integer or out of range` for invalid integers.
- `TTL` returns `-2`, `-1`, or remaining seconds.
- Unknown command returns RESP error `ERR unknown command`.
- Wrong arity returns RESP error `ERR wrong number of arguments`.

- [ ] **Step 2: Run command tests to verify they fail**

Run: `go test ./internal/command -v`

Expected: FAIL because dispatcher is not implemented.

- [ ] **Step 3: Implement dispatcher and handlers**

Implement:

```go
type Dispatcher struct {
	store *store.Store
}

func NewDispatcher(store *store.Store) *Dispatcher
func (d *Dispatcher) Dispatch(args [][]byte) resp.Value
```

Normalize command names to uppercase. Preserve key and value bytes.

- [ ] **Step 4: Run command tests**

Run: `go test ./internal/command -v`

Expected: PASS.

## Chunk 4: TCP Server

### Task 6: Server Lifecycle And Connection Loop

**Files:**
- Create: `internal/server/server.go`
- Create: `internal/server/connection.go`
- Create: `internal/server/server_test.go`

- [ ] **Step 1: Write failing TCP server test**

Start the server with port `0`, connect using `net.Dial`, send RESP `PING`, and assert `+PONG\r\n`.

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/server -run TestServerPingOverTCP -v`

Expected: FAIL because server is not implemented.

- [ ] **Step 3: Implement listener lifecycle**

Implement:

```go
type Server struct { ... }

func New(cfg config.Config, dispatcher *command.Dispatcher) *Server
func (s *Server) Start() error
func (s *Server) Addr() net.Addr
func (s *Server) Close() error
```

`Close` must stop the listener and all active client connections used by tests. Store periodic cleanup is started and stopped by the executable wiring or by tests that explicitly call `store.StartCleanup`.

- [ ] **Step 4: Implement connection loop**

For each connection:

- Set read and write deadlines using config.
- Read RESP requests until EOF or protocol error.
- Dispatch valid requests.
- Encode responses.
- For malformed RESP, write RESP error `ERR protocol error` when possible and close the connection because stream framing may no longer be reliable.

- [ ] **Step 5: Run server tests**

Run: `go test ./internal/server -v`

Expected: PASS.

- [ ] **Step 6: Add protocol error TCP test**

Send a malformed RESP frame over TCP, assert the response starts with `-ERR protocol error\r\n`, then assert the server closes the connection.

### Task 7: Wire Executable

**Files:**
- Modify: `cmd/xredis-server/main.go`
- Modify: `internal/config/config.go`
- Modify: `README.md`

- [ ] **Step 1: Write or update smoke test if needed**

If server package tests already cover TCP behavior, keep executable wiring simple and do not add brittle process tests.

- [ ] **Step 2: Implement main wiring**

Wire:

```go
cfg := config.Default()
s := store.New()
d := command.NewDispatcher(s)
srv := server.New(cfg, d)
```

Start store cleanup with `cfg.CleanupInterval`, start server, and block until interrupted. Use standard-library signal handling for graceful shutdown, then stop cleanup and close the server.

- [ ] **Step 3: Update README**

Document:

```bash
go test ./...
go run ./cmd/xredis-server
redis-cli -p 6379 PING
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello
redis-cli -p 6379 EXISTS hello missing
redis-cli -p 6379 EXPIRE hello 1
redis-cli -p 6379 TTL hello
redis-cli -p 6379 DEL hello
```

- [ ] **Step 4: Run all tests**

Run: `go test ./...`

Expected: PASS.

## Chunk 5: Acceptance Verification

### Task 8: End-To-End Acceptance

**Files:**
- Create: `tests/integration/xredis_test.go`

- [ ] **Step 1: Add required integration coverage**

Create `package integration_test`. Start the server in-process on port `0` and verify the command flow:

`PING`, `SET`, `GET`, `EXISTS`, `EXPIRE`, `TTL`, `DEL`.

Also verify:

- `GET` after expiration returns null bulk string.
- `TTL` for missing key returns `-2`.
- `TTL` for key without expiration returns `-1`.
- `DEL` for an expired key returns `0`.

- [ ] **Step 2: Run integration tests**

Run: `go test ./tests/integration -v`

Expected: PASS.

- [ ] **Step 3: Run full verification**

Run:

```bash
gofmt -w cmd internal tests
go test ./...
```

Expected: all packages PASS.

- [ ] **Step 4: Manual verification**

Run:

```bash
go run ./cmd/xredis-server
redis-cli -p 6379 PING
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello
redis-cli -p 6379 EXISTS hello missing
redis-cli -p 6379 EXPIRE hello 1
redis-cli -p 6379 TTL hello
redis-cli -p 6379 DEL hello
```

Expected:

- `PING` returns `PONG`.
- `SET` returns `OK`.
- `GET hello` returns `world` before expiration.
- `EXISTS hello missing` returns `1`.
- `EXPIRE hello 1` returns `1`.
- `TTL hello` returns `0` or `1` depending on timing.
- `DEL hello` returns `1` before expiration or `0` after expiration.

## Review Gates

- After Chunk 1, review store semantics against `docs/superpowers/specs/2026-05-07-xredis-server-design.md`.
- After Chunk 2, review RESP parser strictness and binary-safe behavior.
- After Chunk 3, review command arity and Redis-compatible response shapes.
- After Chunk 4, review connection lifecycle and shutdown behavior.
- After Chunk 5, verify `go test ./...` and manual `redis-cli` acceptance.
