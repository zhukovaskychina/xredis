# xredis Phase 2 AOF Persistence Implementation Plan

> **For agentic workers:** REQUIRED: Use superpowers:subagent-driven-development (if subagents available) or superpowers:executing-plans to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement Append-Only File (AOF) persistence with three fsync modes, startup replay, `EXPIREAT` + `EXPIRE→EXPIREAT` rewrite, config validation, and strict/lenient append failure handling per [`docs/superpowers/specs/2026-05-08-xredis-aof-persistence-design.md`](docs/superpowers/specs/2026-05-08-xredis-aof-persistence-design.md).

**Architecture:** New package `internal/persistence` owns file I/O, mutex, fsync policies, and replay classification; `command.Dispatcher` acquires the appender lock around write-command handlers and appends RESP frames after successful mutations; `store` gains `SetExpireAt`; `cmd/xredis-server` validates config, replays AOF into an empty store using a replay-only dispatcher (no appender), then starts cleanup and the public dispatcher with appender.

**Tech Stack:** Go 1.24+, existing `internal/resp` encoder/decoder, `os`, `sync`, `bufio`, `time`.

**Spec reference:** All behavior must match the approved spec; when in doubt, re-read the spec sections "Command Behavior Changes", "Replay failures", "Startup ordering", "Append failures".

---

## File map (create / modify)

| Path | Role |
|------|------|
| `internal/config/config.go` | Add `AOFEnabled`, `AOFPath`, `AOFFsync`, `AOFStrict`; `Default()`; `Validate() error` |
| `internal/config/config_test.go` | Create: validation table tests |
| `internal/store/store.go` | Add `SetExpireAt(key []byte, deadline time.Time) bool` (must match spec; `EXPIREAT` command parses `int64` then calls `time.Unix(sec, 0)` before `SetExpireAt`) |
| `internal/resp/types.go` (+ optional `value.go`) | Add read-only inspectors: `func (v Value) IsError() bool`, `ErrorMessage() string`, `IsInteger() bool`, `IntegerValue() int64` — **mandatory** for replay classification; do not classify by re-encoding |
| `internal/store/store_test.go` | Tests for `SetExpireAt` |
| `internal/persistence/aof.go` | `AOF` struct: open, append RESP frame, replay, close, broken state, fsync modes |
| `internal/persistence/replay.go` | Optional split: `Replay` loop + truncate-on-tail logic |
| `internal/persistence/aof_test.go` | Table tests per spec classification names |
| `internal/command/dispatcher.go` | Options pattern: `WithAppender`, `WithClock`; lock scope for writes; `EXPIREAT` route |
| `internal/command/commands.go` | `expireat`; refactor `set`/`del`/`expire` to support append hooks OR keep append in dispatcher layer |
| `internal/command/dispatcher_test.go` | Appender recording mock; EXPIREAT; EXPIRE rewrite; strict mode |
| `cmd/xredis-server/main.go` | `run`: validate → store → optional replay → cleanup → dispatcher+aof → server |
| `cmd/xredis-server/main_test.go` | Disable AOF or temp AOF path |
| `internal/server/server_test.go` | Set `AOFEnabled: false` on all explicit `config.Config{...}` |
| `tests/integration/xredis_test.go` | `AOFEnabled: false` on existing test; add new AOF persistence tests with `t.TempDir()` |
| `README.md` | Document AOF flags/env if exposed; document default path and fsync modes |

**Integration strategy for append:** Prefer keeping store mutations inside `commands.go` and having `dispatcher.go` call small `tryAppend(...)` helpers after each successful write path, **while holding the same appender lock** that wrapped the dispatch. Alternative: pass an `appendContext` into handlers — avoid unless dispatch switch grows too large.

**Lock ordering (hard requirement):** For commands `SET`, `DEL`, `EXPIRE`, `EXPIREAT` when `appender != nil`: `appender.Lock()` → mutate store → `Append` → `appender.Unlock()`. Never call `Append` without holding the lock. Read commands never take the appender lock.

---

## Chunk 1: Config validation and defaults

### Task 1: Extend `Config` and implement `Validate`

**Files:**
- Modify: `internal/config/config.go`
- Create: `internal/config/config_test.go`

- [ ] **Step 1: Write failing tests for `Validate`**

```go
func TestValidateAcceptsDefaults(t *testing.T) {
    if err := config.Default().Validate(); err != nil {
        t.Fatal(err)
    }
}

func TestValidateRejectsUnknownAOFFsync(t *testing.T) {
    c := config.Default()
    c.AOFFsync = "fast"
    if err := c.Validate(); err == nil {
        t.Fatal("expected error")
    }
}

func TestValidateRejectsEmptyAOFPathWhenEnabled(t *testing.T) {
    c := config.Default()
    c.AOFPath = ""
    if err := c.Validate(); err == nil {
        t.Fatal("expected error")
    }
}

func TestValidateAllowsEmptyAOFPathWhenDisabled(t *testing.T) {
    c := config.Default()
    c.AOFEnabled = false
    c.AOFPath = ""
    if err := c.Validate(); err != nil {
        t.Fatal(err)
    }
}
```

- [ ] **Step 2: Run tests — expect FAIL** (`undefined Validate`)

```bash
go test ./internal/config/ -v -count=1
```

- [ ] **Step 3: Implement `Default()` additions and `Validate()`**

- `AOFEnabled: true`, `AOFPath: "./xredis.aof"`, `AOFFsync: "everysec"`, `AOFStrict: false`
- `Validate`: if `AOFEnabled` and `AOFPath == ""` → error; if `AOFFsync` not in `always|everysec|no` → error

- [ ] **Step 4: Run tests — expect PASS**

```bash
go test ./internal/config/ -v -count=1
```

- [ ] **Step 5: `gofmt`**

---

## Chunk 2: Store `SetExpireAt`

### Task 2: `SetExpireAt` semantics

**Files:**
- Modify: `internal/store/store.go`
- Modify: `internal/store/store_test.go`

- [ ] **Step 1: Failing tests**

Cases from spec: missing key → false; existing key future `absUnixSec` → true + TTL positive; existing key past `absUnixSec` → delete + true; missing key past → false.

- [ ] **Step 2: Implement**

```go
func (s *Store) SetExpireAt(key []byte, deadline time.Time) bool
```

Compare `deadline` against `time.Now()` inside the method (same lock discipline as `Expire`). If `!deadline.After(now)` and key exists → delete and return `true`; if key missing → `false`.

- [ ] **Step 3: `go test ./internal/store/ -race -count=1`**

---

## Chunk 2b: `resp.Value` inspectors (blocking prerequisite for replay)

### Task 2b: Read-only accessors on `resp.Value`

**Files:**
- Modify: `internal/resp/types.go` (or new `internal/resp/value_accessors.go`)
- Modify: `internal/resp/resp_test.go`

Implement **exactly** (names may vary slightly but capability must match):

- `func (v Value) Kind() Type` **or** booleans: `IsError()`, `IsInteger()`, `IsSimpleString()`, … — minimum needed for AOF: **`IsError() bool`**, **`ErrorMessage() string`**, **`IsInteger() bool`**, **`IntegerValue() int64`**.

**Forbidden:** detecting errors by `Encode` output prefix `-` — brittle and allocates.

- [ ] Tests: construct `resp.Error("...")`, assert `IsError` + message; construct `Integer`, assert integer accessors.

---

## Chunk 3: `internal/persistence` — AOF core

### Task 3: `Append` + encode RESP frame + broken state

**Files:**
- Create: `internal/persistence/aof.go`
- Create: `internal/persistence/aof_test.go`

**Interfaces:**

```go
type Appender interface {
    Lock()
    Unlock()
    Append(args [][]byte) error
    Broken() error
}
```

`AOF` implements `Appender`. `Append` builds `resp.Array(resp.BulkString(arg)...)` and `resp.Encode` to the file. On first write/fsync error: cache error, set broken, return error on subsequent calls.

- [ ] Tests: `Append` round-trip file → read back bytes match expected RESP line(s).

### Task 4: Fsync modes with injectable `fsyncer`

For testability:

```go
type fsyncFunc func(fd uintptr) error // wrap syscall or stub
```

- `always`: after each write, call fsync
- `everysec`: goroutine + ticker 1s, call fsync; stop on Close
- `no`: never fsync

Tests count fsync invocations via stub.

### Task 5: `Replay` + classification (**precise byte-offset protocol**)

Implement replay on an **ordinary OS file** opened read-write (needed for tail truncation via `Truncate`).

**Critical:** use **exactly one** `bufio.Reader` for the entire replay loop. Never call `bufio.NewReader` inside the per-frame loop — peeks/pre-read bytes would be lost between iterations.

**Offset accounting (`logicalOffset`):**

1. Wrap the raw `*os.File` in a `countingReader` whose `Read` increments `fileBytesRead int64` for every byte copied out of the kernel file into userspace.

2. Once at the start: `br := bufio.NewReader(cr)`.

3. Before each `resp.ReadRequest(br)`, compute **logical start of frame**:

   `frameStart := cr.fileBytesRead - int64(br.Buffered())`

   This subtracts bytes that are already in `bufio`'s internal buffer but not yet consumed by the RESP parser — i.e. the file offset where the **next** parse attempt begins.

4. Call `req, err := resp.ReadRequest(br)`.

5. After the call (success or failure), compute **logical end offset consumed by the parser for this attempt**:

   `logicalAfter := cr.fileBytesRead - int64(br.Buffered())`

6. Classify:

| Condition | Classification | Action |
|-----------|----------------|--------|
| `err == nil` | complete frame | `lastGoodOffset = logicalAfter`; `dispatch(req.Args)`; if `IsError()` → fail-fast `fmt.Errorf("aof policy: ...")` with message rules below |
| `errors.Is(err, io.EOF) && logicalAfter == frameStart` | clean EOF | exit replay loop successfully; **no truncate** |
| `(errors.Is(err, io.EOF) \|\| errors.Is(err, io.ErrUnexpectedEOF)) && logicalAfter > frameStart` | tail truncation | `os.Truncate(path, frameStart)`; log truncation at `frameStart`; return `(true, nil)` |
| any other `err` | format error | `return (false, fmt.Errorf("aof format: %w", err))` |

**Dispatch policy errors:** When `dispatch` returns `resp.Value` with `IsError()==true`:

- If `ErrorMessage()` equals `ERR unknown command` (exact match with production dispatcher) → wrap `fmt.Errorf("aof policy: unknown command: %s", msg)` or equivalent — keyword **`unknown`** must appear for grep.
- Else → `fmt.Errorf("aof policy: semantic: %s", msg)` — keyword **`semantic`**.

Never label policy failures as `aof format:`.

**Tests:** golden tests for each replay classification row using `t.TempDir()` paths.

### Task 6: Close idempotency

`Close()` waits for everysec goroutine, closes fd, returns first cached error.

- [ ] **Verify:** `go test ./internal/persistence/ -race -count=1`

---

## Chunk 4: Command layer — `EXPIREAT`, dispatcher options, AOF append rules

### Task 7: `EXPIREAT` command

**Files:**
- Modify: `internal/command/dispatcher.go`, `internal/command/commands.go`
- Modify: `internal/command/dispatcher_test.go`

- Arity 3; parse `absUnixSec` as `int64`; reuse `errInvalidInteger` style messages as `EXPIRE`.
- Call `store.SetExpireAt`.

### Task 8: Dispatcher constructor options

Replace or extend:

```go
func NewDispatcher(st *store.Store, opts ...Option) *Dispatcher

type Option func(*Dispatcher)

func WithAppender(a Appender) Option
func WithClock(now func() time.Time) Option // default time.Now
```

**Backward compat:** `NewDispatcher(st)` must remain valid → variadic opts with zero options = old behavior.

### Task 9: Append hooks for write commands

Inside handlers or immediately after dispatch switch for write commands only:

| Command | Append rule |
|---------|-------------|
| SET | After OK: append original args |
| DEL | After response: if deleted count > 0, append original args |
| EXPIRE | Use decision tree from spec; build rewritten frame |
| EXPIREAT | After integer 1: append verbatim args |

**EXPIRE rewrite — executable algorithm (no `ExpireDetailed`):**

1. Parse `seconds`. If parse fails → return Error, **no append**.
2. Let `now := d.now()` **once** per command for rewrite math (`absUnixSec := now.Unix() + seconds`).
3. Call existing `store.Expire(key, ttl)` logic (same as today); capture bool `ok`.
4. Build integer response: **unchanged** — `ok` → `:1`, else `:0`.
5. Append **only if** `Append` is wired and response is integer success path:
   - If `!ok` → **no append** (covers missing key and expired key lazily removed inside `Expire`).
   - If `ok && seconds > 0` → append RESP frame for `EXPIREAT key <decimal(absUnixSec)>` where `absUnixSec` uses the **same** `now` from step 2.
   - If `ok && seconds <= 0` → append RESP frame for **`DEL` with exactly two bulk-string arguments:** `DEL` and `key` (same binary key bytes as request). Do **not** use multi-key `DEL` even if future arity allows; AOF must round-trip one deletion.
6. Invalid integer / arity already return before store — **no append**.

### Task 10: `AOFStrict` handling

When `Append` returns error and `AOFStrict`:

- Return `resp.Error("ERR aof: " + err.Error())` — trim if too long per taste.

When not strict: still return normal command success; log with `log.Printf`.

Dispatcher needs `strict bool` from config.

- [ ] **Tests:** recording appender; fake clock for EXPIRE rewrite.

---

## Chunk 5: `cmd/xredis-server` wiring

### Task 11: `run` orchestration

**Files:**
- Modify: `cmd/xredis-server/main.go`

Order:

1. `cfg.Validate()` — return error to `log.Fatal`
2. `kv := store.New()`
3. If `cfg.AOFEnabled`:
   - `aof, err := persistence.Open(cfg)` — or `Open(path, fsync, strict)`
   - `replayErr := aof.Replay(func(args [][]byte) resp.Value { return replayDispatcher.Dispatch(args) })` where `replayDispatcher := command.NewDispatcher(kv, command.WithClock(time.Now))` **without** `WithAppender`
   - If `replayErr != nil` → return error (main exits non-zero)
4. `stopCleanup := kv.StartCleanup(cfg.CleanupInterval)`
5. `dispatcher := command.NewDispatcher(kv, command.WithAppender(aof), command.WithClock(time.Now), command.WithStrict(cfg.AOFStrict))` — or pass strict via Option
6. `srv := server.New(cfg, dispatcher)`; `Start()`

On shutdown: `srv.Close()` then `if aof != nil { aof.Close() }` — propagate Close error.

### Task 12: Tests without polluting repo

- `main_test.go`: set `cfg.AOFEnabled = false` OR `cfg.AOFPath = filepath.Join(t.TempDir(), "x.aof")` and ensure Validate passes.

---

## Chunk 6: Integration + README + regression-proof existing tests

### Task 13: Flip all in-repo tests to explicit AOF settings

Any test constructing `config.Config{...}` without full defaults must set **`AOFEnabled: false`** unless testing AOF.

Files to update:

- `internal/server/server_test.go` — both `startTestServer` and `TestServerReadTimeout...` cfg blocks
- `tests/integration/xredis_test.go` — `startServer` cfg
- `cmd/xredis-server/main_test.go`

### Task 14: New integration tests (spec-named)

- `TestAOFEndToEndPersistenceAcrossRestart` — temp dir, `AOFFsync: always`, two server lifetimes
- `TestAOFTailTruncationAfterCrash` — manual partial append to file

### Task 15: README + operator docs

- Document default `./xredis.aof`, `everysec` fsync, `AOFStrict`, and the CLI flags from Task 15b (`-no-aof`, `-aof-path`, `-aof-fsync`, `-aof-strict`).
- Call out that `./xredis.aof` is created in the **process working directory**.

### Task 15b: CLI flags (**mandatory** — default enables AOF)

Ship minimal `flag` parsing in `main` before `Validate`:

- `-no-aof` → `AOFEnabled=false`
- `-aof-path string`
- `-aof-fsync string` (`always|everysec|no`)
- `-aof-strict` → `AOFStrict=true`

Flow: `cfg := config.Default()`, `flag.Parse()`, apply overrides, `cfg.Validate()`, then `run`.

---

## Verification gate (after all tasks)

```bash
gofmt -w .
go vet ./...
go test ./...
go test -race ./...
```

**Regression scan (fail the task if any hit is unaccounted for):**

```bash
rg "config\.Config\{" -n --glob "*_test.go" .
rg "config\.Default\(" -n --glob "*_test.go" .
```

Every test that constructs a `Config` literal or uses `Default()` for a **server** or **main** `run` path must either set `AOFEnabled: false`, set `AOFPath` under `t.TempDir()`, or be an intentional AOF test.

Expected: all PASS.

---

## Plan review checklist (for subagent)

- [ ] Every spec section has a corresponding task or explicit "deferred"
- [ ] Lock ordering documented and reflected in dispatcher code path
- [ ] All existing tests updated for new config defaults
- [ ] No test writes `./xredis.aof` into package directories without `t.TempDir`
- [ ] Replay dispatcher has no appender
- [ ] EXPIREAT + EXPIRE rewrite covered by unit tests
- [ ] Integration tests use `always` fsync for deterministic persistence

---

**Plan complete and saved to `docs/superpowers/plans/2026-05-08-xredis-aof-persistence.md`. Ready to execute?**
