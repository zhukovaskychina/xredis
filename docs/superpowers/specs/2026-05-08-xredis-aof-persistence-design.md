# xredis Phase 2: AOF Persistence Design

## Goal

Add Append-Only File (AOF) persistence to `xredis`, so write commands survive a process restart. The first version targets the smallest AOF that is correct, simple, and aligned with Redis semantics, while leaving room for future BGREWRITEAOF and RDB.

## Scope

In scope:

- An on-disk AOF that records successful write commands as RESP request frames.
- Three fsync policies: `always`, `everysec`, `no`.
- Replay on startup before accepting external client connections.
- Time-stable expirations across restarts using absolute deadlines.
- Configuration plumbing through `internal/config` and `cmd/xredis-server`.
- Unit and integration tests covering append, replay, fsync timing, partial-frame tolerance, and end-to-end persistence after restart.

Out of scope (deferred to later phases):

- AOF rewrite (`BGREWRITEAOF`).
- RDB snapshots and dual-format persistence.
- Replication, AOF over the wire, and cluster.
- Persisting non-string data types (covered when those types ship in Phase 3).
- Multiple AOF files, AOF rotation, encryption, or compression.

## Recommended Approach

Use a **RESP request log** stored as a single file. Successful write commands are appended verbatim, except `EXPIRE` is rewritten to an internal `EXPIREAT` command so absolute deadlines persist across restarts.

This approach:

- Keeps AOF format identical to Redis client traffic, so debugging is easy and replay reuses the existing `command.Dispatcher` directly.
- Avoids a separate "log entry" framing, which would be a parallel parser to maintain.
- Keeps `internal/store` and `internal/server` unaware of disk I/O. AOF is opt-in plumbing on `command.Dispatcher`.

## Architecture

```text
                                 ┌────────────────────────────────┐
client ──TCP──▶ server ──▶ dispatcher ──┬──▶ store                │
                                  │     └──▶ AOF.Append(args)     │
                                  │                                │
startup: AOF file ──Replay──▶ dispatcher ─(in-process)──▶ store    │
                              fail-fast on mid-file corruption     │
                              truncate + warn on tail partial frame│
                                                                   │
shutdown: server.Close() ──▶ AOF.Close() ──▶ final fsync           │
                                                                   │
fsync policy:                                                      │
  always:    fsync after every Append                              │
  everysec:  background goroutine fsync every 1s                   │
  no:        never explicit fsync (OS controls)                    │
```

## Package Responsibilities

`internal/persistence` (new)

- Owns AOF file lifecycle: create/open, append, fsync, close.
- Owns the three fsync policies.
- Provides `Replay` that streams RESP frames from the AOF file and invokes a caller-supplied dispatch function.
- Does **not** import `internal/store` or `internal/command`; only `internal/resp`.

`internal/command`

- `Dispatcher` gains an optional `Appender` dependency.
- Adds an internal `EXPIREAT` command used for replay.
- For successful write commands, writes a RESP frame to the appender. The frame may be rewritten (e.g. `EXPIRE` → `EXPIREAT`).
- `PING`, `GET`, `EXISTS`, `TTL` never append.

`internal/store`

- Adds `SetExpireAt(key []byte, deadline time.Time) bool` to support `EXPIREAT` without recomputing relative seconds.
- Existing TTL APIs unchanged.

`internal/config`

- Adds `AOFEnabled`, `AOFPath`, `AOFFsync` fields.
- Defaults: `AOFEnabled = true`, `AOFPath = "./xredis.aof"`, `AOFFsync = "everysec"`.

`cmd/xredis-server`

- If `AOFEnabled`, opens the AOF file, runs `Replay` against an in-process dispatcher before `server.Start()`, then injects the AOF instance into the dispatcher as an appender.

`internal/resp`

- Unchanged. The same `Encode`/`ReadRequest` round-trip used for client traffic also serializes/parses AOF frames.

## Data Model

The AOF is a sequence of RESP arrays, each one a complete write command:

```text
*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n
*2\r\n$3\r\nDEL\r\n$5\r\nhello\r\n
*3\r\n$8\r\nEXPIREAT\r\n$3\r\nfoo\r\n$10\r\n1735689600\r\n
```

Notes:

- No header, no version byte, no checksum in MVP. Frames are self-delimiting RESP arrays.
- Empty file is a valid AOF (zero entries).
- All argument bytes are preserved verbatim; binary-safe.

## Command Behavior Changes

Throughout this section, "absUnixSec" denotes the absolute deadline as a signed 64-bit integer of seconds since Unix epoch. It is the canonical form used in the AOF.

### `EXPIRE key seconds`

External behavior unchanged. AOF append uses a strict decision tree based on the command result:

1. Command returned `1` and key now has a future deadline (positive `seconds` against an existing key) → append `EXPIREAT key absUnixSec` where `absUnixSec = now.Unix() + seconds`.
2. Command returned `1` and key was deleted (`seconds <= 0` against an existing key) → append `DEL key`.
3. Command returned `0` (key does not exist, including already-expired) → append nothing.
4. Command returned a RESP error (invalid integer, wrong arity) → append nothing.

Branches 1 and 2 are mutually exclusive because `seconds <= 0` always deletes the key.

### `EXPIREAT key absUnixSec` (new, replay-symmetric)

Behavior:

- Argument `absUnixSec` is parsed as a signed 64-bit integer of seconds since Unix epoch.
- Returns `1` if expiration was applied to an existing key, `0` if the key does not exist (including already-expired).
- If `absUnixSec <= now.Unix()`, deletes the key immediately and returns `1` when the key existed, `0` otherwise.
- Non-integer or out-of-range arguments return `ERR value is not an integer or out of range`. Out-of-range here means: not parseable as `int64`.
- Wrong arity returns `ERR wrong number of arguments`.

AOF append rule (sole rule, no rewriting):

- A successful `EXPIREAT` (return value `1`) is appended verbatim. Past absolute times are still appended verbatim, because the in-memory mutation that replay must reproduce is "delete this key", and a verbatim `EXPIREAT k pastTime` reproduces that on replay just as it did at runtime.
- A `EXPIREAT` that returned `0` (missing key) is not appended.
- A `EXPIREAT` that returned a RESP error is not appended.

Visibility: `EXPIREAT` is a real command on the dispatcher and is reachable by any client. It is documented but not advertised in the README's headline command list. There is no separate "internal" channel.

### `SET key value`

- AOF append: verbatim on success.
- Side effect: a successful `SET` clears any prior expiration on the key (matches existing `Store.Set` semantics). The AOF preserves this implicitly because the replayed `SET` reuses the same code path. No separate `PERSIST` frame is needed.

### `DEL key [key ...]`

- Appended only when the operation removed at least one live key (`deleted > 0`).
- The appended frame matches the original command (same arguments).
- Rationale: a `DEL` that removed zero keys is a no-op on the store and an empty operation on replay. Skipping it keeps the AOF compact without changing the replayed terminal state.

### `PING` / `GET` / `EXISTS` / `TTL`

Never appended.

## Command Acceptance Matrix (Additions)

| Command | Success Cases | Error Cases | AOF Behavior |
| --- | --- | --- | --- |
| `EXPIREAT` | existing key with future absUnixSec, existing key with past absUnixSec, missing key | wrong arity, non-integer, integer out of `int64` | append `EXPIREAT key absUnixSec` verbatim when return value is `1`; otherwise append nothing |
| `EXPIRE` (rewrite only) | as before | as before | append `EXPIREAT key absUnixSec` when positive TTL applied; append `DEL key` when `seconds<=0` against existing key; otherwise append nothing |
| `SET` | as before | as before | append verbatim on success |
| `DEL` | as before | as before | append verbatim only when `deleted > 0` |

## Configuration

```go
type Config struct {
    Bind            string
    Port            int
    ReadTimeout     time.Duration
    WriteTimeout    time.Duration
    CleanupInterval time.Duration

    AOFEnabled bool
    AOFPath    string
    AOFFsync   string // "always" | "everysec" | "no"
    AOFStrict  bool   // if true, runtime append/fsync errors propagate to the client as -ERR
}
```

`Default()` returns:

- `AOFEnabled: true`
- `AOFPath: "./xredis.aof"`
- `AOFFsync: "everysec"`
- `AOFStrict: false`

Configuration validation (performed once at startup, before any file is touched):

- `AOFFsync` must be exactly one of `"always"`, `"everysec"`, `"no"`. Any other value, including the empty string, fails fast with a non-zero exit code and a stderr error. There is no silent fallback to the default.
- `AOFPath` must be a non-empty string when `AOFEnabled` is true.

Test policy:

- Tests **must** override `AOFPath` to `filepath.Join(t.TempDir(), "xredis.aof")` or set `AOFEnabled = false`. Letting tests use the default path would write into the working directory and contaminate the repository, especially under `go test ./...` where the cwd is the package directory.

## Concurrency Model

The dispatcher holds an exclusive AOF lock across both the store mutation and the append for any write command. Pseudocode for write commands:

```text
aof.Lock()          // sync.Mutex inside the AOF instance
defer aof.Unlock()

result := executeAgainstStore(args)   // store mutation happens here
if result.shouldAppend {
    aof.appendFrameLocked(result.aofArgs)   // file write + fsync if "always"
}
return result.respValue
```

This gives two properties that the rest of the spec relies on:

1. **Total order across the whole AOF:** for any two write commands `A` and `B`, the order they appear in the store and in the AOF agrees, because exactly one of them holds the AOF lock at a time. This is what makes replay deterministic.
2. **Non-atomic per command:** within the critical section, the store mutation runs before the append. If the append fails (write or fsync error), the store has already mutated. There is no two-phase commit and no rollback; see "Append failures" for what the dispatcher does next.

`Store` retains its own `sync.RWMutex`, so non-write commands (`GET`, `EXISTS`, `TTL`) run concurrently with each other and do not contend on the AOF lock.

Background fsync:

- `everysec` runs a background goroutine inside the AOF instance that calls `fsync` once per second. The goroutine is owned by the AOF and stopped by `Close()`. `Close()` is idempotent and waits for the goroutine to exit before returning.
- `always` calls `fsync` synchronously inside the AOF lock as part of `appendFrameLocked`. This is correct but **noticeably increases per-write latency**; the README and the `AOFFsync` config doc comment must call this out.
- `no` never calls `fsync` directly; OS flushes per kernel policy.

## Error Handling

### Append failures

The runtime AOF instance has two configurable behaviors, controlled by `AOFStrict`:

- `AOFStrict = false` (default):
  - Any write or fsync error is logged via stderr (`log.Printf`).
  - The AOF instance enters a "broken" state. The first error is cached and reported by an exported `AOF.Broken() error` accessor (this also lets future `INFO`-style commands surface the state without grepping logs).
  - Subsequent `Append` calls return the cached error without retrying writes.
  - The originating command still returns success to the client because the in-memory mutation already happened.
  - On `Close()`, the cached error is returned so `cmd/xredis-server` exits non-zero. Operators must observe either the stderr log or the non-zero exit; this is a known and accepted observability trade-off for the default.
- `AOFStrict = true`:
  - Any write or fsync error causes the originating command to return `-ERR aof: <message>` to the client. The AOF still enters the broken state.
  - **The in-memory store mutation is not rolled back.** When a strict-mode client receives `-ERR aof: ...`, the value, deletion, or expiration the command requested has already taken effect in memory; only the durable record failed. This is intentionally not a transactional/MULTI-EXEC-style guarantee. Operators must treat the error as "memory ahead of disk" and act accordingly (e.g. snapshot, restart against a fresh AOF, or accept the divergence).
- Phase 2 does not exit the process on append failure in either mode. Process-exit-on-error is intentionally deferred.

### Replay failures

Replay reads the AOF file from offset 0 with a `bufio.Reader` and dispatches each parsed frame against an in-process dispatcher. Errors are classified by the *kind* of error returned from the RESP reader and the dispatch result:

| Error source | Specific cases | Classification | Action |
| --- | --- | --- | --- |
| RESP reader returns `io.EOF` *before* any byte of the next frame is consumed | clean frame boundary at EOF | clean end | replay terminates successfully |
| RESP reader returns `io.EOF` or `io.ErrUnexpectedEOF` *after* one or more bytes of the next frame have been consumed | EOF after `*`, after `*N\r`, after `$L`, after `$L\r\n` with short payload, etc. | tail truncation (recoverable) | truncate AOF file to the byte offset of the last complete frame, log a warning to stderr (`log.Printf`), continue startup |
| RESP reader returns any other error | non-array top-level frame, nested array, null bulk, length over budget, simple string with embedded CR/LF, unrecognized prefix byte | corrupt mid-file (format error) | fail-fast, do not truncate, return error, `cmd/xredis-server` exits non-zero. Operators should suspect storage media damage or external mutation. |
| Dispatcher returns `-ERR unknown command` | replay parsed a syntactically valid frame that this binary does not know how to dispatch | version-incompatible (policy error) | fail-fast, exit non-zero. The AOF file is structurally fine; the operator is running a binary that is older than the writer. Distinct error message and log line from the format-error case so operators do not assume disk corruption. |
| Dispatcher returns any other RESP error (e.g. `-ERR value is not an integer or out of range`) | replay parsed a syntactically valid frame whose arguments fail this binary's validation | semantic mismatch (policy error) | fail-fast, exit non-zero. Treated as a version/policy failure rather than file corruption, with the same operator guidance as the previous row. |
| Empty file (length 0) | first read returns `io.EOF` immediately at offset 0 | empty | replay no-op, server starts normally |

The implementation must surface the classification in the error message and log line so operators can tell "the file is broken" from "this binary is older than the file" without reading the AOF byte by byte.

Tail truncation only ever discards bytes after the last frame that was successfully parsed; data already replayed is never rolled back.

### Forward compatibility

Phase 2 commits to a **single-direction compatibility** rule: a binary may be safely rolled forward (newer binary reading older AOF), but rolling back (older binary reading an AOF that contains commands the older binary does not know) is not supported. An older binary that encounters an unknown command in the AOF must fail fast at startup. This fail-fast is a **policy decision, not a format error**: the AOF is structurally valid and replayable by a current binary. The error message and log line for this case must say so explicitly (see the "version-incompatible" row in the classification table) so operators do not waste time chasing corruption that is not there. Any future change that needs cross-version durability (e.g. a magic-byte AOF header, or skip-on-unknown semantics) is a separate spec.

### Startup ordering

The startup sequence in `cmd/xredis-server` is strictly:

1. Validate config (including `AOFFsync`).
2. Construct an empty `Store`.
3. If `AOFEnabled`, open the AOF file and run `Replay` against an in-process dispatcher that points at the empty store. The dispatcher used for replay does **not** have an `Appender` attached; replayed commands do not re-append.
4. Start the cleanup goroutine (`Store.StartCleanup`).
5. Construct the public dispatcher with the real `Appender`.
6. Construct the server and call `Start()`.

Rationale:

- Replay must precede listener start so clients cannot observe a partial state.
- Cleanup must start *after* replay so that lazy expiration during replay does not race with a background tick that could rewrite expirations the AOF is in the middle of replaying. After replay, `DeleteExpired` is safe because the store is fully populated.
- Replay's own dispatcher has no `Appender`, so applying a parsed frame does not append the same frame back into the AOF.

## Testing Strategy

Unit tests (table-driven where natural):

- `internal/persistence`:
  - `Append` then `Replay` round-trip preserves binary args, including high bytes and embedded `\r\n`.
  - fsync modes (use a swappable `fsyncer` interface so tests can count calls without depending on the kernel):
    - `always`: each `Append` increments the fsync counter by exactly 1.
    - `everysec`: counter is `0` immediately after `Append`; counter is `>= 1` after waiting at least one tick (use polling, not fixed sleep).
    - `no`: counter remains `0` even after multiple ticks.
  - `Close()` is idempotent and joins the everysec goroutine; calling it twice returns the same cached error.
  - `Append` after `Close()` returns an error and does not write.
  - Replay scenarios, each named after the classification table in "Replay failures":
    - `empty_file_is_clean_end`
    - `single_complete_frame`
    - `multiple_complete_frames`
    - `eof_at_clean_boundary` (file ends exactly after a complete frame)
    - `eof_after_array_marker_truncates`
    - `eof_after_array_length_truncates`
    - `eof_after_bulk_marker_truncates`
    - `eof_inside_bulk_payload_truncates`
    - `eof_inside_bulk_terminator_truncates`
    - `non_array_top_level_is_format_error` (e.g. file starts with `+`)
    - `nested_array_is_format_error`
    - `null_bulk_is_format_error`
    - `unknown_command_is_policy_error` (binary older than AOF writer)
    - `dispatcher_semantic_error_is_policy_error` (e.g. integer out of range)
  - For each "truncates" case: after replay, the AOF file size on disk equals the byte offset of the last complete frame.
- `internal/store`:
  - `SetExpireAt` returns `false` for missing key, `true` for existing key with future deadline, `true` and deletes for existing key with past deadline (`deadline <= now.Unix()`), `false` and does not delete for missing key with past deadline.
- `internal/command`:
  - `EXPIREAT` honors arity, integer parsing (including `int64` boundary values), missing-key, future-time, past-time, and matches `EXPIRE` error strings.
  - Dispatcher with a recording appender:
    - `SET` appends verbatim.
    - `DEL` of one or more existing keys appends verbatim; `DEL` of only missing keys appends nothing.
    - `EXPIRE k secs` with positive `secs` against an existing key appends `EXPIREAT k absUnixSec` where `absUnixSec` equals the test's injected clock value plus `secs`.
    - `EXPIRE k secs` with `secs <= 0` against an existing key appends `DEL k`.
    - `EXPIRE k secs` against a missing key appends nothing.
    - `EXPIREAT` success appends verbatim; missing-key appends nothing.
    - `PING`, `GET`, `EXISTS`, `TTL` never append.
  - Use an injectable `now func() time.Time` on the dispatcher so `EXPIRE → EXPIREAT` rewriting is deterministic in tests.
- `internal/config`:
  - `Default()` returns the AOF defaults.
  - `Validate()` (or equivalent) rejects unknown `AOFFsync` values, empty `AOFPath` when enabled, and accepts the three valid `AOFFsync` values.

Integration tests (in `tests/integration`, separate process is **not** required; same-process restart is acceptable and what we use):

- `TestAOFEndToEndPersistenceAcrossRestart`:
  - Start a server with `AOFPath = filepath.Join(t.TempDir(), "xredis.aof")`, `AOFFsync = "always"` (so the test does not depend on background timing).
  - Connect over TCP, send `SET hello world` and `EXPIRE hello 60`.
  - Close the server cleanly.
  - Start a *fresh* server pointed at the same AOF file.
  - Connect over TCP, send `GET hello` and `TTL hello`.
  - Assert: `GET hello = "world"`, `TTL hello ∈ [60 - elapsedSeconds - 1, 60 - elapsedSeconds]` where `elapsedSeconds = floor(now - expireSetTime)`.
- `TestAOFTailTruncationAfterCrash`:
  - Start a server, send `SET k1 v1`, close.
  - Open the AOF file directly, append a partial RESP frame (e.g. `*3\r\n$3\r\nSET\r\n$2\r\nk2`) and close.
  - Start a fresh server against the same AOF.
  - Assert: server boots; `GET k1 = "v1"`; `GET k2 = nil`; AOF file size on disk equals the offset of the last complete frame before the partial bytes were appended.

All tests under `internal/persistence` and any test that exercises the AOF pipeline must use `t.TempDir()` for `AOFPath`. The default `./xredis.aof` is for production-like runs only; a test that lets it apply is a bug.

## Initial Directory Layout (Diff)

```text
xredis/
├── internal/
│   ├── persistence/
│   │   ├── aof.go
│   │   └── aof_test.go
│   ├── command/
│   │   └── commands.go            # adds expireat
│   ├── store/
│   │   └── store.go               # adds SetExpireAt
│   ├── config/
│   │   └── config.go              # adds AOF fields and defaults
└── cmd/
    └── xredis-server/
        └── main.go                # opens AOF, runs replay, wires appender
```

## Design Decisions

1. **RESP request log over custom binary** — debuggable, reuses parser/encoder, matches Redis convention.
2. **Rewrite EXPIRE to EXPIREAT on append** — without this, every restart would refresh TTLs and break "key expired in 60s" semantics across restarts.
3. **Skip BGREWRITEAOF in Phase 2** — the value is bounded by writes since boot. Add it after the basic write/replay path is hardened.
4. **Tail truncation tolerated, mid-file failures are fatal** — matches Redis behavior and aligns with crash recovery expectations. Tail vs mid-file is decided strictly by the kind of error the RESP reader returns (`io.EOF` / `io.ErrUnexpectedEOF` vs anything else). Mid-file fail-fast covers both *format errors* (the bytes are not valid RESP) and *policy errors* (the bytes are valid RESP but this binary refuses to dispatch them, e.g. unknown commands from a newer writer); the two categories are surfaced in distinct error messages but both halt startup.
5. **AOF is injected via an Appender interface on the dispatcher** — keeps `store` and `server` independent of disk I/O.
6. **No checksums in MVP** — RESP framing already detects most truncation, and a checksum scheme is meaningful only with a length-prefixed log entry, which we are not adding.
7. **Default fsync = everysec** — mirrors Redis production default; trades at most one second of writes against substantial throughput gains.
8. **Append-on-success only** — failed commands (wrong arity, invalid integer) are not durable; they were never applied to the store either.
9. **Single-direction forward compatibility** — newer binaries replay older AOFs, but older binaries do not silently skip newer commands. An older binary that cannot dispatch a frame fails fast at startup. A reverse-compat header is a future spec.
10. **Append failure does not roll back the store mutation** — the alternative (full two-phase commit between memory and disk) is far heavier than MVP needs. The default policy logs and marks broken; strict mode surfaces the error to the client. Both modes leave the store ahead of the AOF until the operator intervenes.
11. **`EXPIREAT` is a real, reachable command** — it is documented but not advertised in the README's headline command list. Hiding it behind an "internal" channel would add complexity without security benefit, since any client could craft the same RESP frame anyway.
12. **`always` mode is documented as latency-heavy** — README and `Default()` comments must call out that `AOFFsync = "always"` issues a synchronous fsync per write, suitable for tests and durability-critical deployments but not for high-throughput defaults.

## Success Criteria

- `go test ./...` and `go test -race ./...` pass.
- A server started with default config persists `SET` writes through process restart: subsequent `GET` returns the same value.
- A server can survive a crash that truncates the last AOF frame mid-write: it boots, logs the truncation, and serves earlier writes.
- TTL set with `EXPIRE k 60` is still in `[60 - elapsedSeconds - 1, 60 - elapsedSeconds]` seconds after a restart that takes `elapsedSeconds < 60` seconds, with no refresh of the 60s budget. (Verifies absolute-deadline persistence, not just a non-negative TTL.)
- `internal/store` and `internal/server` keep no direct dependency on `internal/persistence`. The dispatcher is the only injection point.
