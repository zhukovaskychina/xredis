# xredis Sub-phase 3.2: List

Status: Draft for review
Author: xredis
Date: 2026-05-09
Phase: 3.2 (after 3.1 Hash)

## Goals

Add the List data type to xredis with full AOF persistence integration, WRONGTYPE error semantics, and TTL preservation, without regressing any Phase 1/2/3.1 behavior.

## Non-goals

- `LMPOP`, `BLPOP`, `BRPOP`, `LMOVE`, `BLMOVE`, `RPOPLPUSH` (blocking and atomic-cross-list ops). Out of Phase 3.2; Phase 3.2 is single-list, single-key only.
- `LINSERT`, `LPOS`, `LTRIM`. Out of Phase 3.2 unless shipped as a clean follow-up.
- `LPUSHX`, `RPUSHX` (push-only-if-exists). Out of Phase 3.2.
- `LPOP key count` / `RPOP key count` (Redis 6.2+ multi-pop). Out of Phase 3.2; `LPOP` and `RPOP` accept exactly `key` (no `count` argument).
- Encoding switches (ziplist/quicklist).
- Negative-only LREM perf optimization beyond a single linear pass.

## Sub-phase command matrix

| Command | Arity | Returns | State-changing |
|---------|-------|---------|----------------|
| `LPUSH key value [value ...]` | ≥ 3 | `:N` (length after push) | yes |
| `RPUSH key value [value ...]` | ≥ 3 | `:N` (length after push) | yes |
| `LPOP key` | 2 | `$bulk` or `$-1` | yes (when result is non-nil) |
| `RPOP key` | 2 | `$bulk` or `$-1` | yes (when result is non-nil) |
| `LLEN key` | 2 | `:N` (0 when missing) | no |
| `LRANGE key start stop` | 4 | `*` array of bulks | no |
| `LINDEX key index` | 3 | `$bulk` or `$-1` | no |
| `LSET key index value` | 4 | `+OK`, `-ERR no such key`, or `-ERR index out of range` | yes (when OK) |
| `LREM key count value` | 4 | `:N` (count actually removed) | yes (when N>0) |

This is the **frozen** Sub-phase 3.2 command list. New List commands go to a follow-up sub-phase.

## Cross-cutting architecture compliance

This sub-phase must conform to the cross-cutting decisions frozen in `docs/superpowers/specs/2026-05-08-xredis-phase3-data-types-design.md`:

- Tagged-struct value model with one-of payload — adds a new field `list *list.List` to `value`.
- `kind` enum already includes `kindList` (frozen in Phase 3.1). No enum changes.
- Single-lock linearization rule — every List command takes `s.mu.Lock()` (write lock); lazy expiration runs under the same lock as the operation.
- Whole-value-replace on kind transitions.
- ErrWrongType sentinel translated to `-WRONGTYPE Operation against a key holding the wrong kind of value` at the dispatcher.
- Empty-container deletion: when LPOP/RPOP/LREM reduces the list to zero elements, the key is removed from the keyspace.
- `ErrInvalidArgs` defense-in-depth where applicable (Phase 3.2 currently has no such case — there is no analog of HSET's unbalanced field/value).

## Value model addition

Append `list *list.List` to the existing `value` struct. The `*list.List` field uses `container/list` from the Go standard library. The static per-entry size of `value` grows by 8 bytes (one pointer). All other fields (`str`, `hash`, `set`, `zset`) remain.

```go
// internal/store/value.go (after Phase 3.2)
type value struct {
    kind      kind
    expiresAt time.Time

    str  []byte
    hash map[string][]byte
    list *list.List
    // set, zset to be added in 3.3 / 3.4
}
```

Each list element's `Value` is `[]byte` — set by writers as `cloneBytes(...)`. Readers clone again before returning to callers (cross-cutting cloning rule).

## Internal data structure choice

Using `container/list.List`:

- O(1) push/pop at both ends.
- O(N) `LRANGE` / `LINDEX` / `LSET` / `LREM` linear scans.
- Acceptable for Phase 3.2; encoding tuning is out of scope.
- Single Go object, no separate map for length (use `list.Len()`).

`list.List` is mutated in place while holding the store lock. It is never returned to callers — all read commands clone elements before unlock.

## Index semantics (Redis-compatible)

- `LINDEX` and `LRANGE` accept negative indices: `-1` is the last element, `-2` is second-to-last, and so on.
- `LRANGE key start stop` returns elements with indices in the closed interval `[start, stop]`. After normalization:
  - If `start > end-of-list`, return empty array.
  - If `start < 0`, set `start = max(0, len+start)`.
  - If `stop < 0`, set `stop = len+stop`.
  - If `stop >= len`, set `stop = len-1`.
  - If `start > stop`, return empty array.
  - For missing key, return empty array `*0\r\n` (NOT null array `*-1\r\n`). This matches Redis and existing HGETALL discipline.
- `LSET` rejects out-of-range indices (after negative-index normalization) with `-ERR index out of range`.
- `LSET` on a missing key returns `-ERR no such key` (Redis behavior; this is **not** a WRONGTYPE error).

**Worked examples for LRANGE (frozen):**
- `LRANGE k 0 -1` on missing key → `*0\r\n`.
- List `[a, b, c]`, `LRANGE k 99 99` → `*0\r\n` (start beyond end-of-list).
- List `[a, b, c]`, `LRANGE k 5 0` → `*0\r\n` (start > stop after normalization).
- List `[a, b, c]`, `LRANGE k -100 -50` → `*0\r\n` (after normalization start=0, stop=-47, start > stop).
- List `[a, b, c]`, `LRANGE k -1 -1` → `*1\r\n$1\r\nc\r\n`.
- List `[a, b, c]`, `LRANGE k -100 100` → full list (`*3\r\n...`).

## LREM semantics

`LREM key count value`:

- `count > 0`: remove `count` occurrences scanning head→tail.
- `count < 0`: remove `|count|` occurrences scanning tail→head.
- `count == 0`: remove all occurrences.

Returns the number of elements actually removed (`:0` if list is missing or value not found).

**Integer width contract (frozen):** the dispatcher parses `count` as `int64` and passes `int64` to the store. The store-level method signature is `LRem(key []byte, count int64, value []byte) (int, error)` (note: `count` is `int64`, return-value count fits comfortably in `int` since it is bounded by `len(list)` which is bounded by available memory). This explicitly avoids the 32-bit-platform truncation hazard of converting `int64 → int` before sign comparison. `int64(math.MinInt64)` and `int64(math.MaxInt64)` MUST behave as documented (extreme negative = "remove all from tail", extreme positive = "remove all from head"); both cases reduce to "scan the entire list, remove all matches in the chosen direction" once the abs-value exceeds the list length. No silent saturation is allowed at the dispatcher boundary; the dispatcher MUST pass the parsed `int64` through unchanged.

**Implementation constraint (frozen):** the store implementation MUST NOT compute the absolute value of `count` via `-count` because `count == math.MinInt64` would overflow. Recommended algorithm:

```
Branch on sign(count):
  count == 0 -> remove all matches in head→tail order; return removed.
  count >  0 -> scan head→tail; track removed int64 starting at 0; on match, remove and increment removed; stop when removed == count.
  count <  0 -> scan tail→head; track removed int64 starting at 0; on match, remove and increment removed; stop when -removed == count (equivalently: when count + removed == 0).
```

The termination condition uses a non-negative `removed` counter compared via `int64`-widened arithmetic. Negation of `count` is never required. `count == math.MinInt64` reduces to "scan tail→head, remove every match" because `count + removed == 0` is unreachable until the entire list has been scanned (all matches consumed).

## Lifetime + TTL contract for List

- `LPUSH` / `RPUSH` on a missing key creates a new list key with no TTL.
- Pushes on an existing list key preserve the existing TTL.
- `LSET` on an existing list key preserves the existing TTL (success path). On `-ERR no such key` or `-ERR index out of range`, no TTL change happens (the operation is a no-op on the keyspace).
- `LREM` on an existing list key preserves the existing TTL whether or not it removed anything; if `LREM` empties the list and the key is deleted, the TTL is gone with the key (this matches Redis: deleted key has no TTL).
- `LPOP` / `RPOP` / `LREM` that empties the list deletes the key entirely (matches Redis); replay reproduces the deletion deterministically because:
  - LPOP/RPOP target a fixed-position element (head/tail), and replay reaches the same final state given the same prior list contents.
  - LREM removes by value match in scan order; replay reaches the same final state given identical inputs.
- All List commands trigger lazy expiration on the targeted key as their first step (single-lock linearization rule).
- Wrong-type rejection runs AFTER lazy expiration but BEFORE any state change: a wrong-type error never modifies TTL.

## AOF append rules (sub-phase rules)

| Command | Rule | Source |
|---------|------|--------|
| `LPUSH` / `RPUSH` | Append verbatim on success (no error). | Cross-cutting default (always-changes-state writes) |
| `LPOP` / `RPOP` | Append verbatim ONLY when the result is non-nil (i.e. the key existed AND a value was popped). On empty/missing list (returns `$-1`), do NOT append. | Cross-cutting default (read-modify-return; deterministic for list head/tail) |
| `LSET` | Append verbatim ONLY when the response is `+OK` (i.e. key existed and index was in range). On `-ERR no such key` / `-ERR index out of range`, do NOT append. **Append even when `old == new` element value (no-op overwrite).** This is intentional and matches the Phase 3.1 HSET-verbatim discipline: the cost of a per-element diff would not pay for itself. The unbounded-growth-on-hot-no-op-LSET risk is documented as an operational responsibility. | Cross-cutting default + sub-phase clarification |
| `LREM` | Append verbatim ONLY when returned count > 0. | Cross-cutting default |
| `LLEN` / `LRANGE` / `LINDEX` | Never append. | Cross-cutting default (read commands) |

**Replay determinism (per cross-cutting matrix):**
- `LPOP key` / `RPOP key` are deterministic on append-original because the list has a defined head/tail order. Replay reproduces the same final state regardless of which physical element was popped at the original execution; the appended command is `LPOP key` (no count argument), and replay re-applies it deterministically.
- This is why Phase 3.2 explicitly excludes `LPOP key count` and `RPOP key count` — those would require either a count argument that survives replay (deterministic) OR a rewrite to N-many `LPOP key` frames. Out of scope.

**Tail-truncation discipline (frozen, inherited from Phase 2):**
- AOF replay reuses the Phase 2 `Replay(path string, dispatch Dispatch) (truncated bool, err error)` function and its tail-truncation policy: when a partially-written RESP frame is encountered at end-of-file (after a successful prefix), `Replay` truncates the file in place at the start of the partial frame, logs `"aof: truncated partial tail at offset N"`, and returns `(truncated=true, err=nil)`. The in-memory state at that point equals the state produced by replaying only the complete-frame prefix. Phase 3.2 introduces no new policy and does not change the function signature.
- `AOFStrict = true` (existing) escalates the partial-frame condition to a startup error, also unchanged.
- Required test: a Phase 3.2-specific test in `internal/persistence/aof_test.go` that writes a sequence of `LPUSH/RPUSH/LPOP/LREM` frames followed by a half-written final frame; calling `Replay` returns `(truncated==true, nil)`, the file is truncated to the end of the last complete frame, and the in-memory `Store` reflects the surviving prefix.

## Wire-level error frames

| Cause | Frame |
|-------|-------|
| Wrong type | `-WRONGTYPE Operation against a key holding the wrong kind of value\r\n` |
| Wrong arity | `-ERR wrong number of arguments\r\n` (existing constant) |
| Invalid integer (LINDEX/LSET/LRANGE/LREM index/count) | `-ERR value is not an integer or out of range\r\n` (existing constant) |
| LSET on missing key | `-ERR no such key\r\n` |
| LSET out-of-range index | `-ERR index out of range\r\n` |

The two new error constants `errNoSuchKey` and `errIndexOutOfRange` are added to `internal/command/commands.go` alongside the existing `errWrongArity` / `errInvalidInteger` / `errWrongTypeMsg`.

## Store API additions

```go
package store

// LPush prepends values (in argument order, so the FINAL element of `values`
// becomes the new head, matching Redis semantics where LPUSH k a b c ends
// with head = c, tail = a). Returns the new list length.
// Creates a fresh list when the key is missing or expired.
// Preserves TTL on existing list keys.
// Returns ErrWrongType if the key exists with a non-list kind.
func (s *Store) LPush(key []byte, values [][]byte) (int, error)

// RPush appends values (in argument order). Returns the new list length.
func (s *Store) RPush(key []byte, values [][]byte) (int, error)

// LPop removes and returns the head element. Returns (value, true, nil) on
// success; (nil, false, nil) on missing/empty list; (nil, false, ErrWrongType)
// on type mismatch. Removes the key from the keyspace if the list becomes empty.
func (s *Store) LPop(key []byte) ([]byte, bool, error)

// RPop is symmetric to LPop, removing the tail element.
func (s *Store) RPop(key []byte) ([]byte, bool, error)

// LLen returns the list length. 0 for missing key; ErrWrongType for type mismatch.
func (s *Store) LLen(key []byte) (int, error)

// LRange returns the slice of elements in the closed interval [start, stop],
// applying Redis negative-index semantics. Returns an empty slice (NOT nil)
// for missing key or empty range. ErrWrongType for type mismatch.
// Returned []byte values are clones.
func (s *Store) LRange(key []byte, start, stop int) ([][]byte, error)

// LIndex returns the element at the given index (supports negative indices).
// (value, true, nil) on hit; (nil, false, nil) on out-of-range or missing key;
// (nil, false, ErrWrongType) on type mismatch.
func (s *Store) LIndex(key []byte, index int) ([]byte, bool, error)

// LSetResult disambiguates LSet return reasons.
type LSetResult int

const (
    LSetOK LSetResult = iota
    LSetMissingKey         // -ERR no such key
    LSetIndexOutOfRange    // -ERR index out of range
)

// LSet sets the element at index. Supports negative indices.
// Returns (LSetOK, nil) on success.
// Returns (LSetMissingKey, nil) if the key does not exist.
// Returns (LSetIndexOutOfRange, nil) if the index is out of range.
// Returns (_, ErrWrongType) on type mismatch.
func (s *Store) LSet(key []byte, index int, value []byte) (LSetResult, error)

// LRem removes elements equal to `value`:
//   count > 0: from head, up to count matches.
//   count < 0: from tail, up to |count| matches.
//   count == 0: remove all matches.
// Returns the number actually removed. Removes the key from keyspace if list
// becomes empty. ErrWrongType on type mismatch. The count parameter is int64
// to avoid 32-bit truncation; the dispatcher passes the parsed RESP integer
// through verbatim. Returned int fits comfortably (bounded by len(list)).
func (s *Store) LRem(key []byte, count int64, value []byte) (int, error)

// LSet preserves any existing TTL on the success path. On LSetMissingKey or
// LSetIndexOutOfRange, no state change occurs (no TTL touch, no kind change).
```

## Dispatcher additions

`internal/command/commands.go` gains 9 new handlers (`lpush`, `rpush`, `lpop`, `rpop`, `llen`, `lrange`, `lindex`, `lset`, `lrem`). Inserted after the Hash handlers added in Phase 3.1, before `parseDurationSeconds`.

`internal/command/dispatcher.go`'s `Dispatch` switch adds 9 new cases. Writes (`LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LSET`, `LREM`) go through `dispatchWrite`. Reads (`LLEN`, `LRANGE`, `LINDEX`) go directly.

`internal/resp` requires no new constructors; `ArrayOfBulks` already covers `LRANGE` responses.

## Test coverage required for Sub-phase 3.2

### `internal/store/list_test.go` (`package store_test`)

- LPush single + multi (verify argument-order → head order: LPUSH k a b c → list is [c, b, a]).
- RPush single + multi (verify argument-order → tail order: RPUSH k a b c → list is [a, b, c]).
- LPush / RPush on existing string key → ErrWrongType, list not created. Wrong-type with TTL: pre-set string with TTL, attempt LPUSH, assert TTL on the string is unchanged.
- LPush / RPush preserves existing TTL.
- LPop / RPop happy path; empty list returns `(nil, false, nil)`; missing key same.
- LPop / RPop on existing string key → ErrWrongType.
- LLen on missing / populated / wrong-type.
- LRange happy paths covering: full list, empty range (start>stop), negative indices, out-of-range start (e.g. `LRange k 99 99` on a 3-element list returns empty slice), out-of-range stop, single element, missing key (empty slice, nil error).
- LIndex hit / out-of-range / negative index / missing-key / wrong-type.
- LSet happy / missing-key / out-of-range / wrong-type / negative-index.
- **LSet TTL preservation:** pre-set list with TTL via `LPush` + `SetExpireAt(future)`, call `LSet`, assert TTL still observable.
- **LSet no-op overwrite (`old == new` bytes):** at the store level, `LSet k 0 v` on a list whose element 0 already equals `v` MUST return `LSetOK` (no error), MUST NOT modify TTL, MUST NOT change list contents or length. This locks the store contract so future "optimization" cannot silently early-return and skip downstream hooks (AOF append happens at the dispatcher, not the store, but the store contract still says "successful LSet").
- LRem count>0, count<0, count==0; missing-key (returns 0); wrong-type.
- **LRem extreme counts:** `LRem(k, math.MaxInt64, v)` and `LRem(k, math.MinInt64, v)` MUST behave identically to `LRem(k, 0, v)` once the absolute value exceeds list length (remove all matches in chosen direction). Verify on a list with > 1 occurrence of the target value.
- **Binary-safe element values:** at least one push test using `[]byte{0, '\r', '\n', 0xff, 0x00}` as element; verify `LRange`, `LIndex`, `LRem`, `LPop` round-trip the bytes intact.
- Empty-container deletion via LPop/RPop/LREM (verify `Exists==0`, subsequent push creates key with no TTL).
- Replaces-expired-key behavior on LPush / RPush.
- Linearization invariant test (deterministic, package `store_test`):
  - Configuration: `seedList = []int64{1, 2, 3}`, `goroutines = 8`, `opsPerGoroutine = 200`.
  - Each goroutine performs random `LPUSH/RPUSH/LPOP/RPOP/LLEN/LRANGE/LINDEX/LSET/LREM` against a single shared key. **`LSET` and `LINDEX` are explicitly included** to stress index-normalization and "write-then-read same position" consistency.
  - Final-state assertion: `LLen == len(LRange 0 -1)`, every element returned by `LRange` is reachable by `LIndex` at the correct position.
- **List + EXPIRE race invariant test (deterministic, package `store_test`)** (parallel to the Phase 3.1 HDEL/EXPIRE test):
  - `goroutines = 2`, `iterations = 500`. One goroutine repeats `RPUSH key v` then `LPOP key` (one-element churn cycle); the other repeats `EXPIRE key 60`.
  - Asserts no unexpected errors; final state must be one of {key absent + `LLen==0` + `TTL==-2`, key present + `LLen==1` + element value `"v"` + `TTL ∈ {-1, [0,60]}`}. Note: TTL is integer-second-floored, so `0` is admissible at the edge of expiry — same convention used by Phase 3.1's HDEL/EXPIRE race test.
  - Catches torn states (e.g. `LLen==1` but `LIndex(0)` returns nothing).
- Whole-value-replace on kind transition (REQUIRED — both arms):
  - Black-box (`store_test`): `LPush k v`; `Set k "s"`; assert subsequent `LRange k 0 -1` returns `(_, ErrWrongType)`.
  - White-box (`internal/store/internal_test.go`): add `func ListRefForTest(s *Store, key []byte) *list.List` and a test that calls `LPush k v`, asserts non-nil ref + `KindForTest == kindList`; then calls `Set k "s"` and asserts `KindForTest == kindString` AND `ListRefForTest(s, "k") == nil`.

### `internal/command/dispatcher_test.go`

- Each command happy path.
- Wrong arity for each.
- Wrong type for each (using a string key).
- LPUSH / RPUSH with no values (only key) → wrong-arity.
- LRANGE / LINDEX with non-integer args → `-ERR value is not an integer or out of range`.
- LSET on missing key → `-ERR no such key`.
- LSET out-of-range → `-ERR index out of range`.
- LREM with count == 0 / positive / negative — confirm the dispatcher passes the signed count through correctly.
- AOF append rules (using `recordingAppender`):
  - LPUSH/RPUSH appended verbatim on success (no error).
  - LPOP/RPOP appended verbatim when result non-nil; not appended when missing/empty.
  - LSET appended verbatim only on `+OK`; not on `-ERR no such key` / `-ERR index out of range`. **Append also when `old == new` element value (no-op overwrite) — exercise this case explicitly.**
  - LREM appended verbatim only when removed > 0.
  - LLEN/LRANGE/LINDEX never appended.

### `internal/persistence/aof_test.go`

- `TestAOFReplayListRoundTrip`: append a closed sequence of List write commands (covering RPUSH, LSET, and LREM at minimum — LPUSH/LPOP/RPOP exercised by the dedicated tests below) whose final state is non-empty (so the round-trip assertion is meaningful), replay through `command.NewDispatcher(s)` (no appender), assert `Replay` returned `(false, nil)` and the post-state matches the expected list contents.
- `TestAOFReplayListPopEmptyDeletesKey`: a single push frame (LPUSH or RPUSH — implementer's choice) then LPOP of the only element, replay, assert `(false, nil)` and `s.Exists([]byte("k")) == 0`.
- `TestAOFReplayListLremEmptyDeletesKey`: a single push frame plus LREM removing it, replay, assert `(false, nil)` and key absent.
- `TestAOFReplayListTailTruncation`: write a valid push frame (LPUSH or RPUSH) followed by a partially-written LREM frame (truncate mid-bulk), invoke `Replay`; assert `(truncated==true, err==nil)`, the file size equals the offset of the partial frame's start (i.e. the partial bytes were physically removed), and the in-memory state equals the post-push state. Confirms Phase 2 truncation discipline still applies to List frames.

### `tests/integration/list_test.go` (NEW)

- End-to-end RESP roundtrip for each of the 9 commands.
- AOF persistence: list survives restart with intact element order; LSET update visible after restart; LREM applied state visible after restart.
- Wrong-type rejection at the wire: `SET k v` then `LPUSH k x` → `-WRONGTYPE`.
- Hash + List coexistence smoke: `HSET h f v` then `LPUSH l a` then verify both via `HGET` / `LRANGE`.

## Implementation order (within Sub-phase 3.2)

1. Extend `internal/store/value` with the `list *list.List` field. Add `ListRefForTest` helper to `internal/store/internal_test.go`.
2. Implement `LPush` / `RPush` first (forms the basis for all other tests).
3. Implement `LLen` / `LIndex` / `LRange` (read-only helpers used by integration tests).
4. Implement `LPop` / `RPop` (head/tail removal, empty-list deletion).
5. Implement `LSet` / `LRem`.
6. Wire dispatcher commands; add unit + dispatcher AOF tests; integration tests; README.
7. Verification gate.

## Frozen items for Sub-phase 3.2

These items are frozen for the purpose of Phase 3.2 implementation and review. Items marked **(sub-phase only)** are scoped to the 3.2 implementation; later phases may refactor the internal representation as long as the externally-observable command semantics, AOF format, and replay rules remain intact.

- 9-command matrix above. Adding `LPOP key count`, `LMPOP`, `LINSERT`, `LPUSHX/RPUSHX`, etc. is OUT of 3.2.
- **(sub-phase only)** Phase 3.2 internal representation uses `*list.List` from `container/list`. Future sub-phases MAY swap to a quicklist-style or slice-based representation provided they preserve: (a) command semantics, (b) AOF append-rule semantics, (c) replay determinism, (d) WRONGTYPE / TTL / empty-deletion contracts. Tests must remain a black-box describe.
- No new RESP helpers required.
- Negative-index semantics described above are wire-level and inviolate.
- LSET error frames (`-ERR no such key`, `-ERR index out of range`) are exact-match strings.
- `LRem` store-level signature is `LRem(key []byte, count int64, value []byte)` (frozen — int64 is mandatory).
- LSET appends verbatim on `+OK` even when `old == new` element value (no-op).

## Backward compatibility

Sub-phase 3.2 introduces no new wire-level behavior changes for existing string + hash commands. List is purely additive. AOF files written under Phase 3.2 are forward-incompatible with Phase 1/2/3.1 binaries (those binaries would fail-fast on `LPUSH`/`LPOP`/etc. as unknown commands during replay — same forward-compat policy as Phase 3.1).

## Risk and rollout

| Risk | Mitigation |
|------|------------|
| `*list.List` mutation under concurrent reads (no — store lock serializes everything) | Single-lock rule already proven in Phase 3.1; Phase 3.2 reuses it. |
| LRANGE on a very large list builds a huge result slice, hot allocation | Documented operational risk same as HGETALL; future phase can add LIMIT. |
| LREM linear scan O(N) for large lists is a global-lock pinch point — it blocks all other operations on the entire store (cross-key) for the duration of the scan, since all writes share `s.mu`. | Acceptable for Phase 3.2; documented as an operational responsibility (avoid LREM on huge lists in latency-sensitive workloads). Future phase may move to per-shard locking or an encoding that supports indexed scan. |
| LSET on a list with a near-end negative index that becomes out-of-range after concurrent shrink | Single-lock rule prevents this — LSET runs to completion atomically. |
| Negative-index off-by-one bugs | Black-box tests cover full matrix of {neg-start, pos-start} × {neg-stop, pos-stop} × {empty, single, multi}. |

## Success criteria

- All 9 Phase 3.2 commands work end-to-end via `redis-cli`.
- AOF persistence works for List including LPOP/RPOP/LREM-to-empty deletion.
- Existing string + hash + AOF + TTL behavior is byte-for-byte unchanged.
- `go test ./... -race -count=1` is green.
- `go vet ./...` is clean.
- README documents List commands.

## Design decisions (record)

1. `*list.List` from `container/list` chosen over `[][]byte` slice because pop-from-head is O(1) on the linked list and O(N) on a slice.
2. `LPOP key count` / `RPOP key count` deferred — keeps replay-determinism trivial.
3. `LSET` returns three discriminated outcomes via a dedicated `LSetResult` type rather than encoding all into errors, because the dispatcher already maps the outcomes to three different RESP error frames; using a typed enum avoids string-matching error.Error() text.
4. `LRem` uses `int64` count end-to-end (not `int`). The dispatcher parses the RESP integer as `int64` and passes it through to the store unchanged. This sidesteps the 32-bit-platform `int(int64)` truncation hazard and makes `MinInt64`/`MaxInt64` extremes safe (they reduce to "remove all matches in the chosen direction").
5. Negative-index normalization happens in the store layer, not the dispatcher — keeps the API natural for the dispatcher and consistent with how Redis documents these commands.
