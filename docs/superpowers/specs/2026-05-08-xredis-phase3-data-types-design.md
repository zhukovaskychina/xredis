# xredis Phase 3: Multi-type Values (Hash, List, Set, Sorted Set)

Status: Draft for review
Author: xredis
Date: 2026-05-08
Phase: 3 (after Phase 2 AOF Persistence)

## Goals

Extend xredis from a string-only key-value server to a Redis-compatible multi-type server that supports the four classic non-string data types: Hash, List, Set, and Sorted Set. Each type ships as a self-contained sub-phase with its own command handlers, AOF persistence, TTL integration, and WRONGTYPE error semantics, but all four share one cross-cutting architecture defined in this document.

## Non-goals

- Streams, Geo, HyperLogLog, Bitmap-as-type. Out of Phase 3 entirely.
- Keyspace notifications (`__keyspace__@*` channels). Out of Phase 3.
- Encoding-specific optimizations (ziplist / listpack / intset). Phase 3 uses straightforward Go data structures (`container/list`, `map`, custom skiplist) for clarity. Re-tuning is a future phase.
- Client-side caching, RESP3, OBJECT ENCODING introspection.
- Persisting Phase 3 types via RDB. AOF only.

## Sub-phases (executed sequentially)

| # | Sub-phase | Type | Approx. command count |
|---|-----------|------|------------------------|
| 3.1 | `hash` | Hash | 9 commands |
| 3.2 | `list` | List | 9 commands |
| 3.3 | `set` | Set | 8 commands |
| 3.4 | `zset` | Sorted Set | 9 commands |

Each sub-phase ships as one PR-equivalent unit: spec → plan → subagent-driven implementation → integration tests. Later sub-phases reuse the cross-cutting architecture frozen by this document.

This document specifies the cross-cutting architecture in full and Sub-phase 3.1 (Hash) in implementation detail. Sub-phases 3.2 / 3.3 / 3.4 will get their own per-sub-phase design specs that refine the high-level command lists below.

## Cross-cutting architecture

### Value model

`internal/store.value` is extended with a `kind` discriminant and per-type payload fields. Exactly one payload field is populated per `value`; the others are zero-valued.

```go
type kind uint8

const (
    kindString kind = iota // existing
    kindHash               // 3.1
    kindList               // 3.2
    kindSet                // 3.3
    kindZSet               // 3.4
)

type value struct {
    kind      kind
    expiresAt time.Time

    str  []byte            // kindString
    hash map[string][]byte // kindHash
    list *list.List        // kindList (container/list)
    set  map[string]struct{} // kindSet
    zset *zset             // kindZSet (Phase 3.4 internal type)
}
```

**Why a tagged struct:** TTL plumbing (`expiresAt`, `expired`, `hasExpiration`), keyspace mechanics (`map[string]value`), background cleanup (`DeleteExpired`), and EXPIRE/EXPIREAT/TTL/EXISTS/DEL all operate on the same `value` regardless of `kind`. A tagged struct keeps those paths untouched, which is the dominant reason. The trade-offs are explicit:

| Aspect | Tagged struct (chosen) | Sealed interface (rejected) | Per-type maps (rejected) |
|--------|------------------------|------------------------------|--------------------------|
| Per-entry static size on amd64 (estimate) | ~80 B (1) | ~24–48 B (interface header 16 B + small per-kind struct allocated separately) | ~80 B per type-specific value entry + meta map cost |
| TTL/EXISTS/DEL/cleanup code paths | Unchanged from Phase 2 | Must add type switches in every TTL path | Must coordinate across multiple maps |
| Atomicity of kind transitions | Whole-value replace under single lock | Whole-value replace under single lock | Cross-map move; harder to make atomic |
| GC pressure | One allocation per `value`; per-kind container (hash map / list / set / zset) is created lazily on first write of that kind | Two allocations per entry (interface + boxed struct) | Mixed |
| Code readability for new contributors | Single struct, one switch on `kind` | Multiple type assertions scattered | Multiple maps to keep in sync |

(1) Estimate breakdown for amd64: `kind` 1B + 7B padding to 8B align, `time.Time` 24B, `[]byte` slice header 24B, `map[string][]byte` 8B (pointer), `*list.List` 8B, `map[string]struct{}` 8B (pointer), `*zset` 8B → ~80B. Compiler / Go version / alignment may shift this by ±8B. Implementers should add a development-time `unsafe.Sizeof(value{})` assertion in a non-CI test helper to catch unintended growth from future field additions.

The chosen design is **slightly larger per entry** than a sealed interface but wins on code simplicity and TTL-path stability; per-type maps lose on atomicity and complexity. Memory differences are dominated by payload (hash bucket arrays, list nodes, skiplist nodes) once the keyspace is non-trivial. No benchmark is required for Phase 3; if profiling later shows the static overhead matters, switching to a sealed interface is a localized refactor (the keyspace map's value type is the only widespread change).

`value` and `kind` remain unexported. The `kind` constants are not exposed to callers; mismatch detection is exposed only via the `ErrWrongType` sentinel below.

**Whole-value replacement on kind transitions (mandatory):** When any command changes a key's kind (e.g. `SET` over an existing hash, lazy expiration replacing an expired key on `HSET`), the implementation **must construct a fresh `value` and assign it to the keyspace map**, not mutate the existing struct's `kind` and per-type fields in place. This prevents stale payload references from outliving the kind transition. The store API enforces this internally; tests cover it via "old payload no longer reachable after kind transition" assertions on `HSet → SET → HGet` sequences.

### Wrong-type error contract

A new exported sentinel:

```go
package store
var ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
```

Store-level methods that target a specific `kind` (e.g. `HSet`, `LPush`, `SAdd`, `ZAdd`) return `(_, ErrWrongType)` when the key exists with a different `kind`. The dispatcher translates this into the RESP error frame:

```
-WRONGTYPE Operation against a key holding the wrong kind of value\r\n
```

Existing string commands (`SET`, `GET`, `DEL`, `EXISTS`, `EXPIRE`, `EXPIREAT`, `TTL`, `PING`) keep their current behavior:
- `SET` overwrites any existing key regardless of its prior kind (matches Redis).
- `GET` returns `-WRONGTYPE` when the key exists with a non-string kind (new behavior). MVP `GET` previously assumed string-only; this becomes correct as soon as `kindString` is no longer the only kind.
- `DEL`, `EXISTS`, `EXPIRE`, `EXPIREAT`, `TTL` are kind-agnostic and continue to work uniformly.

Lazy TTL precedes type checks: an expired key of any kind is treated as missing. For write commands that create-on-miss (HSET, LPUSH, etc.), that means an expired key is replaced; for read commands it means a not-found result.

### TTL semantics across types

| Operation | Behavior |
|-----------|----------|
| `EXPIRE` / `EXPIREAT` / `TTL` | Work uniformly on any kind. |
| `SET` (string) | Continues to clear TTL on the target key (Redis behavior). |
| Write commands on Hash/List/Set/Sorted Set targeting an existing key | **Preserve TTL** (Redis behavior — `HSET`, `LPUSH`, `SADD`, `ZADD` do not reset expiry). |
| Write commands creating a new key | New key is created with no TTL (`expiresAt = zero time`), as today. |
| Cleanup goroutine | Continues to delete expired entries regardless of kind. |
| Lazy expiration | Continues to fire on any read or write touching the key. |

### AOF integration (Phase 2 contract preserved)

Phase 2's append protocol applies unchanged to Phase 3 commands:

1. The dispatcher takes `appender.Lock()` for every write command before the store mutation, releases it after the optional `Append`.
2. Each Phase 3 write command is added to `dispatchWrite`'s known set.
3. EXPIRE rewrite remains unchanged from Phase 2: positive seconds rewrite to `EXPIREAT`, non-positive to `DEL`.

`EXPIREAT key absUnixSec` works on any kind, identical to `EXPIRE`. No new replay-time error classes are introduced.

**Append-rule precedence:** Each sub-phase declares per-command append rules in its own design document. The cross-cutting default below applies only when a sub-phase declines to declare a rule explicitly. Sub-phase rules override the default; a sub-phase rule and the default may differ for a single command (and Sub-phase 3.1 takes that liberty for `HSET`, see §3.1 AOF append rules).

**Cross-cutting default rules** (used when a sub-phase doesn't declare its own):

| Command class | Default rule |
|---------------|--------------|
| State-changing writes (HSET, HDEL, LPUSH, RPUSH, SADD, SREM, ZADD, ZREM, ZINCRBY) | Append verbatim iff the command returned a non-error result AND a **command-specific "did-mutate" predicate** held. The predicate is defined per command in its sub-phase: count-based for HDEL/SREM/ZREM/SADD/ZADD; "any-field-touched" for HSET; "score-changed" for ZINCRBY (i.e. delta != 0); etc. The predicate must be derivable from the command's own return value (no extra store query). |
| Read-modify-return commands (LPOP, RPOP, SPOP, ZPOPMIN, ZPOPMAX) | Default applies only when **deterministic replay is provable** for that command (see "Replay determinism", below). Sub-phase docs MUST justify the rule used. |
| Read commands | Never append. |
| Container deletion when empty | The store removes the key from the keyspace as part of the same locked operation. The AOF receives the original command; replay reproduces the deletion through the same logic. |

**Replay determinism for read-modify-return commands:** Append-original-command works as a replay-deterministic rule **only** when the popped element is uniquely determined by the prior state of the structure. The matrix:

| Command | Deterministic on append-original? | Rationale | Phase 3 rule |
|---------|------------------------------------|-----------|--------------|
| `LPOP key` / `RPOP key` | Yes | Lists have a defined head/tail order. | Append `LPOP key` / `RPOP key` verbatim when result is non-nil. |
| `LPOP key count` / `RPOP key count` | Yes | Same — first/last `count` elements. | Append verbatim when result is non-nil. |
| `SPOP key` (no count) | **No** — Go map iteration is randomized; the popped member differs per process | Cannot append the original command. | **Sub-phase 3.3 must rewrite as `SREM key <popped-member>`** before append. |
| `SPOP key count` | No (same reason) | Same. | Sub-phase 3.3 rewrites as `SREM key <member1> <member2> ...`. |
| `ZPOPMIN key` / `ZPOPMAX key` | Yes — **only** if Sorted Set tie-break is fixed across all paths (same-score members ordered by lexicographic byte order, matching Redis) | The popped (score, member) pair is determined by the structure's invariant. | Append verbatim when the spec mandates the lexicographic tie-break and tests cover ties. Sub-phase 3.4 must include tie-break tests. |
| `ZPOPMIN key count` / `ZPOPMAX key count` | Yes (same condition) | Same. | Append verbatim under the same tie-break guarantee. |

Sub-phase docs that introduce read-modify-return commands must restate the deterministic-replay rationale or pick the rewrite alternative (like `SPOP → SREM`).

**HSET redundancy bound (informational):** Sub-phase 3.1 chooses to append `HSET` verbatim on every non-error invocation rather than diff-checking field-by-field. The risk is unbounded AOF growth on hot identical writes (since this codebase has no AOF rewrite mechanism in Phase 3). This is documented as a known operational trade-off: AOF size monitoring is the operator's responsibility for Phase 3. A future phase may add `BGREWRITEAOF` or a "value-changed only" rule.

### Concurrency model

Phase 3 keeps a single `sync.RWMutex` on `Store`, but **drops the Phase 1/2 read-lock optimization** for commands that may trigger lazy expiration. The reason: lazy expiration deletes the key on observation of a past `expiresAt`. A `RWMutex` provides no safe upgrade from read to write; staying on `RLock` while deleting is a data race, and a release-and-reacquire window allows another writer to interleave between TOCTOU.

**Single-lock linearization rule (mandatory):** every Hash/List/Set/Sorted Set command — read or write — acquires `mu.Lock()` and performs, in order, all of: lazy expire check + type check + operation + empty-container deletion + return-value materialization (cloning all returned slices before unlock). The lock is released exactly once on the return path. The cleanup goroutine acquires `mu.Lock()` to delete expired keys; it is therefore mutually exclusive with command paths.

The pre-Phase-3 string-only reads (`GET`, `EXISTS`, `TTL`) currently use `Lock` already (see `internal/store/store.go`); no change there. Phase 3 explicitly does not attempt to re-introduce `RLock` for any data-type command. Future read-throughput tuning is out of scope.

**Cloning before unlock:** any read that returns an internal slice/map (like `HGETALL`, `LRANGE`, `SMEMBERS`, `ZRANGE`) clones the result while still holding the lock. References to live structures never escape the lock. Existing `cloneBytes` will be joined by:

```go
func cloneByteSliceSlice(in [][]byte) [][]byte
```

…added in `internal/store` as needed.

### Error message format

All new error frames are RESP simple-error single-line strings, prefixed with the Redis-canonical token:

| Cause | Frame |
|-------|-------|
| Wrong type | `-WRONGTYPE Operation against a key holding the wrong kind of value\r\n` |
| Wrong arity | `-ERR wrong number of arguments for '<cmd>' command\r\n` (existing) |
| Invalid integer | `-ERR value is not an integer or out of range\r\n` (existing) |
| Invalid float (zset only) | `-ERR value is not a valid float\r\n` |

### RESP encoding usage

The existing `internal/resp` already supports SimpleString, Error, Integer, BulkString, NullBulkString, Array. Phase 3 commands use these primitives only.

**Required additions to `internal/resp` (frozen):**

```go
func ArrayOfBulks(items [][]byte) Value   // wraps each item as a bulk-string Value, returns Array Value
func ArrayOfStrings(items []string) Value // same, but accepts string items
```

**Not required:** `NullArray` (`*-1\r\n`). Redis returns an empty array (`*0\r\n`) — not a null array — for `HGETALL`/`HKEYS`/`HVALS`/`SMEMBERS`/`LRANGE`/`ZRANGE` on missing keys. Phase 3 sub-phases MUST return empty arrays for missing-key collection responses. If a future Phase 3 command (e.g. a future blocking variant) needs `*-1\r\n`, that command's sub-phase doc adds the constructor; Phase 3.1–3.4 do not.

### File layout (Phase 3)

```
internal/
  store/
    store.go            (extend value with kind + payloads, add ErrWrongType)
    store_test.go       (kind-agnostic TTL/cleanup tests stay)
    hash.go             (3.1)
    hash_test.go
    list.go             (3.2)
    list_test.go
    set.go              (3.3)
    set_test.go
    zset.go             (3.4 — internal skiplist + map)
    zset_test.go
  command/
    commands.go         (per-sub-phase additions)
    dispatcher.go       (per-sub-phase append-rule additions)
    dispatcher_test.go  (per-sub-phase tests)
  resp/
    types.go            (add ArrayOfBulks/ArrayOfStrings)
    resp_test.go
tests/
  integration/
    hash_test.go        (3.1)
    list_test.go        (3.2)
    set_test.go         (3.3)
    zset_test.go        (3.4)
```

### Frozen for Sub-phase 3.1 (must not be changed by 3.2/3.3/3.4)

- `kind` enum constants (string/hash/list/set/zset) — adding new kinds is permitted, renaming or repurposing existing ones is not.
- `value` struct field set: `kind`, `expiresAt`, `str`, `hash`, `list`, `set`, `zset`. Field types may be refined (e.g. `*list.List` may switch to a custom doubly-linked list internal type), but the field name and the one-of constraint stand.
- `ErrWrongType` sentinel value (`internal/store.ErrWrongType`) and exact wire-level error frame (`-WRONGTYPE Operation against a key holding the wrong kind of value\r\n`).
- `resp.ArrayOfBulks` / `resp.ArrayOfStrings` constructor signatures.
- The dispatcher's write-set registration mechanism (commands listed in `dispatchWrite`'s switch).
- Single-lock linearization rule (write lock around lazy-expire + type-check + op + empty-delete + clone-result).
- Whole-value-replace rule for kind transitions.
- Append-rule precedence (sub-phase rule overrides cross-cutting default).
- AOF determinism matrix for read-modify-return commands.

### Non-frozen (intentionally left to per-sub-phase decisions)

- Final command flag sets within each sub-phase (e.g. `ZADD [NX|XX] [CH] [INCR]` — 3.4 may reduce).
- The internal data structure for List (`container/list` is a starting point; 3.2 may swap for a custom type if needed).
- The skiplist implementation strategy for Sorted Set (3.4 spec finalizes the algorithm and tie-break ordering, then freezes it).
- Property-based / fuzz test usage (3.4 spec selects between Go's native `testing.F` fuzz and a PBT library; CI integration finalized there).

### Out of scope for the cross-cutting design

- Per-type serialization formats (always RESP arrays of bulks).
- Encoding switches (ziplist → hashtable etc.).
- Lock granularity beyond `sync.RWMutex` on `Store`.
- New persistence modes.
- AOF rewrite / `BGREWRITEAOF`.

## Sub-phase 3.1: Hash (this spec)

### Command matrix

| Command | Arity | Returns | State-changing |
|---------|-------|---------|----------------|
| `HSET key field value [field value ...]` | ≥ 4 (must be even args after key) | `:N` (count of newly created fields) | yes |
| `HGET key field` | 3 | `$bulk` or `$-1` | no |
| `HDEL key field [field ...]` | ≥ 3 | `:N` (count actually deleted) | conditional |
| `HEXISTS key field` | 3 | `:0` or `:1` | no |
| `HLEN key` | 2 | `:N` (0 if missing) | no |
| `HKEYS key` | 2 | `*` array of bulks (empty if missing) | no |
| `HVALS key` | 2 | `*` array of bulks (empty if missing) | no |
| `HGETALL key` | 2 | `*` array of (field, value) pairs (empty if missing) | no |
| `HMGET key field [field ...]` | ≥ 3 | `*` array of bulks; per-field `$-1` for missing | no |

### Error rules

- Wrong arity → `-ERR wrong number of arguments for '<cmd>' command`.
- Key exists but `kind != kindHash` → `-WRONGTYPE ...`. Applies to **every** Hash command including read paths (HGET, HEXISTS, HLEN, HKEYS, HVALS, HGETALL, HMGET) and write paths (HSET, HDEL).
- Missing key on read commands → return empty result for collection responses; `:0` for HLEN/HEXISTS; `$-1` for HGET; array of `$-1` (one per field) for HMGET.
- HSET with odd number of field/value args → wrong arity. (`HSET k f` and `HSET k f1 v1 f2` both fail.)
- HDEL with zero fields → wrong arity (must have at least one field).
- HMGET with zero fields → wrong arity.

### Store API additions

A new exported sentinel is added alongside `ErrWrongType`:

```go
package store

// ErrInvalidArgs is returned by store-level methods when the dispatcher passes
// internally-malformed arguments (e.g. unbalanced field/value slices to HSet).
// Dispatcher code MUST validate inputs before calling and is expected never to
// observe this error in production paths. The sentinel exists for defense in
// depth so that a future refactor cannot regress to a panic.
var ErrInvalidArgs = errors.New("store: invalid arguments")
```

`ErrInvalidArgs` applies to any future store-level method whose precondition is checkable in the dispatcher (Phase 3.1 uses it for `HSet`'s `len(fields) == len(values)` check; later sub-phases may reuse it). It is **not** used for protocol-level validation errors like wrong-arity or invalid-integer — those continue to be returned as `-ERR ...` frames by the dispatcher itself.

```go
// HSet inserts or updates fields. Returns the count of newly created fields,
// which is what HSET returns to the client. The values are cloned. Returns
// ErrWrongType if the key exists with a different kind.
func (s *Store) HSet(key []byte, fields [][]byte, values [][]byte) (int, error)

// HGet returns the value for a single field. The returned slice is a clone.
// (value, true, nil) if found; (nil, false, nil) if missing field or key;
// (nil, false, ErrWrongType) on type mismatch.
func (s *Store) HGet(key []byte, field []byte) ([]byte, bool, error)

// HDel deletes named fields. Returns count actually deleted.
// If after deletion the hash is empty, the key is removed from the keyspace.
func (s *Store) HDel(key []byte, fields [][]byte) (int, error)

// HExists reports whether a field exists. (true/false, nil) on success;
// (false, ErrWrongType) on mismatch.
func (s *Store) HExists(key []byte, field []byte) (bool, error)

// HLen returns the number of fields. 0 if the key is missing.
func (s *Store) HLen(key []byte) (int, error)

// HKeys / HVals / HGetAll return cloned slices in unspecified order
// (Go map iteration is random, matching Redis's "no order guarantee").
// Empty slices for missing keys; errors on type mismatch.
func (s *Store) HKeys(key []byte) ([][]byte, error)
func (s *Store) HVals(key []byte) ([][]byte, error)
func (s *Store) HGetAll(key []byte) (fields [][]byte, values [][]byte, err error)

// HMGet returns one entry per requested field, with a parallel found bitmap.
// (values[i], found[i]) where !found[i] means the field is absent.
// Returns ErrWrongType on mismatch. Missing key behaves as "all fields missing".
func (s *Store) HMGet(key []byte, fields [][]byte) (values [][]byte, found []bool, err error)
```

### Lifetime + TTL contract for Hash

- HSET on a missing key creates a new key with `kind = kindHash`, no TTL.
- HSET on an existing Hash key keeps the existing TTL untouched.
- HDEL that empties the hash deletes the key entirely (matches Redis); after restart via AOF replay, the same sequence reproduces this behavior deterministically.
- All Hash commands trigger lazy expiration on the targeted key as their first step (already part of the store's `Get`/`Set`/`Expire` discipline).

### AOF append rules for Hash (sub-phase override)

This sub-phase explicitly **overrides** the cross-cutting default for `HSET`. The override is recorded here per the "append-rule precedence" rule from the cross-cutting design.

| Command | Rule | Source |
|---------|------|--------|
| `HSET` | Append verbatim whenever the command returned no error, regardless of whether any field was a no-op overwrite. | Sub-phase 3.1 override (default would have required diff-check) |
| `HDEL` | Append verbatim only when the returned count > 0. | Cross-cutting default |
| `HGET` / `HEXISTS` / `HLEN` / `HKEYS` / `HVALS` / `HGETALL` / `HMGET` | Never append. | Cross-cutting default (read commands) |

**Rationale for the HSET override:** Diff-checking field-by-field would require the store-level method to return per-field "newly created vs overwrote-with-same-value vs overwrote-with-different-value" status, complicating the API for a benefit (slightly smaller AOF on no-op writes) that does not pay for itself in Phase 3. The unbounded-growth-on-hot-identical-writes risk is documented in the cross-cutting AOF section as an operational responsibility.

### RESP wire-level details

- HGETALL / HKEYS / HVALS return RESP array of bulks. Empty key → empty array `*0\r\n`.
- HGETALL pairs: `[field1, value1, field2, value2, ...]` flat array, ordering undefined.
- HMGET array length must equal the number of requested fields; absent fields are `$-1\r\n` bulk-null markers.
- HLEN, HSET, HDEL return `:N` integers.
- HEXISTS returns `:0` or `:1`.
- HGET returns `$bulk\r\n...\r\n` or `$-1\r\n`.

### Test coverage required for Sub-phase 3.1

Unit tests in `internal/store/hash_test.go`:

- HSet single field, multi field; returned count = newly created.
- HSet on existing string key returns ErrWrongType, store unchanged.
- HSet preserves existing TTL.
- HSet precondition violation (black-box, package `store_test`): call `HSet` with `len(values) != len(fields)` via the public API; assert (a) returned error is `ErrInvalidArgs`, (b) `Exists(key) == 0` if key didn't exist before, or unchanged otherwise. **No panic** in any path.
- HGet found/missing/wrong-type.
- HDel empties key → key removed from keyspace; subsequent EXISTS returns 0; subsequent HSET creates fresh key with no TTL.
- HDel on missing key returns 0 with no error.
- HExists/HLen on missing key.
- HKeys/HVals/HGetAll on missing key returns empty slices and nil error.
- HMGet partial misses.
- Wrong-type on every read command.
- **Linearization invariant test** (deterministic, package `store_test`):
  - Configuration: `seedList = []int64{1, 2, 3}` (three runs per test invocation), `goroutines = 8`, `opsPerGoroutine = 200`.
  - Each test run uses a fixed seed to drive a `math/rand.New(rand.NewSource(seed))` operation generator (`HSET` / `HGET` / `HDEL` / `HEXISTS` / `HLEN` / `HKEYS`).
  - The test maintains its own `operationLog` (a `struct{ mu sync.Mutex; entries []logEntry }` owned by the test, not by the store). Each goroutine, after each store call returns, locks `operationLog.mu` and appends a `logEntry{op, args, returnValues}`. The `operationLog` is sequenced independently of the store's internal lock; it captures the externally-observed return-value sequence.
  - After all goroutines finish, the test computes the expected set of fields by replaying `operationLog.entries` (in append order — note that this ordering corresponds to the test's locking order, NOT necessarily the store's linearization order; the test asserts properties that must hold regardless of which linearization the store chose) and asserts:
    - `HLEN(key) == len(HKEYS(key)) == len(HVALS(key)) == len(HGETALL(key)) / 2`,
    - every field returned by `HKEYS` is reachable by `HGET` and `HEXISTS == 1`,
    - for every field that some goroutine successfully `HSET`-then-not-`HDEL`-d in its own private record, that field is present iff the field's last write-or-delete in the operation log was a write.
  - The test is deterministic per seed and is independent of wall-clock time. Total runtime per seed is bounded by `goroutines * opsPerGoroutine` operations (roughly 1600 ops × 3 seeds; well under 1s even with `-race`).
- Lazy expiration on every Hash command (key with past expire time treated as missing on read; replaced on write).
- Whole-value-replace verification (white-box, package `store` in a new `internal/store/internal_test.go` file): `HSet k f1 v1` to populate hash; capture a Go reference to the keyspace value's `hash` map via a `*_test.go`-only helper (e.g. `func KindForTest(s *Store, key []byte) kind` and `func HashRefForTest(s *Store, key []byte) map[string][]byte` declared in the same internal test file). Call `Set k strval`. Assert (a) `KindForTest` now returns `kindString`, (b) `HashRefForTest` returns nil for that key (the new `value`'s `hash` field is the zero `map[string][]byte`, i.e. nil). This is the **only** test that verifies the implementation discipline directly; an additional black-box sanity check (`HGet returns -WRONGTYPE`) remains in `store_test` for behavioral coverage. The `*_test.go` exports are gated to test builds only and are not part of the public API.
- HDEL race with EXPIRE / cleanup (deterministic, package `store_test`): `goroutines = 2`, fixed iteration count `iterations = 500`. One goroutine repeats `HSET key f v` then `HDEL key f` (empty cycle); the other repeats `EXPIRE key 60` (TTL long enough not to expire mid-test). After both stop, the test asserts the combined post-state invariant:
  - No goroutine returned an unexpected error (`ErrWrongType`, `ErrInvalidArgs`, etc.) on any iteration.
  - At the final observation under a single test-side serialized check: exactly one of (a) key absent: `Exists(key)==0`, `HLen(key)==0`, `TTL(key)==-2`; (b) key present empty (must not occur — empty hash should have been removed): if observed, the test fails; (c) key present with one field: `Exists(key)==1`, `HLen(key)==1`, `HExists(key, "f")==1`, `TTL(key) ∈ {-1, [1, 60]}` depending on whether `EXPIRE` won the last race.
  - The invariant catches mixed/torn states (e.g. `HLen==1` with `HExists("f")==0`) without depending on which linearization order the store chose.

Dispatcher tests in `internal/command/dispatcher_test.go`:

- Each command happy path.
- Wrong arity for each command.
- Wrong type for each command.
- HSET odd-args returns `-ERR wrong number of arguments`.
- HDEL with zero fields returns wrong-arity.
- HMGET with zero fields returns wrong-arity.
- AOF append rules (using `recordingAppender` from Phase 2):
  - HSET appended verbatim on success.
  - HDEL appended only when count > 0.
  - HGET / HEXISTS / HLEN / HKEYS / HVALS / HGETALL / HMGET never append.
  - Wrong-type and wrong-arity errors never append.

Integration tests in `tests/integration/hash_test.go`:

- End-to-end RESP roundtrip for each command via TCP.
- AOF persistence: `HSET`, `HDEL` survive server restart; HDEL-to-empty removes key after restart; existing Hash key retains TTL after `EXPIRE` + restart.
- Wrong-type rejection at the wire: `SET k v` then `HGET k field` returns `-WRONGTYPE`.

### Implementation order (within Sub-phase 3.1)

1. Extend `internal/store.value` with `kind` and `hash` fields. Existing string tests remain green.
2. Add `ErrWrongType` sentinel and audit existing `Get` so that string-only `Get` returns `ErrWrongType` for non-string kinds. Update `Get` callers in `dispatcher.go` to translate the sentinel into `-WRONGTYPE`.
3. Implement `HSet/HGet/HDel/HExists/HLen/HKeys/HVals/HGetAll/HMGet`.
4. Add `resp.ArrayOfBulks` and `resp.ArrayOfStrings` constructors.
5. Wire commands in `internal/command/commands.go` and register write commands in `dispatchWrite`.
6. Add unit + integration + AOF tests. All previously-green tests must remain green.

### Backward compatibility

Existing string semantics are preserved end-to-end. The only observable behavior change is `GET` returning `-WRONGTYPE` when invoked on a key holding a non-string value, which matches Redis and only manifests after Phase 3.1 actually creates non-string keys. `DEL`/`EXISTS`/`EXPIRE`/`TTL`/`PING`/`SET` are unchanged.

## Sub-phase 3.2: List (sketch)

Commands: `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `LINDEX`, `LSET`, `LREM`. (Final command set is finalized in the 3.2 design doc.)

Internal storage: `*list.List` from `container/list`, with `Element.Value = []byte` (cloned). LRANGE/LINDEX/LREM use linear scans, acceptable for MVP.

AOF: LPOP/RPOP appended only when the response is non-nil, with no count argument modification. LREM appended verbatim when returned count > 0.

Empty list after LPOP/RPOP/LREM removes the key from keyspace.

## Sub-phase 3.3: Set (sketch)

Commands: `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SUNION`, `SINTER`, `SDIFF`. (Final command set finalized in the 3.3 design doc.)

Internal storage: `map[string]struct{}`. Member equality is byte-level.

`SUNION`/`SINTER`/`SDIFF` over multiple keys: missing keys are treated as empty sets; wrong-type on **any** input key returns `-WRONGTYPE`. Result sets are materialized in deterministic order (sorted) only if Redis specifies; otherwise iteration order is unspecified.

**SPOP is intentionally deferred** to a follow-up sub-phase (or omitted entirely). Including it would require either:
- The cross-cutting "rewrite append" rule: dispatcher rewrites `SPOP key [count]` as `SREM key <member1> [member2 ...]` before append, with the popped members captured at mutation time. Replay then deterministically reproduces the same final state but not the same popped values.
- An explicit decision that "popped values need not be deterministic across replay" (acceptable only if we expose a "no replay determinism for SPOP" caveat; not in this Phase).

3.3 design doc decides which path; if SPOP ships in 3.3 it MUST follow option 1 with a documented append rewrite.

AOF: SADD/SREM appended only when count > 0. SUNION/SINTER/SDIFF never append (read commands). `SUNIONSTORE`/`SINTERSTORE`/`SDIFFSTORE` are out of scope.

## Sub-phase 3.4: Sorted Set (sketch)

Commands: `ZADD`, `ZREM`, `ZSCORE`, `ZINCRBY`, `ZCARD`, `ZRANGE`, `ZREVRANGE`, `ZRANGEBYSCORE`, `ZRANK`. (Final command set finalized in the 3.4 design doc; `ZADD` flag set `[NX|XX] [CH] [INCR]` may be reduced to a subset.)

Internal storage: a `zset` struct combining `map[string]float64` (member→score O(1) lookups) with a skiplist (rank/score-ordered traversal). Standard Redis-style implementation.

**Mandatory tie-break for 3.4 (frozen):** when two members share a score, ordering is by **lexicographic byte order of the member key** (matching Redis's `cmp_score_member` semantics). This ordering rule applies to: skiplist insertion order, `ZRANGE` / `ZREVRANGE` traversal, `ZRANK` rank computation, and (most importantly) `ZPOPMIN` / `ZPOPMAX` candidate selection. Without this rule, `ZPOPMIN`/`ZPOPMAX` cannot be replay-deterministic and would have to use the SPOP-style rewrite-append rule.

`math.NaN` rejected with `-ERR value is not a valid float`.

AOF: ZADD/ZREM/ZINCRBY appended verbatim when state changed (ZADD/ZREM: count > 0; ZINCRBY: always when not error). ZPOPMIN/ZPOPMAX appended verbatim when result is non-empty (relies on the frozen tie-break rule above for replay determinism). Read commands never append.

3.4's spec must include tie-break tests for: ZADD same score / different members, ZPOPMIN with all-equal scores, ZPOPMAX with all-equal scores, ZRANGE byrank under ties, ZRANK under ties. Property-based / fuzz coverage is decided in the 3.4 spec (Go's `testing.F` is the default unless 3.4 introduces a PBT library).

## Risk and rollout

| Risk | Mitigation |
|------|------------|
| Sub-phase 3.1 changes `GET` to return `-WRONGTYPE` for non-string kinds, theoretically observable to clients | Clients that mix types are already required by the Redis protocol to handle `-WRONGTYPE`. No mitigation needed. |
| `value` struct grows in static size (~80 bytes per entry vs ~24–48 for a sealed-interface variant on amd64) | Documented trade-off in the value-model section. Payload-dominated workloads are unaffected; switching is a localized refactor if profiling later flags it. |
| Sub-phase 3.4 skiplist correctness is the highest-risk Go implementation in the project | Sub-phase 3.4 spec mandates: lexicographic tie-break (frozen here), Go `testing.F` fuzz over insert/delete/rank random sequences cross-checked against a sorted-slice oracle, and replay-determinism tests for ZPOPMIN/ZPOPMAX under ties. |
| AOF unbounded growth on hot identical writes (HSET / ZINCRBY-with-zero-delta etc.) | Documented as known operational limitation for Phase 3; AOF rewrite is out of scope. Operators rely on file-size monitoring. |
| Per-sub-phase scope creep | Each sub-phase freezes its command list in its own design doc; cross-cutting decisions in this document cannot be relaxed by later sub-phases. |
| Lock-stepping every Hash/List/Set/Sorted Set command on a single write lock could become a throughput ceiling | Acceptable for Phase 3 (single-node, per-connection serial). Future phases may add per-shard locks; the linearization-rule wording does not preclude that change as long as the per-key invariants hold. |

## Success criteria

After Sub-phase 3.1 ships:
- All Phase 3.1 commands work end-to-end via `redis-cli`.
- AOF persistence works for Hash including HDEL-to-empty deletion.
- Existing string + AOF + TTL behavior is byte-for-byte unchanged.
- `go test ./... -race -count=1` is green.
- `go vet ./...` is clean.
- README documents Hash commands and any Phase 3-specific behavior.

After all four sub-phases ship:
- xredis supports the canonical Redis MVP command set across five data types.
- One AOF file persists all five types correctly across restarts.

## Design decisions (record)

1. Tagged-struct value model (chosen over sealed interface and per-type maps) for TTL/keyspace simplicity, accepting ~80-byte static per-entry size on amd64.
2. `WRONGTYPE` sentinel in `internal/store`, translated in dispatcher (chosen over per-type errors at wire level) for centralized error handling.
3. HSET appends verbatim on every non-error invocation (chosen over diff-then-append) for store API simplicity; AOF redundancy on hot identical writes is documented as an operational trade-off.
4. Sub-phase order Hash → List → Set → Sorted Set (chosen over alphabetical or "easiest first") for incremental complexity ramp ending with skiplist.
5. AOF rule for read-modify-return commands varies per command:
   - LPOP/RPOP append verbatim when non-nil (lists are deterministically ordered).
   - ZPOPMIN/ZPOPMAX append verbatim when non-empty AND only when the frozen lexicographic tie-break rule is enforced (Sub-phase 3.4 must validate via tie-break tests).
   - SPOP must use the rewrite-append form (`SREM key <popped-members>`) — Go map iteration is non-deterministic, so the original command is not replay-deterministic.
6. Empty-container deletion remains in store-level methods (matches Redis); replay reproduces it through deterministic state transitions.
7. Single-lock linearization rule: every typed command takes the write lock; lazy expiration runs under the same lock as the operation. RWMutex's read mode is intentionally not used by Phase 3 typed commands.
8. Whole-value replacement on kind transitions (no in-place `kind` mutation).
9. Sub-phase 3.1 freezes the cross-cutting decisions (`kind` set, `value` field set, `ErrWrongType`, RESP helpers, dispatcher write-set, single-lock rule, append-rule precedence, replay-determinism matrix); 3.2/3.3/3.4 may add but not redefine these.
10. Store-level precondition violations return an `ErrInvalidArgs` sentinel (defense-in-depth) rather than panicking; the protocol layer must validate first.
11. AOF rewrite is out of scope for all of Phase 3.
