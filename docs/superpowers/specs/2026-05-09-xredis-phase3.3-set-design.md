# xredis Sub-phase 3.3: Set

Status: Draft for review
Author: xredis
Date: 2026-05-09
Phase: 3.3 (after 3.1 Hash, 3.2 List)

## Goals

Add the Set data type to xredis with full AOF persistence integration, WRONGTYPE error semantics across single-key AND multi-key commands, and TTL preservation, without regressing any Phase 1/2/3.1/3.2 behavior.

## Non-goals

- `SPOP` (random pop) — explicitly deferred. The cross-cutting design (Phase 3 spec, "Replay determinism" matrix) shows SPOP requires a dispatcher-level "rewrite as SREM" mechanism that no other Phase 3 command currently uses. We don't introduce it here. Future sub-phase may revisit.
- `SRANDMEMBER` — same family as SPOP (random member); deferred for the same reason (replay determinism).
- `SMOVE` — cross-key atomic move; out of scope for Phase 3.3 (single-key + read-multi-key only).
- `SUNIONSTORE` / `SINTERSTORE` / `SDIFFSTORE` — explicitly out of scope per cross-cutting sketch.
- `SMISMEMBER` (multi-member SISMEMBER) — convenience-only; deferred.
- `SSCAN` — incremental scanning; deferred.

## Sub-phase command matrix

| Command | Arity | Returns | State-changing |
|---------|-------|---------|----------------|
| `SADD key member [member ...]` | ≥ 3 | `:N` (count of newly added) | yes (when N > 0) |
| `SREM key member [member ...]` | ≥ 3 | `:N` (count actually removed) | yes (when N > 0) |
| `SMEMBERS key` | 2 | `*` array of bulks (order unspecified, empty for missing) | no |
| `SISMEMBER key member` | 3 | `:0` or `:1` | no |
| `SCARD key` | 2 | `:N` (0 for missing) | no |
| `SUNION key [key ...]` | ≥ 2 | `*` array of bulks (union of all sets; missing keys treated as empty) | no |
| `SINTER key [key ...]` | ≥ 2 | `*` array of bulks (intersection; any missing/empty key → empty result) | no |
| `SDIFF key [key ...]` | ≥ 2 | `*` array of bulks (first set minus subsequent sets) | no |

This is the **frozen** Sub-phase 3.3 command list. Any of `SPOP`, `SRANDMEMBER`, `SMOVE`, `SMISMEMBER`, `SSCAN`, `SUNIONSTORE`, `SINTERSTORE`, `SDIFFSTORE` belongs to a follow-up sub-phase.

## Cross-cutting architecture compliance

This sub-phase must conform to the cross-cutting decisions frozen in `docs/superpowers/specs/2026-05-08-xredis-phase3-data-types-design.md`:

- Tagged-struct value model with one-of payload — adds a new field `set map[string]struct{}` to `value`.
- `kind` enum already includes `kindSet` (frozen in Phase 3.1). No enum changes.
- Single-lock linearization rule — every Set command takes `s.mu.Lock()` (write lock); lazy expiration runs under the same lock as the operation.
- For multi-key reads (SUNION / SINTER / SDIFF), lazy expiration is checked **for every key** under a single locked critical section. This guarantees a snapshot-consistent read across all participating keys.
- Whole-value-replace on kind transitions.
- ErrWrongType sentinel translated to `-WRONGTYPE Operation against a key holding the wrong kind of value` at the dispatcher.
- Empty-container deletion: when SREM reduces the set to zero elements, the key is removed from the keyspace.

## Value model addition

Append `set map[string]struct{}` to the existing `value` struct. The static per-entry size of `value` grows by ~8 bytes (one map header pointer) when the field is unused.

```go
// internal/store/value.go (after Phase 3.3)
type value struct {
    kind      kind
    expiresAt time.Time

    str  []byte
    hash map[string][]byte
    list *list.List
    set  map[string]struct{}
    // zset to be added in 3.4
}
```

Member byte slices are stored as map keys via `string(member)` (Go's standard pattern). Membership tests use `_, ok := set[string(member)]`. Returns to callers reconstruct `[]byte` via `[]byte(k)` followed by an explicit `cloneBytes`-equivalent (because `[]byte(string)` already produces a fresh allocation; an extra `cloneBytes` would be redundant — the spec calls this out so implementers don't double-clone).

## Internal data structure choice

`map[string]struct{}`:
- O(1) average insert / membership test / delete.
- `struct{}` value uses zero memory per entry (Go map semantics).
- Iteration order is randomized (Go runtime); SMEMBERS / SUNION / SINTER / SDIFF therefore produce results in unspecified order, matching Redis (which also gives no order guarantee for set commands).
- Member equality is byte-level via `string([]byte)` map-key conversion. Equality is over raw byte sequences (no Unicode normalization), matching Redis byte-string keys.

## Lifetime + TTL contract for Set

- `SADD` on a missing key creates a new set key with no TTL.
- `SADD` / `SREM` on an existing set key keeps the existing TTL untouched.
- `SREM` that empties the set deletes the key entirely (matches Redis); after AOF replay, the same `SREM` reaches the same state deterministically.
- `SUNION` / `SINTER` / `SDIFF` are read-only with respect to live (non-expired) participating keys: they NEVER modify the type, members, or TTL of any participating key that is non-expired at the time of the lock acquisition.
- All Set commands trigger lazy expiration on the targeted key(s) as their first step (single-lock linearization rule). Lazy expiration of an already-expired key removes the keyspace entry; this is a cleanup side-effect of the cross-cutting "lazy TTL precedes type checks" rule, not a modification of any live key.
- Wrong-type rejection runs AFTER lazy expiration but BEFORE any operation-specific state change (set member modification, TTL touch on live keys, or production of a result slice). A wrong-type error therefore never modifies a live key, but it MAY have lazily deleted an already-expired key earlier in the same scan.

## AOF append rules (sub-phase rules)

| Command | Rule | Source |
|---------|------|--------|
| `SADD` | Append verbatim ONLY when returned count > 0 (i.e. at least one member was newly added). | Cross-cutting default (state-changing only when something actually changed) |
| `SREM` | Append verbatim ONLY when returned count > 0. | Cross-cutting default |
| `SMEMBERS` / `SISMEMBER` / `SCARD` / `SUNION` / `SINTER` / `SDIFF` | Never append. | Cross-cutting default (read commands) |

Every command that takes a single key + members fits cleanly into Phase 2's locked Append protocol. SUNION / SINTER / SDIFF are read-only — they enter `Dispatch` directly (not through `dispatchWrite`) and never touch the appender.

**Replay determinism (per cross-cutting matrix):**
- `SADD key member ...` and `SREM key member ...` are deterministic on append-original because the appended frame contains the explicit member list.
- The appended frame is the **original verbatim RESP frame received from the client**, including any members that were no-ops during the in-process execution (duplicates within the same SADD call, or members already present). Replay re-dispatches the same frame; the no-op members again do nothing; the surviving members reach the same final set state. This matches the Phase 2 verbatim-append discipline used for HSET / LSET no-op cases.
- This is why Phase 3.3 explicitly excludes `SPOP` and `SRANDMEMBER` — both require either a count argument that survives replay (deterministic) OR a dispatcher rewrite mechanism that no other Phase 3 command uses.
- **Lazy expiration NEVER produces an AOF frame.** Lazy-deletion of an already-expired key during any command (including SUNION/SINTER/SDIFF wrong-type rejection paths) is a runtime-only cleanup; the original `EXPIRE`/`EXPIREAT` frame is already in the log and replay reaches the same expired-then-cleaned state via the recorded TTL.

**Tail-truncation discipline (frozen, inherited from Phase 2):**
- AOF replay reuses Phase 2's `Replay(path string, dispatch Dispatch) (truncated bool, err error)`. When a partial frame is encountered at end-of-file, replay truncates the file in place at the start of the partial frame, logs `"aof: truncated partial tail at offset N"`, and returns `(truncated=true, err=nil)`. In-memory state equals the surviving complete-frame prefix.
- `AOFStrict = true` (existing) escalates partial-frame to startup error, also unchanged.
- Required test: write a sequence of `SADD/SREM` frames followed by a half-written final frame; assert `Replay` returns `(true, nil)`, file size shrinks to the offset of the partial frame's start, and in-memory state equals the surviving prefix.

## Multi-key command semantics (frozen)

`SUNION` / `SINTER` / `SDIFF` accept ≥ 1 key (arity ≥ 2 including the command name). Missing keys are treated as empty sets. The wrong-type policy is:

- For SUNION / SINTER / SDIFF, the dispatcher calls a single store-level method that takes `keys [][]byte` and returns `([][]byte, error)`. The store iterates keys under a single Lock() **in slice-index order** (matching Redis argument order); for each key it runs lazy-expiration first, then a kind check. Wrong-type on **any** participating key returns `(nil, ErrWrongType)` immediately, terminating the iteration. The implementation MUST scan in slice-index order so that the rejection — when observed by tests — is keyed off the first wrong-type position in the parameter list.
- "No state change" precisely means: no live (non-expired) participating key has its type, members, or TTL altered, and no result slice is materialized for the caller. Lazy-expiration deletions of already-expired keys earlier in the scan ARE allowed and are part of the cross-cutting "lazy TTL precedes type checks" discipline.
- The result is materialized as a slice of cloned `[]byte`. Order is unspecified (matching Redis set semantics — sets have no order). Tests sort both sides before comparison purely for assertion stability.

Edge cases:
- SUNION with all missing keys → empty result, `nil` error.
- SINTER with any missing/empty set → empty result (intersection with `∅` is `∅`).
- SDIFF with the first key missing → empty result. With subsequent keys missing/empty → equals the first key.
- All three accept the same key listed multiple times; the result is unchanged (set semantics: duplicate inputs collapse). Lazy-expire on a duplicate key visits the (already-deleted) key on the second visit and observes it as missing — idempotent.
- Empty `keys` slice (defensive store-level contract; the dispatcher's arity check `≥ 2` prevents this from arriving via the wire): `SUnion`, `SInter`, `SDiff` MUST all return `([][]byte{}, nil)`. No panic.

## Wire-level error frames

| Cause | Frame |
|-------|-------|
| Wrong type (any participating key for SUNION/SINTER/SDIFF; the targeted key for single-key commands) | `-WRONGTYPE Operation against a key holding the wrong kind of value\r\n` |
| Wrong arity | `-ERR wrong number of arguments\r\n` (existing constant `errWrongArity`, matching Phase 1/2/3.1/3.2 actual behavior; the cross-cutting Phase 3 overview shows a long-form variant that has never been implemented and is not adopted here for compatibility with shipped sub-phases) |

No new error constants are required.

## Store API additions

```go
package store

// SAdd inserts members into the set keyed by `key`. Returns the count of
// newly-added members (i.e. members not already present). Creates a new set
// when the key is missing or expired. Preserves TTL on existing set keys.
// Returns ErrWrongType if the key exists with a non-set kind.
func (s *Store) SAdd(key []byte, members [][]byte) (int, error)

// SRem removes members from the set. Returns the count of members actually
// removed. If the set becomes empty, the key is removed from the keyspace.
// Returns ErrWrongType on type mismatch. Missing key returns (0, nil).
func (s *Store) SRem(key []byte, members [][]byte) (int, error)

// SMembers returns all members as cloned []byte. Empty slice (NOT nil) for
// missing key. ErrWrongType on type mismatch. Order is unspecified.
func (s *Store) SMembers(key []byte) ([][]byte, error)

// SIsMember reports whether a member is present. (true|false, nil) on success;
// (false, nil) for missing key; (false, ErrWrongType) on type mismatch.
func (s *Store) SIsMember(key []byte, member []byte) (bool, error)

// SCard returns the cardinality. 0 for missing key. ErrWrongType on type mismatch.
func (s *Store) SCard(key []byte) (int, error)

// SUnion returns the union of all named sets. Missing keys are treated as empty.
// Wrong-type on ANY key returns (nil, ErrWrongType); iteration is in
// slice-index order. Order of the result slice is unspecified.
// Members are cloned. Empty `keys` (defensive contract) → ([][]byte{}, nil).
func (s *Store) SUnion(keys [][]byte) ([][]byte, error)

// SInter returns the intersection. Missing/empty key on any input → empty result.
// Wrong-type on ANY key returns (nil, ErrWrongType); iteration in slice-index order.
// Empty `keys` → ([][]byte{}, nil).
func (s *Store) SInter(keys [][]byte) ([][]byte, error)

// SDiff returns the first set minus all subsequent sets. Missing first key
// returns empty result; missing subsequent keys are treated as empty and
// have no effect. Wrong-type on ANY key returns (nil, ErrWrongType); iteration
// in slice-index order. Empty `keys` → ([][]byte{}, nil).
func (s *Store) SDiff(keys [][]byte) ([][]byte, error)
```

All Set methods acquire `s.mu.Lock()` (write lock) for the entire critical section. Read-only methods (SMembers / SIsMember / SCard / SUnion / SInter / SDiff) take the write lock to allow lazy-expiration deletion under the same lock. This is consistent with Phase 3.1 / 3.2 single-lock discipline.

## RESP wire-level details

- SMEMBERS / SUNION / SINTER / SDIFF return RESP array of bulks. Empty/missing set → empty array `*0\r\n`.
- SCARD / SADD / SREM return `:N` integers.
- SISMEMBER returns `:0` or `:1`.

No new RESP constructors required — Phase 3.1 already added `resp.ArrayOfBulks([][]byte) Value`.

## Test coverage required for Sub-phase 3.3

### `internal/store/set_test.go` (`package store_test`)

- `SAdd` single + multi-member; returned count = newly-added (duplicates within the same call count once).
- `SAdd` on existing string key returns `ErrWrongType`; the key still holds the original string AND TTL is unchanged. (Pre-set TTL via `SetExpireAt(future)`; assert `TTL` is unchanged within ±1 second tolerance after the failed SADD.)
- `SAdd` preserves existing TTL on subsequent adds.
- `SAdd` re-adding existing members returns 0 (no error).
- `SAdd` replaces expired-key (use `SetExpireAt(time.Unix(1, 0))` to force expiration; subsequent SADD creates fresh set with no TTL).
- `SAdd` binary-safe member values (`[]byte{0, '\r', '\n', 0xff}`).
- `SAdd` / `SRem` defensive empty-`members` contract: store-level `SAdd(key, nil)` and `SRem(key, nil)` MUST return `(0, nil)` without panicking and without altering keyspace (defensive; arity check on the wire prevents arrival via dispatcher).
- `SRem` happy path; missing-key returns 0; wrong-type returns `ErrWrongType`.
- `SRem` empty-container deletion: SREM removes the only member → key gone (`Exists==0`); subsequent SADD creates fresh key with no TTL.
- `SMembers` happy / missing (empty slice + nil error) / wrong-type.
- `SIsMember` hit / miss / missing-key / wrong-type.
- `SCard` happy / missing / wrong-type.
- `SUnion` 0-key (defensive: empty input → empty result, nil error), 1-key happy, 2-key with overlap, 3-key, all-missing, wrong-type on first key, wrong-type on a middle key, wrong-type on the last key, repeated-key (collapses correctly).
- `SInter` 0-key (defensive: empty input → empty result, nil error), happy with overlap, with disjoint sets (empty result), with missing first key (empty result), with missing middle/last key (empty result; intersection with empty is empty), wrong-type on any key, repeated-key (collapses correctly — same key listed twice yields the same intersection).
- `SDiff` 0-key (defensive: empty input → empty result, nil error), happy (first - second - third), first key missing (empty result), subsequent missing keys (no-op for those), wrong-type on any key, repeated-key (collapses subtractions).
- **Linearization invariant test** (deterministic, package `store_test`):
  - Configuration: `seedList = []int64{1, 2, 3}`, `goroutines = 8`, `opsPerGoroutine = 200`.
  - Each goroutine performs random `SADD/SREM/SISMEMBER/SCARD/SMEMBERS` against a single shared key (single-key only — multi-key SUNION/SINTER/SDIFF are still subject to the single-lock rule and don't add new race surface).
  - Final-state assertion: `SCard == len(SMembers)`, every member returned by `SMembers` is reachable by `SIsMember == true`.
- **Set + EXPIRE race invariant test (deterministic, package `store_test`)**:
  - `goroutines = 2`, `iterations = 500`. One goroutine repeats `SADD k m` then `SREM k m` (one-element churn cycle). Other repeats `EXPIRE k 60`.
  - Asserts no unexpected errors. Final state must be one of {key absent + `SCard==0` + `TTL==-2`, key present + `SCard==1` + `SIsMember(m)==true` + `TTL ∈ {-1, [0, 60]}`}. Catches torn states.
- **Multi-key wrong-type sweep test**: For each of SUNION / SINTER / SDIFF, build 3 sets (s1, s2, s3); convert each one to a string in turn (overwriting that key); verify the corresponding multi-key command rejects with `ErrWrongType` and **does not modify any live (non-expired) participating key** (i.e., the two sets that remained sets are byte-for-byte unchanged, including TTL). Verify by re-reading the original sets afterwards.
- **Multi-key wrong-type with lazy-expired participants**: build keys s1 (set), s2 (set with `SetExpireAt(time.Unix(1,0))` to force expiration), s3 (string). Call `SUnion(s1, s2, s3)`. Assert `(nil, ErrWrongType)`. Assert `Exists(s2) == 0` (lazy-expire ran AND the post-expiration cleanup deleted it). Assert s1 still holds its original members (live key untouched). This proves the spec's "lazy-expiration deletions allowed; live keys untouched" claim.
- **Whole-value-replace on kind transition (REQUIRED — both arms)**:
  - Black-box (`store_test`): `SAdd k m`; `Set k "s"`; assert subsequent `SCard k` returns `(_, ErrWrongType)`.
  - White-box (`internal/store/internal_test.go`): add `func SetRefForTest(s *Store, key []byte) map[string]struct{}` and a test that calls `SAdd []byte("k") m`; asserts non-nil ref + `KindForTest == kindSet`; calls `Set []byte("k") "s"`; asserts `KindForTest == kindString` AND `SetRefForTest(s, []byte("k")) == nil`.

### `internal/command/dispatcher_test.go`

- Each command happy path.
- Wrong arity for each.
- Wrong type for each (single-key form). Use `SET k v` then call each Set command on `k`; assert exact `errWrongTypeMsg` body.
- Multi-key wrong-type for SUNION / SINTER / SDIFF: for **each** of the three commands, dispatch with the wrong-type key positioned at the **first**, **middle**, and **last** index (3 positions × 3 commands = 9 cases). Assert exact `errWrongTypeMsg` body and no AOF append in every case.
- AOF append rules (using `recordingAppender`):
  - SADD/SREM appended verbatim ONLY when count > 0; not appended when no change (re-adding existing / removing missing) or wrong-type.
  - SMEMBERS / SISMEMBER / SCARD / SUNION / SINTER / SDIFF never append (read commands; not routed through `dispatchWrite`).

### `internal/persistence/aof_test.go`

- `TestAOFReplayListSetRoundTrip`: a closing sequence of `SADD a x`, `SADD a y`, `SREM a x`. Replay; assert `(false, nil)` and post-state SMembers equals `{y}`.
- `TestAOFReplaySetRemEmptyDeletesKey`: `SADD a x`, `SREM a x`. Replay; assert `(false, nil)` and `Exists("a") == 0`.
- `TestAOFReplaySetTailTruncation`: write a complete `SADD a x` frame followed by a partial `SREM` frame; assert `(true, nil)`, file truncated to the post-SADD offset, in-memory state shows `SMembers a` returning `{x}`.

### `tests/integration/set_test.go` (NEW)

- End-to-end RESP roundtrip for each of the 8 commands.
- Multi-key end-to-end: SUNION / SINTER / SDIFF over two and three sets via TCP. Compare results as **set equality** — parse the RESP array into a `map[string]struct{}` (or sort both slices and compare element-wise) since Redis specifies no order for set commands.
- AOF persistence: SADD survives restart; SREM applied state visible; SREM-to-empty removes key after restart; existing set retains TTL after `EXPIRE` + restart.
- Wrong-type rejection at the wire: `SET k v` then `SADD k m` returns exact `-WRONGTYPE`. Also `SUNION k other` returns `-WRONGTYPE` when `k` is a string.
- Hash + List + Set coexistence: HSET h f v + RPUSH l a + SADD s m → all three keys visible via their respective read commands.

## Implementation order (within Sub-phase 3.3)

1. Extend `internal/store/value` with the `set map[string]struct{}` field. Add `SetRefForTest` helper to `internal/store/internal_test.go`.
2. Implement `SAdd` / `SRem` / `SMembers` / `SIsMember` / `SCard` (single-key methods).
3. Implement `SUnion` / `SInter` / `SDiff` (multi-key reads).
4. Wire dispatcher commands; add unit + dispatcher AOF tests; integration tests; README.
5. Verification gate.

## Frozen items for Sub-phase 3.3

These items are frozen for the purpose of Phase 3.3 implementation and review. Items marked **(sub-phase only)** are scoped to the 3.3 implementation; later phases may refactor the internal representation as long as the externally-observable command semantics, AOF format, and replay rules remain intact.

- 8-command matrix above. Adding `SPOP`, `SRANDMEMBER`, `SMOVE`, `SMISMEMBER`, `SSCAN`, `SUNIONSTORE/SINTERSTORE/SDIFFSTORE` is OUT of 3.3.
- **(sub-phase only)** Phase 3.3 internal representation uses `map[string]struct{}`. Future sub-phases MAY swap to a hash-set / dense-int-set / specialized representation provided they preserve: (a) command semantics, (b) AOF append-rule semantics, (c) replay determinism, (d) WRONGTYPE / TTL / empty-deletion contracts.
- No new RESP helpers required.
- For SUNION/SINTER/SDIFF, the store iterates keys in slice-index order under a single Lock; the first wrong-type key terminates iteration with `(nil, ErrWrongType)`; live (non-expired) participating keys are NOT modified; already-expired keys earlier in the scan MAY have been lazily deleted (per the cross-cutting "lazy TTL precedes type checks" rule). (Single-key commands check the targeted key only.)
- SREM that empties the set deletes the key.
- Member iteration order is unspecified (Redis set semantics; sets are unordered); tests sort results before comparison for assertion stability.
- AOF append predicate (formal): a frame is appended ONLY when the command both (a) succeeded without error AND (b) caused at least one observable change to keyspace contents (member added or removed, or key created/deleted).

## Backward compatibility

Sub-phase 3.3 introduces no new wire-level behavior changes for existing string + hash + list commands. Set is purely additive. AOF files written under Phase 3.3 are forward-incompatible with Phase 1/2/3.1/3.2 binaries (those binaries would fail-fast on `SADD`/`SREM` as unknown commands during replay — same forward-compat policy as prior sub-phases).

## Risk and rollout

| Risk | Mitigation |
|------|------------|
| Multi-key SUNION/SINTER/SDIFF under the global lock blocks all other operations on the entire store for the duration of the scan | Documented operational responsibility (avoid huge SUNION on latency-sensitive workloads). Future phase may split into per-shard locks. |
| SMEMBERS on a very large set builds a large result slice (hot allocation) | Documented; same as HGETALL/LRANGE risk. |
| Multi-key wrong-type may be subtle if the wrong-type key sits in the middle of the input list — implementation must NOT return any partial result slice and must NOT modify any live participating key | Spec mandates the "scan in slice-index order; first wrong-type returns `(nil, ErrWrongType)`; live participating keys unchanged; already-expired keys earlier in the scan may be lazily cleaned up" rule. Tests cover wrong-type at first / middle / last position, plus a "wrong-type after lazy-expire deletes" case to confirm the lazy-cleanup intent. |
| `[]byte → string([]byte)` map-key conversion: implementations might be tempted to optimize by reusing a backing array (unsafe). | Spec mandates the canonical Go pattern (`set[string(member)] = struct{}{}`); reads reconstruct via `[]byte(k)`. No `unsafe` aliasing. |
| Multi-key set commands take O(sum of cardinalities) time. | Acceptable for Phase 3.3; documented. |

## Success criteria

- All 8 Phase 3.3 commands work end-to-end via `redis-cli`.
- AOF persistence works for Set including SREM-to-empty deletion.
- Existing string + hash + list + AOF + TTL behavior is byte-for-byte unchanged.
- `go test ./... -race -count=1` is green.
- `go vet ./...` is clean.
- README documents the 8 Set commands and links to the Phase 3.3 design doc.

## Design decisions (record)

1. `map[string]struct{}` chosen over `[]string` slice or sorted tree: O(1) ops, native Go idiom, zero per-entry value overhead.
2. SPOP / SRANDMEMBER deferred to keep replay determinism trivial. The cross-cutting design already documented this; we don't introduce a new "dispatcher rewrite" mechanism here.
3. SUNION/SINTER/SDIFF return slices in unspecified order. Tests compare results after sorting; integration tests build a `respCommandReadStringSet` helper that parses the RESP array into a `map[string]struct{}` for set-equality assertions, mirroring Redis client conventions.
4. Wrong-type rejection on multi-key commands halts at the first wrong-type key under the lock. The store has not yet allocated the result slice and has not modified any **live (non-expired) participating key's** type, members, or TTL; lazy-expiration deletions of already-expired keys earlier in the scan ARE allowed (per the cross-cutting "lazy TTL precedes type checks" discipline) and produce no AOF frames.
5. No new error constants. WRONGTYPE and wrong-arity are sufficient.
