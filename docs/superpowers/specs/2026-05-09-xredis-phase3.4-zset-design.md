# xredis Sub-phase 3.4: Sorted Set (ZSet)

Status: Draft for review
Author: xredis
Date: 2026-05-09
Phase: 3.4 (after 3.1 Hash, 3.2 List, 3.3 Set)

## Goals

Add the Sorted Set (ZSet) data type to xredis with full AOF persistence integration, WRONGTYPE error semantics, TTL preservation, deterministic same-score lexicographic tie-break, and **conditionally** replay-deterministic `ZPOPMIN` / `ZPOPMAX` (the conditionality stems from a deliberate AOF size trade-off — see §"AOF integration / Append rules" and §"Replay determinism (formal)"), without regressing any Phase 1 / 2 / 3.1 / 3.2 / 3.3 behavior.

## Non-goals

- `ZADD` flags (`NX`, `XX`, `CH`, `INCR`) — explicitly deferred. Only the bare form `ZADD key score member [score member ...]` is supported in 3.4. A future sub-phase may revisit (most likely starting with `NX`).
- `ZUNIONSTORE` / `ZINTERSTORE` / `ZDIFFSTORE` — multi-key writes are out of Phase 3 entirely.
- `ZLEXCOUNT` / `ZRANGEBYLEX` / `ZREVRANGEBYLEX` — lexicographic ranges are out of 3.4 (only score and index ranges are in scope).
- `ZRANGESTORE` (Redis 6.2+ unified range with destination) — out of scope.
- `ZSCAN` — incremental cursor scanning; deferred.
- `ZMSCORE`, `ZRANDMEMBER`, `ZDIFF`/`ZUNION`/`ZINTER` (read-only multi-key, no `STORE`) — deferred.
- `BZPOPMIN` / `BZPOPMAX` — blocking variants; out of scope (no blocking infra in xredis).
- Encoding-specific optimizations (listpack-style small-zset). 3.4 always uses skiplist + map.

## Sub-phase command matrix

| # | Command | Arity | Returns | State-changing |
|---|---------|-------|---------|----------------|
| 1 | `ZADD key score member [score member ...]` | ≥ 4 AND `(argc-2) % 2 == 0` | `:N` (count of NEWLY ADDED members; pure score updates excluded) | conditional (when N > 0) |
| 2 | `ZREM key member [member ...]` | ≥ 3 | `:N` (count actually removed) | conditional (when N > 0) |
| 3 | `ZSCORE key member` | 3 | `$bulk` (formatted score) or `$-1` | no |
| 4 | `ZINCRBY key delta member` | 4 | `$bulk` (formatted new score) | yes |
| 5 | `ZCARD key` | 2 | `:N` (0 for missing) | no |
| 6 | `ZRANGE key start stop [WITHSCORES]` | 4 or 5 | `*` array of bulks | no |
| 7 | `ZREVRANGE key start stop [WITHSCORES]` | 4 or 5 | `*` array of bulks | no |
| 8 | `ZRANGEBYSCORE key min max [WITHSCORES]` | 4 or 5 | `*` array of bulks | no |
| 9 | `ZRANK key member` | 3 | `:N` (0-based) or `$-1` | no |
| 10 | `ZPOPMIN key [count]` | 2 or 3 | `*` array `[member, score, ...]`; empty `*0` for missing/empty | conditional |
| 11 | `ZPOPMAX key [count]` | 2 or 3 | `*` array `[member, score, ...]`; empty `*0` for missing/empty | conditional |

This is the **frozen** Sub-phase 3.4 command list.

## Cross-cutting architecture compliance

This sub-phase conforms to the cross-cutting decisions frozen in `docs/superpowers/specs/2026-05-08-xredis-phase3-data-types-design.md`:

- Tagged-struct value model with one-of payload — the cross-cutting design freezes the field name as `zset *zset`. **If the current branch's `internal/store/value.go` does not yet contain this slot, Sub-phase 3.4 MUST add it now using that exact name and type; no alternative field shape is allowed.**
- `kind` enum already includes `kindZSet` (frozen since 3.1). No enum changes.
- Single-lock linearization rule — every ZSet command (read or write) acquires `s.mu.Lock()`; lazy expiration runs under the same lock.
- Whole-value-replace on kind transitions.
- `ErrWrongType` sentinel translated to `-WRONGTYPE Operation against a key holding the wrong kind of value` at the dispatcher.
- Empty-container deletion: when `ZREM` / `ZPOPMIN` / `ZPOPMAX` reduces the zset to zero members, the key is removed from the keyspace.
- Score tie-break: members with equal score are ordered by **byte-wise lexicographic comparison of the member key** (`bytes.Compare`), matching Redis. This rule is frozen in the cross-cutting design and re-asserted here as the foundation of `ZPOPMIN` / `ZPOPMAX` replay determinism (subject to the §"Replay determinism (formal)" caveat below).

## Value model wiring

Sub-phase 3.4 ensures `internal/store/value.go` contains the frozen `zset *zset` slot, adding it if absent in this branch. No alternative field shape (e.g. embedding the zset by value, or splitting into `zsetScores`/`zsetSkiplist`) is permitted.

```go
// internal/store/value.go (after Phase 3.4)
type value struct {
    kind      kind
    expiresAt time.Time

    str  []byte
    hash map[string][]byte
    list *list.List
    set  map[string]struct{}
    zset *zset
}
```

The static per-entry size of `value` does not grow further beyond the slot already reserved by the cross-cutting design (~8 bytes for the pointer slot, regardless of whether `kind == kindZSet`).

## Internal data structure

### `zset` type (private, package `store`)

```go
// zset is the internal sorted-set container. Single source of truth for
// scores is `scores`; the skiplist holds member keys ordered by
// (score, member-bytes-lex) and references scores via the same map.
type zset struct {
    scores map[string]float64 // member -> score (single source of truth)
    sl     *skipList          // ordered (score, member) index
}
```

- **Single source of truth for scores**: `scores` map. The skiplist stores only the member key in each node; comparison during traversal looks up the score from `scores`. This avoids drift between two redundant copies on `ZINCRBY` updates.
- **Member equality**: byte-level (`map[string]float64` keying by `string(member)`).
- **Insertions / deletions / updates always touch BOTH `scores` and `sl`**; the type's invariants are private but tested via white-box helpers in `internal_test.go`.

### `skipList` type (private, package `store`)

A Pugh-style skiplist with the following frozen invariants:

- Probabilistic level-up: `p = 0.25`, `maxLevel = 32` (matches Redis defaults; gives expected O(log N) lookups, inserts, and deletes).
- Each node stores `member string`, `level int`, and `forward [level]nodeLink` where `nodeLink = { next *node, span uint32 }`.
  - `span` is the number of in-list elements skipped from this node to the next at this level. Required for O(log N) `ZRANK`.
- A header sentinel node holds the maximum level; `tail` pointer at the back enables O(1) `ZPOPMAX` via the bottom level's reverse traversal.
- **Deterministic randomness for level-up**: each `*skipList` owns a private `*rand.Rand` seeded once at construction (`rand.New(rand.NewSource(seed))`). The seed defaults to `time.Now().UnixNano()` in production. Tests that pin replay determinism MUST construct skiplists with a known seed via a test-only constructor (`newSkipListWithSeed(seed)`); this constructor is gated to `_test.go` and is NOT exported.
- **Reverse traversal**: implemented by following the bottom-level `forward[0]` chain plus a back-pointer (`backward *node`) maintained on the bottom level only. This keeps `ZRANGE/ZREVRANGE` symmetric without a doubly-linked structure throughout.

### Comparison function (frozen)

```go
// less reports whether (s1, m1) < (s2, m2) in the frozen total order:
//   primary:   s1 < s2 (IEEE-754 numeric, NaN never present in the index)
//   tiebreak:  bytes.Compare([]byte(m1), []byte(m2)) < 0
func less(s1 float64, m1 string, s2 float64, m2 string) bool {
    if s1 != s2 {
        return s1 < s2
    }
    return m1 < m2 // Go string < is byte-wise; equivalent to bytes.Compare
}
```

NaN scores are rejected at the API boundary (`ZAdd` / `ZIncrBy`) and never enter `scores` or the skiplist. ±Inf scores are rejected at the same boundary (see "Score validation" below).

### Why skiplist + map (chosen over alternatives)

| Aspect | skiplist + map (chosen) | sorted slice + map (rejected) | balanced BST + map (rejected) |
|--------|--------------------------|------------------------------|--------------------------------|
| Insert / delete / update | O(log N) expected | O(N) | O(log N) |
| Index range / `ZRANK` | O(log N) via spans | O(1) for index access | O(log N) but requires augmented sizes |
| Same-score tie-break | Native via comparator | Native (sort.Slice with comparator) | Native |
| Implementation complexity | Moderate; one new type with well-known algorithm | Trivial but quadratic | Higher; rotations and rebalancing |
| Replay determinism for `ZPOPMIN`/`ZPOPMAX` | Yes (deterministic given the frozen order) | Yes | Yes |
| Memory per element | ~node overhead + log(N) forward pointers | One slice slot | Node overhead + 2 pointers + balance metadata |

The skiplist matches the Redis algorithm at the conceptual level (we don't claim line-by-line parity), is well-documented, and the spans-for-rank trick is standard. A future phase may swap to a B-tree if profiling demands; the swap is local to `internal/store/zset.go` because no other package imports `*skipList` or its concrete node type.

## Score validation (frozen)

Every score that enters the index must pass `validScore(f float64) bool`:

```go
func validScore(f float64) bool {
    return !math.IsNaN(f) && !math.IsInf(f, 0)
}
```

- `ZADD` rejects NaN with `-ERR value is not a valid float`. ±Inf input is also rejected with the same error frame (Redis differs slightly here — vanilla Redis allows `+inf`/`-inf` literals via `ZADD`. We deliberately reject them to keep `ZINCRBY` overflow handling symmetric and the index free of non-finite values; this divergence is recorded in "Design decisions" below).
- `ZINCRBY` computes `newScore = oldScore + delta`. If the resulting `newScore` fails `validScore` (i.e. is NaN or ±Inf), the command returns `-ERR value is not a valid float` AND the index is unchanged (no member created, no existing score changed, no TTL touched).
- The dispatcher parses score strings via `strconv.ParseFloat(s, 64)`. The literals `inf` / `-inf` / `+inf` / `nan` (case-insensitive — `ParseFloat` accepts these) parse successfully into the corresponding non-finite floats and are rejected by `validScore` as above. The error frame is the canonical `-ERR value is not a valid float`.

## Score string formatting (frozen for wire output)

`FormatScore(f float64) []byte`, exported from package `internal/store`, is the SOLE function used for ALL wire-output scores. This is a hard contract: there is exactly one implementation entry point named `FormatScore`; private wrappers in either `internal/store` or `internal/command` are forbidden.

```go
// FormatScore returns the canonical wire representation of a score:
//   - the special value -0.0 is normalized to "0" (no negative-zero on the wire).
//   - integer-valued finite floats with abs(f) < 2^53 render WITHOUT a decimal
//     point ("42", "-1"). The 2^53 bound is the largest exactly-representable
//     integer in float64; beyond it, math.Trunc loses precision and falling back
//     to 'g' formatting is safer.
//   - other finite floats (including |f| >= 2^53 and non-integer values) render
//     via strconv.FormatFloat(f, 'g', -1, 64), which produces the shortest
//     representation that round-trips through ParseFloat.
//   - non-finite floats are not expected at wire output (they cannot enter the
//     index per validScore). Defensive fallback: "+inf" / "-inf" / "nan".
func FormatScore(f float64) []byte
```

**Frozen formatting rules (must be tested in `FormatScore` unit tests):**
- `FormatScore(0.0)` → `"0"`
- `FormatScore(-0.0)` → `"0"` (normalized — no leading `-`)
- `FormatScore(42.0)` → `"42"`
- `FormatScore(-1.0)` → `"-1"`
- `FormatScore(3.14)` → `"3.14"`
- `FormatScore(math.Pow(2, 53))` → uses `'g'`, NOT integer form. The boundary value `|f| == 2^53` is intentionally treated as `'g'` (the integer-form branch is `|f| < 2^53`, strict-less); this is a conservative choice to keep the integer-form path entirely within exactly-representable integers.
- `FormatScore(1e20)` → `"1e+20"` (uses 'g' because |f| >= 2^53)
- `FormatScore(math.MaxFloat64)` → `"1.7976931348623157e+308"`

**Single-source-of-truth invariant** (NORMATIVE):
- Every score that is rendered to the wire as a RESP score payload — `ZSCORE`, `ZINCRBY`, `ZRANGE WITHSCORES`, `ZREVRANGE WITHSCORES`, `ZRANGEBYSCORE WITHSCORES`, `ZPOPMIN`, `ZPOPMAX` — MUST go through this single `FormatScore` function. The store layer does NOT bypass it (per the `ZPopMin` API contract above).
- Score values MUST NOT appear in any other RESP payload. Specifically, error frames (`-ERR ...`, `-WRONGTYPE ...`) MUST NOT embed `FormatScore`-produced score strings. The complete enumeration of "score-rendering RESP paths" is the seven commands listed above; any future addition of another score-rendering command MUST route through `FormatScore` too.
- Cross-command consistency is asserted in `TestZSetScoreFormatCrossCommandConsistency`.

**Implementation location (NORMATIVE — resolves cross-package dependency):**
- `FormatScore` is defined in `internal/store` (e.g. `internal/store/format_score.go`) and is the package's only exported score-formatting function. **Enforcement: spec-only / code-review enforced** — the cross-command consistency test catches output drift but does not catch "two implementations producing identical bytes today but drifting tomorrow." Reviewers must reject any new private wrapper.
- Rationale: the store's `ZPopMin` / `ZPopMax` return formatted score bytes (per their API contract), so the function MUST be reachable from `internal/store`. The dispatcher (`internal/command`) already imports `internal/store` (it calls `Store` methods), so it can call `store.FormatScore` without introducing a new import edge or a circular dependency. A dedicated `internal/format` or `internal/scorewire` shim is rejected as overkill (one function, one consumer-pair).
- Dispatcher code rendering scores (e.g. `ZSCORE`, `ZRANGE WITHSCORES`) MUST call `store.FormatScore` directly. No private wrapper in either package; no parallel implementation in the command package. **Enforcement: spec-only / code-review enforced** (same rationale as above).

`FormatScore` is used for **wire output only**. AOF frames are the original RESP bytes received from the client; AOF storage is independent of `FormatScore` (see "AOF integration" below).

## Lifetime + TTL contract for ZSet

- `ZADD` on a missing key creates a new zset with no TTL.
- `ZADD` / `ZREM` / `ZINCRBY` / `ZPOPMIN` / `ZPOPMAX` on an existing zset key keeps the existing TTL untouched (Redis behavior).
- `ZREM` / `ZPOPMIN` / `ZPOPMAX` that empties the zset deletes the key entirely; after AOF replay, the same sequence reaches the same state deterministically.
- All ZSet commands trigger lazy expiration on the targeted key as their first step (single-lock linearization rule). Lazy expiration of an already-expired key removes the keyspace entry; this is a cleanup side-effect of the cross-cutting "lazy TTL precedes type checks" rule.
- Wrong-type rejection runs AFTER lazy expiration but BEFORE any operation-specific state change.

## AOF integration

### Append rules (sub-phase rules)

| Command | Rule | Source |
|---------|------|--------|
| `ZADD` | Append verbatim ONLY when the returned count of NEWLY ADDED members is > 0. **Pure score updates (member already present, score changes) DO NOT append.** | Sub-phase override |
| `ZREM` | Append verbatim ONLY when the returned count > 0. | Cross-cutting default |
| `ZINCRBY` | Append verbatim whenever the command returned no error. (Includes `delta == 0` no-ops.) | Sub-phase decision |
| `ZPOPMIN` / `ZPOPMAX` | Append verbatim ONLY when the result is non-empty (at least one member popped). Missing/empty key → no append. | Cross-cutting default for read-modify-return commands, justified by the frozen tie-break (see below) |
| `ZSCORE` / `ZCARD` / `ZRANGE` / `ZREVRANGE` / `ZRANGEBYSCORE` / `ZRANK` | Never append. | Cross-cutting default (read commands) |

**`ZADD` pure-update non-append decision (justified):**
- Redis appends `ZADD` verbatim regardless of whether scores changed. We deliberately diverge to control AOF growth on hot-update workloads (e.g. leaderboards that re-`ZADD` the same members many times per second).
- **Trade-off**: between two consecutive `fsync`-included writes, a pure score update is durable in the in-memory index but absent from AOF. If the process crashes after the in-memory update but before the next state-changing AOF frame, replay will not re-apply that update.
- **Replay consequence (explicit, accepted by 3.4):** the divergence is NOT limited to "older score on a single member." Because `ZPOPMIN` / `ZPOPMAX` victim selection depends on the live `(score, member)` ordering, a skipped pure-update can change which member is popped under replay versus original execution. Concretely:
  - Original: `ZADD k 1 a 2 b` (appended) → `ZADD k 3 a` (pure update, NOT appended) → `ZPOPMIN k` (appended) — original pops `b` (smallest is `b @ 2`); survivor is `a @ 3`.
  - Replay: frame 1 → frame 2 (`ZPOPMIN k`) — replay sees `a @ 1, b @ 2`; pops `a` (smallest); survivor is `b @ 2`.
  - The surviving keyspace contents and member set both differ. This is an accepted durability trade-off for 3.4 to keep AOF growth bounded; operators are expected to understand it. The witness test `TestAOFReplayZAddPureUpdateCanShiftPopVictim` (see §Testing) makes the behavior explicit.
- **Alternative considered (rejected)**: append `ZADD` verbatim on every successful invocation. Cost: unbounded AOF growth on hot identical writes (the same operational concern documented for `HSET` in Phase 3.1). 3.4 prefers the bound; future phases with `BGREWRITEAOF` may revisit.

**`ZINCRBY` always-append (delta == 0 included)**: a `ZINCRBY k 0 m` is a legitimate keyspace observation point (it asserts existence and reads the current score back to the client), and is rare in practice. Always-append keeps the rule trivial; the AOF cost is acceptable.

**`ZPOPMIN` / `ZPOPMAX` verbatim-append (justified, with explicit conditional caveat):**
- Per the cross-cutting "Replay determinism" matrix, append-original-command works for read-modify-return commands when the popped element is uniquely determined by the prior structure state.
- The frozen `(score, member-bytes-lex)` tie-break makes the popped element uniquely determined **for any given live structure state**: for any non-empty zset, `ZPOPMIN` removes the unique smallest `(score, member)` pair; `ZPOPMAX` removes the unique largest. With `count > 1`, the first `count` pops in order remove a uniquely-determined sequence.
- Empty result (`*0`) on missing/empty zset: no AOF frame.
- **Conditional guarantee (per §"Replay determinism (formal)" below)**: replay re-dispatches `ZPOPMIN k 3` against the post-replay structure state. When that state is byte-identical to the original execution's pre-pop state, the popped sequence is identical. When earlier `ZADD` pure-updates were skipped from AOF and they shifted the ordering, the popped sequence diverges — see the accepted trade-off above.

### Score in AOF frames

AOF stores **the original RESP bytes from the client**. Therefore:
- `ZADD k 3.14 m` and `ZADD k 3.140 m` produce different bytes in AOF; both replay to the same in-memory score `3.14`. This is irrelevant to correctness.
- `ZINCRBY` frames contain the client-supplied delta string, not the computed new score. Replay recomputes `newScore = oldScore + delta` from the original bytes.
- `ZPOPMIN` / `ZPOPMAX` frames contain only the original command (`ZPOPMIN k 2`); the popped (member, score) pairs are NOT serialized into the frame. Replay re-derives them by re-running the command.

`FormatScore` is therefore confined to wire output. AOF format and `FormatScore` have no coupling. This is a deliberate decoupling: the wire format may evolve (e.g. add `nan`/`inf` representation) without invalidating any AOF file.

### Tail-truncation discipline (frozen, inherited from Phase 2)

- AOF replay reuses Phase 2's `Replay(path string, dispatch Dispatch) (truncated bool, err error)`. When a partial frame is encountered at end-of-file, replay truncates the file in place at the start of the partial frame, logs `"aof: truncated partial tail at offset N"`, and returns `(truncated=true, err=nil)`. In-memory state equals the surviving complete-frame prefix.
- `AOFStrict = true` (existing) escalates partial-frame to startup error, also unchanged.
- Required test: write a sequence of complete `ZADD` / `ZINCRBY` frames followed by a half-written final `ZREM` frame; assert `Replay` returns `(true, nil)`, file size shrinks to the offset of the partial frame's start, and in-memory state equals the surviving prefix.

### Replay determinism (formal)

The replay determinism guarantee for 3.4 is **conditional**, not unconditional. The conditions are stated explicitly here so reviewers and operators know exactly when replay reproduces original execution byte-for-byte.

**Per-command guarantees** — assuming the structure state immediately before the command is byte-identical across original execution and replay (a structural assumption examined below):

- `ZADD key score member [...]`: deterministic. Absolute scores supplied by the client; member identity is byte-equal.
- `ZREM key member [...]`: deterministic. Absolute member identity.
- `ZINCRBY key delta member`: deterministic. `newScore = oldScore + delta` is fully determined by the byte-identical pre-state and the recorded delta.
- `ZPOPMIN key [count]` / `ZPOPMAX key [count]`: deterministic. The frozen `(score, member-bytes-lex)` total order makes the popped sequence unique given the pre-state.

**Structural state assumption (this is where 3.4's accepted divergence enters):** the per-command guarantees above hold **only when the structure state at each replay step matches the original execution's state at the same logical position in the command stream.** The cross-cutting AOF discipline guarantees this **except for ZSet writes that are intentionally not appended**. The only such write in 3.4 is **`ZADD` pure-score-update** (member already present, score changes — see §"AOF integration / Append rules"). When such a skipped pure-update altered ordering before a recorded `ZPOPMIN`/`ZPOPMAX`, the `ZPOPMIN`/`ZPOPMAX` will pop a different victim under replay, and survivor sets diverge.

**This is an accepted, witnessed divergence**, not a bug. It is the explicit cost of the "pure-update non-append" trade-off. The witness test `TestAOFReplayZAddPureUpdateCanShiftPopVictim` (see §Testing) locks the behavior so any future implementation change that silently restores unconditional determinism (or further weakens it) will fail the test.

**Lazy expiration NEVER produces an AOF frame.** Lazy-deletion of an already-expired key during any command is runtime-only; replay reaches the same state via the recorded `EXPIRE` / `EXPIREAT` frame and the elapsed-time logic in `Replay`. This does NOT introduce any new divergence beyond what the cross-cutting design already documented.

## Wire-level error frames

| Cause | Frame |
|-------|-------|
| Wrong type | `-WRONGTYPE Operation against a key holding the wrong kind of value\r\n` |
| Wrong arity (any ZSet command) | `-ERR wrong number of arguments\r\n` (existing constant `errWrongArity`, matching shipped Phase 1/2/3.x behavior) |
| Score parse failure (non-numeric, non-`inf`/`nan` literal) | `-ERR value is not a valid float\r\n` |
| Score = NaN or ±Inf at API entry | `-ERR value is not a valid float\r\n` |
| `ZINCRBY` result NaN or ±Inf | `-ERR value is not a valid float\r\n` (no state change) |
| Integer parse failure (`ZRANGE start/stop`, `ZPOPMIN count`, etc.) | `-ERR value is not an integer or out of range\r\n` |
| `ZRANGEBYSCORE` `min`/`max` parse failure (per grammar below) | `-ERR min or max is not a float\r\n` |

### Error-constant contract (normative)

This sub-phase defines two dispatcher constants:

```go
errInvalidFloat       = "ERR value is not a valid float"
errInvalidMinMaxFloat = "ERR min or max is not a float"
```

**If identically-named constants already exist in `internal/command`, reuse them verbatim** (do not re-declare). **If they do not exist, introduce them in `internal/command/commands.go` (or wherever the existing `errWrongArity` constant lives) without changing any pre-existing error frame bytes.** Phase 3.x test suites assert exact frame contents; any accidental drift will fail those tests.

### `ZRANGEBYSCORE` min/max grammar (normative)

The dispatcher MUST parse `min` and `max` arguments via this grammar. Each token is decoded independently; any token that fails to match yields the `errInvalidMinMaxFloat` frame.

```
score-bound  := exclusive-bound | inclusive-bound
exclusive-bound := "(" finite-or-inf
inclusive-bound := finite-or-inf
finite-or-inf := <strconv.ParseFloat-acceptable string>
```

`<strconv.ParseFloat-acceptable string>` includes:
- finite decimal forms: `42`, `-3.14`, `1e10`, `-2.5e-3`
- positive infinity: `inf`, `+inf`, `Inf`, `Infinity`, `+Infinity` (case-insensitive — Go's `strconv.ParseFloat` accepts these)
- negative infinity: `-inf`, `-Inf`, `-Infinity`
- `nan` / `NaN` are syntactically valid for `ParseFloat` but semantically rejected (NaN bounds make no ordering sense)

After parsing, the dispatcher rejects NaN bounds with `errInvalidMinMaxFloat`. ±Inf bounds ARE accepted (they are the canonical way to express "open-ended" `ZRANGEBYSCORE` queries; this is independent of the index-content rule that ±Inf scores cannot be stored). Bounds with leading whitespace are NOT accepted (Redis behavior — `ZRANGEBYSCORE k " 1" 5` rejects).

The store-side `ScoreBound{Value, Exclusive}` is purely a parsed representation; it does not carry the original token bytes.

## Store API additions

```go
package store

// ZAdd inserts or updates members. Returns the count of NEWLY ADDED members
// (members not previously present). Pure score updates do not contribute to
// the count. Creates a new zset when the key is missing or expired. Preserves
// TTL on existing zset keys.
//
// Validation: each score must satisfy validScore (no NaN, no ±Inf). Any
// invalid score causes (0, ErrInvalidScore) and ZERO state changes — no
// member is added, no existing score is updated, no TTL is touched.
//
// Returns ErrWrongType if the key exists with a non-zset kind.
// Returns ErrInvalidArgs if len(members) != len(scores) or len(members) == 0
// (defensive contract; the dispatcher enforces arity beforehand).
func (s *Store) ZAdd(key []byte, scores []float64, members [][]byte) (int, error)

// ZRem deletes named members. Returns the count actually removed. If the
// zset becomes empty, the key is removed from the keyspace.
// Missing key returns (0, nil). Wrong-type returns ErrWrongType.
func (s *Store) ZRem(key []byte, members [][]byte) (int, error)

// ZScore returns the score for a member.
//   (score, true, nil)         on hit
//   (0,     false, nil)        on missing key OR missing member
//   (0,     false, ErrWrongType) on type mismatch
func (s *Store) ZScore(key []byte, member []byte) (float64, bool, error)

// ZIncrBy adds delta to the score of member, creating the zset/member as
// needed. Returns the new score. Validation: delta itself need not be
// finite at parse time, but the resulting newScore = oldScore + delta MUST
// satisfy validScore. Otherwise returns (0, ErrInvalidScore) with NO
// state change.
//
// Wrong-type returns (0, ErrWrongType). Preserves TTL on existing keys.
func (s *Store) ZIncrBy(key []byte, delta float64, member []byte) (float64, error)

// ZCard returns the cardinality. 0 for missing key. ErrWrongType on mismatch.
func (s *Store) ZCard(key []byte) (int, error)

// ZRange returns members in the inclusive 0-based index range [start, stop],
// supporting negative indices (counting from the end, -1 = last). withScores
// controls whether to include scores interleaved (member, score, member, ...).
// Out-of-range indices are clipped per Redis semantics. Empty result for
// missing key. ErrWrongType on mismatch.
//
// Returned []byte slices are cloned (safe to retain after unlock).
func (s *Store) ZRange(key []byte, start, stop int, withScores bool) ([][]byte, error)

// ZRevRange is ZRange with reversed iteration order.
func (s *Store) ZRevRange(key []byte, start, stop int, withScores bool) ([][]byte, error)

// ZRangeByScore returns members whose score is in [min, max]. The min/max
// arguments are pre-parsed by the dispatcher into ScoreBound{Value, Exclusive}
// (with ±Inf bounds expressed as math.Inf(±1) and exclusive=false).
// withScores controls interleaving (same as ZRange).
// Empty result for missing key. ErrWrongType on mismatch.
func (s *Store) ZRangeByScore(key []byte, min, max ScoreBound, withScores bool) ([][]byte, error)

// ScoreBound represents a parsed min/max bound for ZRangeByScore.
//   value     — the numeric bound (math.Inf(±1) for ±inf bounds)
//   exclusive — true if the original token started with '('
type ScoreBound struct {
    Value     float64
    Exclusive bool
}

// ZRank returns the 0-based rank of a member.
//   (rank, true, nil)             on hit
//   (0,    false, nil)            on missing key OR missing member
//   (0,    false, ErrWrongType)   on type mismatch
func (s *Store) ZRank(key []byte, member []byte) (int, bool, error)

// ZPopMin removes and returns up to `count` smallest (score, member) pairs.
// count <= 0 returns (nil, nil) without modifying the keyspace (matches
// Redis behavior for ZPOPMIN with count=0). count > cardinality returns the
// entire zset and deletes the key.
//
// The popped pairs are returned as alternating member, score-bytes
// ([m1, FormatScore(s1), m2, FormatScore(s2), ...]). Returning bytes (not
// floats) lets the dispatcher pass them straight to the wire without
// re-formatting and decouples the store API from RESP encoding.
//
// Score-bytes contract (NORMATIVE — single source of truth): the score-bytes
// produced here MUST be the byte output of the SAME `FormatScore` function
// (defined in internal/store and exported as `FormatScore`) used by
// ZSCORE / ZINCRBY / ZRANGE-WITHSCORES / ZPOPMAX. The store does NOT re-format
// scores via a private path. This ensures cross-command wire consistency for
// the same score value (e.g. -0.0 → "0" in every command). The cross-command
// consistency test `TestZSetScoreFormatCrossCommandConsistency` (see §Testing)
// guards this invariant for all seven score-rendering commands.
//
// Missing key returns (nil, nil). Wrong-type returns (nil, ErrWrongType).
// TTL is preserved on the surviving zset; empty zset is deleted.
func (s *Store) ZPopMin(key []byte, count int) ([][]byte, error)

// ZPopMax is ZPopMin from the largest end.
func (s *Store) ZPopMax(key []byte, count int) ([][]byte, error)
```

`ErrInvalidScore` is a new sentinel:

```go
package store
var ErrInvalidScore = errors.New("store: invalid score (NaN or ±Inf)")
```

The dispatcher translates `ErrInvalidScore` into `-ERR value is not a valid float\r\n`. `ErrWrongType` and `ErrInvalidArgs` keep their existing translations.

All ZSet methods acquire `s.mu.Lock()` for the entire critical section. Read-only methods (`ZScore`, `ZCard`, `ZRange`, `ZRevRange`, `ZRangeByScore`, `ZRank`) take the write lock to allow lazy-expiration deletion under the same lock.

## RESP wire-level details

- `ZSCORE` returns `$bulk\r\n<FormatScore>\r\n` on hit, `$-1\r\n` on miss.
- `ZINCRBY` returns `$bulk\r\n<FormatScore>\r\n` for the new score.
- `ZRANGE` / `ZREVRANGE` / `ZRANGEBYSCORE` return RESP arrays of bulks.
  - Without `WITHSCORES`: `[m1, m2, ...]`.
  - With `WITHSCORES`: `[m1, FormatScore(s1), m2, FormatScore(s2), ...]`. Length is `2 * N`.
  - Empty/missing key → `*0\r\n`.
- `ZPOPMIN` / `ZPOPMAX` return `*` array `[m1, FormatScore(s1), m2, FormatScore(s2), ...]`. Length is `2 * N` where `N` is the popped count. Empty (missing key, empty zset, or `count <= 0`) → `*0\r\n`.
- `ZCARD`, `ZADD`, `ZREM` return `:N` integers.
- `ZRANK` returns `:N` (0-based) or `$-1\r\n`.

No new RESP constructors are required; Phase 3.1's `resp.ArrayOfBulks([][]byte) Value` covers all array outputs.

## Test coverage required for Sub-phase 3.4

### `internal/store/skiplist_test.go` (`package store`)

White-box invariant tests for the skiplist itself (independent of the `zset` wrapper):

- `TestSkipListInsertSearchDelete`: random 1000 `(score, member)` pairs (deterministic seed); for each, oracle = sorted slice ordered by `less`. Assertions after every operation: identical traversal order; rank consistency (every member's rank in skiplist equals its index in the oracle).
- `TestSkipListUpdate`: repeatedly change the score of the same member through delete+insert; final state has exactly one node per member; ordered traversal matches the oracle.
- `TestSkipListRankByMember`: 100 random rank queries against the post-insert state; both sides agree.
- `TestSkipListRangeByIndex`: exhaustive boundary cases (start=0, start=N-1, start=N, start<0 (per ZRANGE semantics: dispatcher passes already-clipped indices to the store; the skiplist trusts the input range).
- `TestSkipListRangeByScore`: inclusive/exclusive boundaries on both ends; `-inf` / `+inf` bounds; empty range; range crossing tie groups.
- `TestSkipListPopMinMax`: continuously pop from one end until empty; each pop matches the oracle's head/tail.
- `TestSkipListSpanInvariant`: after every mutation, for **each level L from 0 up to the skiplist's current max level**, walk from the header along `forward[L]` to the tail (i.e. follow each level's chain until next == nil), accumulating `forward[L].span`. Assert the accumulated sum equals **N** (the total number of elements in the skiplist; the header sentinel itself does NOT count). This invariant catches span-update bugs that would silently break `ZRANK`. Sum-of-span at level 0 is trivially N because every span is 1; the test's value is at higher levels where the formula `sum(span) == N` is the only crisp constraint that survives any valid skiplist topology.

### `internal/store/zset_test.go` (`package store_test`)

Black-box invariant tests for the public ZSet API:

- `TestZAddSingleAndMulti`: returned count equals NEWLY-ADDED count; mixed insert+update returns the new-count only.
- `TestZAddNanRejected`, `TestZAddPositiveInfRejected`, `TestZAddNegativeInfRejected`: each returns `(0, ErrInvalidScore)` and the keyspace is unchanged. Verify by reading `Exists(key)` before and after.
- `TestZAddPureUpdateReturnsZero`: ZADD k 1 m; ZADD k 5 m; second returns `:0`; ZSCORE returns 5 (in-memory effect intact).
- `TestZAddWrongType`: SET k v; ZADD k 1 m → `(0, ErrWrongType)`; SET unchanged.
- `TestZAddPreservesTTL`: SetExpireAt(future); ZADD; TTL unchanged.
- `TestZAddWholeValueReplaceOnSetOverwrite`: ZADD k 1 m; SET k "s"; ZSCORE k m → `(_, _, ErrWrongType)`. White-box arm in `internal_test.go` (see below).
- `TestZAddDefensiveEmpty`: `ZAdd(key, nil, nil)` and `ZAdd(key, []float64{}, [][]byte{})` return `(0, ErrInvalidArgs)` without keyspace mutation.
- `TestZRem`: happy / missing key / wrong-type / TTL preserved on surviving zset / empty-deletion drops the key.
- `TestZScore`: hit / missing-member / missing-key / wrong-type / `±Inf` sentinel-not-storable assertion (as a sanity check, calling `ZAdd(k, []float64{math.Inf(1)}, [][]byte{m})` returns `(0, ErrInvalidScore)`; subsequent `ZScore` returns `(0, false, nil)`).
- `TestZIncrBy`: create-on-miss; accumulate over 3 calls; delta == 0 returns current score and DOES change AOF (verified at dispatcher); NaN-input rejected; `oldScore + delta = +Inf` rejected with `(0, ErrInvalidScore)` AND no state change (member's prior score retained); wrong-type; TTL preserved.
- `TestZCard`: 0 / N / wrong-type / missing key returns 0.
- `TestZRange`: positive indices / negative indices / out-of-range clipped / empty interval / WITHSCORES interleaving / wrong-type / missing key empty.
- `TestZRevRange`: symmetric to ZRange.
- `TestZRangeByScore`: closed `[min, max]` / open `(min` / open `max)` / `-inf` / `+inf` / empty range / wrong-type / missing key empty / WITHSCORES.
- `TestZRank`: hit (0-based) / missing / wrong-type / missing key returns nil.
- `TestZPopMin` / `TestZPopMax`: count omitted (default 1) / count > cardinality (drains key) / count == 0 returns empty without state change / count negative behaves identical to count == 0 (matches Redis ≥ 7 behavior; documented and tested) / wrong-type / missing key returns empty / TTL preserved when zset survives / key deleted when zset emptied.
- `TestZSetTieBreakLexOrder`: ZADD same score `["banana", "apple", "cherry"]`; ZRANGE 0 -1 → `[apple, banana, cherry]`.
- `TestZSetTieBreakBinarySafe`: ZADD same score `[]byte{0x00}`, `[]byte{0x00, 0x00}`, `[]byte{0x01}`; ZRANGE order strictly `{0x00}` < `{0x00, 0x00}` < `{0x01}`.
- `TestZSetTieBreakZRankUnderTies`: above set; each member's ZRANK matches expected index.
- `TestZSetTieBreakZPopMinAllEqualScores`: 5 same-score members; consecutive ZPOPMIN drain in strict byte-order; the bytes of the popped members come out in the lexicographic order.
- `TestZSetTieBreakZPopMaxAllEqualScores`: symmetric reverse.

### Concurrency tests (`package store_test`, deterministic seeds)

- `TestZSetLinearizationInvariant`: `seedList = []int64{1, 2, 3}`, `goroutines = 8`, `opsPerGoroutine = 200`. Mixed `ZADD/ZREM/ZINCRBY/ZSCORE/ZCARD/ZRANGE` against a single shared key. Test maintains its own `operationLog` (mutex + slice). Final-state assertions independent of which linearization the store chose:
  - `ZCARD == len(ZRANGE 0 -1)`.
  - Every member returned by `ZRANGE` has `ZSCORE` returning a score equal to the recorded score.
  - For every member that some goroutine successfully `ZADD`-then-not-`ZREM`-d in its own private record, the member is present iff that member's last write-or-delete in the operation log was a write. (Caveat: this only catches gross torn states; the operation-log ordering is not the linearization order. Test does not over-assert.)
- `TestZSetExpireConcurrentInvariant`: 1 goroutine runs `ZADD k 1 m` + `ZREM k m` cycles (500 iterations); 1 goroutine runs `EXPIRE k 60` cycles. Final state is one of `{key absent + ZCARD==0 + TTL==-2; key present with one member + ZCARD==1 + ZSCORE(m)==1 + TTL ∈ {-1, [0, 60]}}`. Catches torn states.

### `internal/store/internal_test.go` additions (white-box, package `store`)

- `func ZSetRefForTest(s *Store, key []byte) (scores map[string]float64, slLen int)`: returns the live `scores` map and the skiplist length. Used by white-box tests.
- `TestZAddReplacesZSetKindWholeValue`: ZAdd; verify `KindForTest == kindZSet` and `ZSetRefForTest` non-nil; SET; verify `KindForTest == kindString` AND `ZSetRefForTest` returns `nil, 0` (zset payload no longer reachable).

### `internal/store/zset_fuzz_test.go` (`package store`, Go `testing.F`)

- `FuzzZSetSkipListVsOracle`: seed corpus = 8 hand-crafted small op streams. Fuzz input is decoded into a sequence of `add(score, member) | del(member) | incrby(delta, member) | rank(member) | rangeByIndex(start, stop) | rangeByScore(min, max)`. After every op, assert: `ZCARD` == oracle size; `ZRANGE 0 -1` byte-equal to oracle traversal; for every member that should be present, `ZRANK` matches oracle's index. Oracle is `[]struct{Score float64; Member string}` kept sorted via `sort.SliceStable` with the frozen `less` comparator.
- `FuzzZSetReplay`: seed corpus = 8 op streams. For each fuzz input, run the operation sequence twice: once to build an in-memory zset (and emit AOF frames per the rules), once to replay-from-AOF in a fresh store. Assert the two stores' `(scores, members, ranks)` match byte-for-byte.

CI: `go test -run='^$' -fuzz=FuzzZSetSkipListVsOracle -fuzztime=15s` and similar for `FuzzZSetReplay` are recommended for local/manual runs. CI should NOT enable `-fuzz` (instability and runtime). The seed corpus is exercised by the regular `go test` run via `testing.F.Fuzz` seed traversal.

### `internal/command/dispatcher_test.go` additions

- Each of the 11 commands: 1 happy-path test.
- `TestDispatchZSetCommandsWrongArity`: table-driven; one wrong-arity case per command. ZADD additionally has a "score/member unbalanced count" case (`ZADD k 1 m 2` → wrong arity). For every case, assert (a) exact `errWrongArity` body, (b) **zero AOF frames** (the cross-cutting "errors never append" rule for ZSet commands).
- `TestDispatchZSetCommandsWrongType`: table-driven; SET k v; for each ZSet command on `k`, assert exact `errWrongTypeMsg` body and zero AOF frames.
- `TestDispatchZSetLazyExpireNoAOF` (NORMATIVE — guards "Lazy expiration NEVER produces an AOF frame" for ZSet): preload a zset on key `k` and force its `expiresAt` into the past via `store.SetExpiredForTest` (defined in `internal/store/internal_test.go`; reused from Phase 3.3). Then dispatch a representative ZSet command (e.g. `ZSCORE k m`) and assert the response is the correct miss/empty reply (because lazy-expire treated the key as missing) AND the recording appender received **zero frames**. Additionally dispatch `ZADD k 5 newm` against the now-expired key and assert: ZADD succeeds (creates a fresh zset, no TTL), AOF receives EXACTLY one frame (the ZADD itself; the expiration cleanup did NOT add a separate DEL/EXPIREAT frame).
- `TestDispatchZAddNanRejected`, `TestDispatchZAddPositiveInfRejected`, `TestDispatchZAddNegativeInfRejected`: each asserts exact `errInvalidFloat` frame, zero AOF frames, and (where applicable) keyspace unchanged.
- `TestDispatchZIncrByOverflow`: ZADD k MaxFloat64 m; ZINCRBY k MaxFloat64 m → exact `errInvalidFloat` frame, zero AOF frames; ZSCORE k m returns the original MaxFloat64 score.
- `TestDispatchZRangeByScoreInvalidBound`: table-driven; for each invalid bound input, assert the response is the exact `errInvalidMinMaxFloat` frame and zero AOF frames. Required cases:
  - `ZRANGEBYSCORE k abc 5` (non-numeric min)
  - `ZRANGEBYSCORE k 5 abc` (non-numeric max)
  - `ZRANGEBYSCORE k " 1" 5` (leading-whitespace min — Redis-aligned rejection per the §"ZRANGEBYSCORE min/max grammar (normative)" section)
  - `ZRANGEBYSCORE k 1 " 5"` (leading-whitespace max)
  - `ZRANGEBYSCORE k ((1 5` (double-paren — `ParseFloat("(1")` fails)
  - `ZRANGEBYSCORE k nan 5` (NaN bound — syntactically valid for ParseFloat but rejected per the grammar)
  - `ZRANGEBYSCORE k 1 nan` (NaN max)
- `TestDispatchZRangeByScoreInfBounds` (positive case): `ZRANGEBYSCORE k -inf +inf` returns all members; `ZRANGEBYSCORE k (3 +inf` returns members with `score > 3`; assert correct slice.
- `TestDispatchZRangeWithscoresEncoding`: ZADD then ZRANGE WITHSCORES; assert RESP array length is `2 * N` and each odd-indexed element is `FormatScore(score)`.
- `TestZSetScoreFormatCrossCommandConsistency` (NORMATIVE — guards the §"Single-source-of-truth invariant"): structured as one Go subtest per edge-case score (`t.Run` per row of `{0.0, -0.0, 1.0, -1.0, 3.14, math.Pow(2, 53), 1e20, math.MaxFloat64}`). For each score:
  1. ZADD a single member with that score on key `kRead`.
  2. Capture the score-bytes from each READ rendering path. **Capture semantics (NORMATIVE)**: capture the **decoded bulk-string payload bytes** (NOT the raw RESP frame). For RESP `$5\r\n3.140\r\n` the captured value is the 5 bytes `3.140`, not the 11 bytes of the entire frame. Read paths to capture: `ZSCORE kRead m` (single bulk → decode payload), `ZRANGE kRead 0 -1 WITHSCORES` (array of bulks → take element[1] payload), `ZREVRANGE kRead 0 -1 WITHSCORES` (same), `ZRANGEBYSCORE kRead -inf +inf WITHSCORES` (same).
  3. Capture the score-bytes from `ZINCRBY` by ZADDing 0.0 to a fresh member on key `kIncr` then `ZINCRBY kIncr <score> m`. ZINCRBY returns a single bulk; capture the payload.
  4. Capture the score-bytes from `ZPOPMIN kPop1 1` on key `kPop1` (preloaded with a single member at this score) AND from `ZPOPMAX kPop2 1` on key `kPop2` (also preloaded with a single member at this score). Both return arrays `[member, score]`; capture element[1] payload from each.
  5. Assert ALL captured byte slices (from steps 2, 3, 4 — six total per score) are byte-equal to one another AND byte-equal to `store.FormatScore(score)`.
  - On failure, the subtest naming makes it trivial to identify which (score, command) pair drifted from the single-source-of-truth contract.
  - This test FAILS if any command develops its own private score-formatting code path.
- `TestDispatchZSetAOFAppendRules` (table-driven, using `recordingAppender`):
  - `ZADD` count > 0 → 1 frame.
  - `ZADD` pure update (count == 0) → 0 frames; ZSCORE confirms in-memory score did update (proves the rule is "no append" not "no effect").
  - `ZREM` count > 0 → 1 frame; count == 0 → 0 frames.
  - `ZINCRBY` success → 1 frame; NaN/Inf rejection → 0 frames.
  - `ZPOPMIN` / `ZPOPMAX` non-empty → 1 frame.
  - `ZPOPMIN` / `ZPOPMAX` missing key → 0 frames; keyspace unchanged.
  - `ZPOPMIN` / `ZPOPMAX` empty zset (after a prior drain) → 0 frames; keyspace unchanged.
  - `ZPOPMIN` / `ZPOPMAX` count == 0 → 0 frames; keyspace unchanged (zset still has all members; ZCARD pre and post equal).
  - `ZPOPMIN` / `ZPOPMAX` count < 0 → 0 frames; keyspace unchanged (same Redis-aligned behavior as count == 0).
  - All read commands (`ZSCORE` / `ZCARD` / `ZRANGE` / `ZREVRANGE` / `ZRANGEBYSCORE` / `ZRANK`) → 0 frames.

### `internal/persistence/aof_test.go` additions

- `TestAOFReplayZAddRoundTrip`: write several ZADDs (including same-score multi-member); replay; ZRANGE WITHSCORES byte-equal to original.
- `TestAOFReplayZIncrByAccumulates`: 3 successive `ZINCRBY k 1.5 m`; replay; ZSCORE returns 4.5.
- `TestAOFReplayZRemEmptyDeletesKey`: ZADD all then ZREM all; replay; `Exists(k) == 0`.
- `TestAOFReplayZPopMinDeterministic`: same-score multi-member ZADD + several ZPOPMIN; replay; final ZRANGE WITHSCORES byte-equal to original.
- `TestAOFReplayZPopMaxDeterministic`: symmetric.
- `TestAOFReplayZSetTailTruncation`: write complete `ZADD` and `ZINCRBY` frames followed by a partial `ZREM` frame (e.g. truncated mid-bulk); assert `(true, nil)`, file truncated to the last complete-frame offset, in-memory state matches "only complete-frame prefix applied".
- `TestAOFReplayZAddPureUpdateNotPersisted`: ZADD k 1 m; ZADD k 5 m; close; replay in fresh store; ZSCORE returns `1` (NOT 5). Witness for the score-regression face of the "pure score updates do not append" decision.
- `TestAOFReplayZAddPureUpdateCanShiftPopVictim` (Critical witness for §"Replay determinism (formal)"): construct the spec's canonical divergence example. Sequence:
  1. `ZADD k 1 a 2 b` — verify AOF now contains exactly 1 frame.
  2. `ZADD k 3 a` (pure update of existing member `a`) — verify AOF still contains exactly 1 frame (pure update NOT appended).
  3. `ZPOPMIN k` — verify AOF now contains exactly 2 frames; verify the popped pair is `("b", "2")` because in-memory state at this point is `{a:3, b:2}` and `b` is the smallest.
  4. Snapshot original final state via `ZRANGE k 0 -1 WITHSCORES`. Expected: `["a", "3"]` (single survivor, member `a`, score `3`).
  5. Close the store; open a fresh store; replay the same AOF file.
  6. Snapshot replay final state via `ZRANGE k 0 -1 WITHSCORES`. Expected: `["b", "2"]` because replay sees only the 2 appended frames; frame 1 rebuilds `{a:1, b:2}`; frame 2 (`ZPOPMIN k`) pops the smallest which is now `a@1`; survivor is `b@2`.
  7. Assert original survivor member is `"a"` (score `"3"`) AND replay survivor member is `"b"` (score `"2"`). Member identity differs across original and replay; this is the Critical divergence the test locks.

### `tests/integration/zset_test.go` (NEW)

- `TestZSetEndToEndOverTCP`: ZADD/ZSCORE/ZCARD/ZRANGE/ZRANGEBYSCORE/ZINCRBY/ZRANK/ZREM smoke.
- `TestZSetWithscoresOverTCP`: WITHSCORES array length and exact `FormatScore` strings.
- `TestZSetTieBreakOverTCP`: same-score 3 members ZRANGE/ZRANK exact byte-order.
- `TestZSetWrongTypeOverTCP`: SET k v then ZSCORE k m → exact `-WRONGTYPE`.
- `TestZSetAOFPersistsAcrossRestart`: ZADD + ZINCRBY across restart, ZRANGE WITHSCORES byte-equal.
- `TestZSetZRemEmptyDeletesKeyAcrossRestart`.
- `TestZSetZPopMinDeterministicAcrossRestart`: same-score multi-member; ZPOPMIN partial; restart; ZRANGE WITHSCORES on the survivors equals expected.
- `TestZSetExpirePersistsAcrossRestart`: ZADD + EXPIRE 60 + restart; TTL ∈ [0, 60].
- `TestZSetCoexistsWithStringHashListSetOverTCP`: SET / HSET / RPUSH / SADD / ZADD on five distinct keys; assert each visible via its respective read.

## Implementation order (within Sub-phase 3.4)

1. Ensure `internal/store/value.go` contains the frozen `zset *zset` slot — add it if absent in this branch using exactly that name and type. Then implement the `zset` struct (in `internal/store/zset.go`), the `skipList` struct (in `internal/store/skiplist.go`, with `nodeLink`, `node`, `header`, `tail`, `level`, `length`, deterministic `*rand.Rand`), and the comparator. White-box skiplist tests in `internal/store/skiplist_test.go` go GREEN here.
2. Implement `ZAdd`, `ZRem`, `ZScore`, `ZIncrBy`, `ZCard`. Black-box tests for these. White-box `ZSetRefForTest` + whole-value-replace test.
3. Implement `ZRange`, `ZRevRange`, `ZRangeByScore`, `ZRank`. Tests including tie-break.
4. Implement `ZPopMin`, `ZPopMax`. Tests including tie-break and replay-determinism via direct in-memory + AOF-replay path.
5. Wire 11 dispatcher commands; introduce dispatcher constants `errInvalidFloat` and `errInvalidMinMaxFloat` per the §"Error-constant contract" (reuse if already present, otherwise add); implement the `ZRANGEBYSCORE` min/max parser per the formal grammar; register write commands in `dispatchWrite`. **Score formatting**: dispatcher calls `store.FormatScore` directly for `ZSCORE`/`ZINCRBY`/`ZRANGE WITHSCORES`/`ZREVRANGE WITHSCORES`/`ZRANGEBYSCORE WITHSCORES`; `ZPOPMIN`/`ZPOPMAX` already receive pre-formatted bytes from the store. No private formatting logic in `internal/command`.
6. Add dispatcher tests, AOF replay tests (including the two Critical witness tests), integration tests, fuzz seeds.
7. README; verification gate.

## Frozen items for Sub-phase 3.4

These items are frozen for the purpose of Phase 3.4 implementation and review. Items marked **(sub-phase only)** are scoped to 3.4 implementation; later phases may refactor the internal representation as long as command semantics, AOF format, and replay rules remain intact.

- 11-command matrix above. Adding `ZADD` flags, `ZUNIONSTORE`, `ZRANGEBYLEX`, `ZSCAN`, `ZRANDMEMBER`, `ZMSCORE`, `BZPOP*` is OUT of 3.4.
- The **comparator**: `(score primary, bytes-lex tie-break)`. Frozen by the cross-cutting design and re-asserted here.
- The score validation predicate `validScore`: rejects NaN AND ±Inf at every API entry point and for every computed result. Frozen.
- `FormatScore` lives in `internal/store` and is the SOLE score-formatting code path. The dispatcher MUST call `store.FormatScore`; private formatting in `internal/command` is forbidden. Future code that needs to render a score MUST route through this function.
- **Lazy expiration NEVER produces an AOF frame** for any ZSet command. Witnessed by `TestDispatchZSetLazyExpireNoAOF`.
- `FormatScore` for wire output: integer-valued floats render without decimal; other finite floats use `'g', -1`; non-finite are not expected at output but have defensive fallbacks. Frozen.
- AOF append rules above (in particular: `ZADD` pure-update non-append; `ZINCRBY` always-append; `ZPOPMIN`/`ZPOPMAX` verbatim-append on non-empty result).
- **(sub-phase only)** Internal data structure: skiplist + map. A future phase MAY swap to a B-tree-or-other implementation provided it preserves: (a) command semantics, (b) AOF append-rule semantics, (c) replay determinism under the frozen comparator, (d) WRONGTYPE / TTL / empty-deletion contracts.
- ZPOPMIN/ZPOPMAX with `count <= 0` return empty result and DO NOT modify the keyspace.
- `ZIncrBy`'s wire-level guarantee on overflow: `oldScore + delta = ±Inf` returns `-ERR value is not a valid float` AND the prior score is retained (no torn state).

## Backward compatibility

- 3.4 introduces no wire-level behavior changes for existing string + hash + list + set commands.
- ZSet is purely additive on the data-type axis.
- AOF files written under Phase 3.4 are forward-incompatible with Phase 1/2/3.1/3.2/3.3 binaries (those binaries would fail-fast on `ZADD`/`ZREM`/`ZINCRBY`/etc. as unknown commands during replay — same forward-compat policy as prior sub-phases).

## Risk and rollout

| Risk | Mitigation |
|------|------------|
| Skiplist correctness — most algorithmically dense Phase 3 code | Mandatory white-box tests for span invariant; oracle-cross-check fuzz; tie-break tests at every layer (skiplist, store, dispatcher, integration). Implementation MUST follow Pugh's 1990 paper structure with `p=0.25, maxLevel=32`; deviations require spec amendment. |
| `ZADD` pure-update non-append decision creates a divergence window: skipped pure-updates may regress scores after replay AND can shift `ZPOPMIN`/`ZPOPMAX` victims, changing the surviving member set | Documented explicitly in §"Replay determinism (formal)". Two witness tests (`TestAOFReplayZAddPureUpdateNotPersisted` and `TestAOFReplayZAddPureUpdateCanShiftPopVictim`) lock both faces of the divergence. Operators choose between this bound and the unbounded-AOF-growth alternative; future phase with `BGREWRITEAOF` may revisit. |
| `ZINCRBY` overflow to ±Inf is rare in practice but easy to cause with `MaxFloat64` adversarial inputs | Spec mandates rejection at API boundary AND no state change. Test `TestDispatchZIncrByOverflow` covers it. |
| `ZRANGEBYSCORE` parse errors must use `-ERR min or max is not a float` (not the generic invalid-float message) | Spec lists the exact error frame; dispatcher MUST route ZRANGEBYSCORE bound parsing through a dedicated parser that emits the specialized error. |
| Same-score lexicographic tie-break is non-obvious (intuition often picks insertion order) | Three layers of tests: skiplist-level (TestSkipListInsertSearchDelete), store-level (TestZSetTieBreakLexOrder + binary-safe variant), dispatcher-level + integration. Six explicit tests in §Testing reference "tie-break" by name. |
| `ZPOPMIN`/`ZPOPMAX` with `count <= 0` is a Redis quirk easy to mishandle (mistakenly returning all elements or popping random elements) | Spec mandates "empty result, no state change, no AOF frame." Dispatcher and store both enforce; tests cover. |
| Single global lock blocks all ops during a large `ZRANGE 0 -1` on a million-element zset | Documented operational responsibility. Future phase may add per-shard locks; the spec does not preclude. |
| Skiplist random level-up is not deterministic under default construction (uses `time.Now`) | AOF replay does NOT require skiplist construction reproducibility — replay rebuilds the index by re-applying the same client-supplied scores and members; the resulting structure has the same logical content even if internal level distributions differ. ZRANGE / ZPOPMIN / ZRANK output is determined by the comparator, not by node levels. Tests that need deterministic level distributions use the test-only `newSkipListWithSeed`. |

## Success criteria

- All 11 Phase 3.4 commands work end-to-end via `redis-cli`.
- AOF persistence works for ZSet including ZREM-to-empty and ZPOPMIN/ZPOPMAX-to-empty deletion.
- `ZPOPMIN`/`ZPOPMAX` produce identical post-state across original execution and AOF replay **conditional on no skipped pure-update ZADDs in the operation history** (witnessed by `TestAOFReplayZPopMinDeterministic` and `TestAOFReplayZPopMaxDeterministic` for the conditional-true branch, and `TestAOFReplayZAddPureUpdateCanShiftPopVictim` for the divergence branch).
- `ZADD` pure-score-update non-append is documented and witnessed (`TestAOFReplayZAddPureUpdateNotPersisted` for score regression; `TestAOFReplayZAddPureUpdateCanShiftPopVictim` for pop-victim shift).
- Existing string + hash + list + set + AOF + TTL behavior is byte-for-byte unchanged.
- `gofmt -l` clean; `go vet ./...` clean; `go test ./... -race -count=1 -timeout=120s` GREEN.
- `go test ./internal/store/... -race -run TestZSet -count=3` GREEN (anti-flake).
- `go test ./internal/store/... -fuzz=FuzzZSetSkipListVsOracle -fuzztime=30s` and `-fuzz=FuzzZSetReplay -fuzztime=30s` no crash, no failures (manual gate, not CI).
- README documents 11 ZSet commands and links to this design doc.

## Design decisions (record)

1. Skiplist + map (chosen over sorted slice and balanced BST) — O(log N) ops + O(log N) ZRANK with span trick + standard algorithm.
2. `scores` map is the single source of truth for member→score; skiplist nodes hold only the member key. Avoids drift on `ZINCRBY` updates.
3. Skiplist parameters frozen: `p = 0.25`, `maxLevel = 32`. Matches Redis defaults.
4. Comparator frozen: `(score primary, bytes.Compare member secondary)`.
5. NaN AND ±Inf rejected at every API entry point and computed-result check. Vanilla Redis allows ±Inf as ZADD input; we deliberately diverge to keep the index entirely free of non-finite values and to make ZINCRBY-overflow handling symmetric.
6. `ZADD` pure-score-update DOES NOT append to AOF (sub-phase override of cross-cutting default's "any did-mutate" interpretation). Trade-off explicitly documented and witnessed by two tests, one for each face of the divergence (score regression AND pop-victim shift).
7. `ZINCRBY` always appends on success (delta == 0 included). Keeps the rule trivial.
8. `ZPOPMIN` / `ZPOPMAX` append-original verbatim on non-empty result. The frozen comparator makes the pop sequence unique given the structure state; the cross-replay determinism is therefore conditional on no skipped pure-updates having shifted ordering — see decision 6 and §"Replay determinism (formal)".
9. `FormatScore` (in `internal/store`, exported) is the SOLE score-formatting path for ZSCORE/ZINCRBY/ZRANGE-WITHSCORES/ZREVRANGE-WITHSCORES/ZRANGEBYSCORE-WITHSCORES/ZPOPMIN/ZPOPMAX. AOF stores client-supplied original bytes. Wire format and AOF format are fully decoupled. Cross-command consistency is enforced by `TestZSetScoreFormatCrossCommandConsistency`.
10. New error sentinels: `ErrInvalidScore` (store) → `errInvalidFloat` and `errInvalidMinMaxFloat` (dispatcher constants).
11. `ZPOPMIN`/`ZPOPMAX` with `count <= 0` returns empty AND DOES NOT modify the keyspace (matches Redis ≥ 7).
12. ZADD flags (`NX/XX/CH/INCR`) and lex-range commands deferred to a follow-up sub-phase.
