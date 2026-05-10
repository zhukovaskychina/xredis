# xredis Phase 3.4 — Sorted Set (ZSet) Implementation Plan

> **For agentic workers:** REQUIRED: Use `superpowers:subagent-driven-development` (if subagents available) or `superpowers:executing-plans` to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement the 11 ZSet commands (ZADD/ZREM/ZSCORE/ZINCRBY/ZCARD/ZRANGE/ZREVRANGE/ZRANGEBYSCORE/ZRANK/ZPOPMIN/ZPOPMAX) end-to-end (skiplist → store → dispatcher → AOF → integration → fuzz), strictly following the approved spec. Maintain Phase 1 / 2 / 3.1 / 3.2 / 3.3 byte-for-byte unchanged.

**Architecture:** Hand-written Pugh skiplist (p=0.25, maxLevel=32) + `map[string]float64` shadow index inside an unexported `zset` type. Single-lock linearization. `FormatScore` exported from `internal/store` is the SOLE wire-formatting path for scores. ZADD pure-update non-append (with explicit divergence witness tests). ZPOPMIN/ZPOPMAX verbatim AOF append, conditional replay determinism.

**Tech Stack:** Go 1.22+, `container/list` (already in use), `math/rand` (deterministic seed for skiplist level-up), Go `testing.F` for fuzz.

**Spec:** `docs/superpowers/specs/2026-05-09-xredis-phase3.4-zset-design.md` (frozen, 5 rounds of adversarial review).

---

## Process

The implementation is divided into 4 chunks. Each chunk follows TDD (red → green → refactor) with an explicit verification gate. Subagent reviews run after each chunk: spec-compliance + code-quality.

| Chunk | Theme | Approx. size |
|-------|-------|---------------|
| 1 | Foundation: `value.zset` slot, `skipList` + `zset` types in `internal/store`, `FormatScore` function, white-box skiplist tests, white-box `ZSetRefForTest`, whole-value-replace test (RED until Chunk 2). | ~500 lines code, ~400 lines tests |
| 2 | Store API: 11 ZSet methods (`ZAdd` / `ZRem` / `ZScore` / `ZIncrBy` / `ZCard` / `ZRange` / `ZRevRange` / `ZRangeByScore` / `ZRank` / `ZPopMin` / `ZPopMax`) + black-box unit tests + 6 tie-break tests + 2 concurrency tests. | ~600 lines code, ~1200 lines tests |
| 3 | Dispatcher: 11 handlers + ZRANGEBYSCORE bound parser + new error constants (`errInvalidFloat` / `errInvalidMinMaxFloat`) + dispatcher tests (incl. AOF append rules, lazy-expire-no-AOF, cross-command consistency, NaN/Inf rejection, ZRANGEBYSCORE table-driven negatives). | ~400 lines code, ~700 lines tests |
| 4 | AOF replay tests (incl. 2 Critical witness tests for ZADD pure-update divergence) + integration tests over TCP + 2 fuzz seeds + README + final verification gate. | ~150 lines code, ~500 lines tests |

## Verification gate (every chunk)

```
gofmt -l .                    # MUST output nothing
go vet ./...                  # MUST be clean
go test ./... -race -count=1 -timeout=120s   # MUST be GREEN
```

**Final-chunk extra gates:**
```
go test ./tests/integration/... -race -count=1 -timeout=120s
go test ./internal/store/... -race -run TestZSet -count=3
go test ./internal/store/... -fuzz=FuzzZSetSkipListVsOracle -fuzztime=30s -run='^$'
go test ./internal/store/... -fuzz=FuzzZSetReplay -fuzztime=30s -run='^$'
```

**Note**: Chunk 1 contains an intentional RED state (`TestZAddReplacesZSetKindWholeValue` references `s.ZAdd` before Chunk 2 lands it). The whole-suite gate is therefore relaxed for Chunk 1 only — see "Chunk 1 verification gate (relaxed)" at the end of Chunk 1.

---

## Chunk 1 — Foundation: skiplist + zset + FormatScore + white-box tests

### Task 1.1 — Add `zset *zset` slot to `value` struct

**Files:**
- Modify: `internal/store/value.go`

- [ ] **Step 1: Append the `zset` field to the `value` struct.**

```go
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

No other changes. `kindZSet` is already declared in the `kind` enum (frozen since Phase 3.1).

- [ ] **Step 2: Run `gofmt -d ./...` and `go vet ./...`.** Expected: clean.

- [ ] **Step 3: Run existing test suite.**

```
go test ./... -race -count=1
```

Expected: GREEN. The `*zset` field is unused; existing string/hash/list/set behavior is byte-for-byte unchanged.

- [ ] **Step 4: Commit.**

```bash
git add internal/store/value.go
git commit -m "feat(store): reserve zset slot on value struct for Phase 3.4"
```

### Task 1.2 — Implement `FormatScore`

**Files:**
- Create: `internal/store/format_score.go`
- Create: `internal/store/format_score_test.go`

- [ ] **Step 1: Write `format_score_test.go` (RED).**

```go
package store_test

import (
    "math"
    "testing"

    "xredis/internal/store"
)

func TestFormatScoreFrozenRules(t *testing.T) {
    cases := []struct {
        name string
        in   float64
        want string
    }{
        {"zero", 0.0, "0"},
        {"negative-zero", math.Copysign(0, -1), "0"},
        {"forty-two", 42.0, "42"},
        {"minus-one", -1.0, "-1"},
        {"three-fourteen", 3.14, "3.14"},
        {"two-pow-53", math.Pow(2, 53), "9.007199254740992e+15"},
        {"one-e-twenty", 1e20, "1e+20"},
        {"max-float", math.MaxFloat64, "1.7976931348623157e+308"},
    }
    for _, c := range cases {
        t.Run(c.name, func(t *testing.T) {
            got := string(store.FormatScore(c.in))
            if got != c.want {
                t.Fatalf("FormatScore(%v) = %q, want %q", c.in, got, c.want)
            }
        })
    }
}

func TestFormatScoreDefensiveNonFinite(t *testing.T) {
    cases := []struct {
        in   float64
        want string
    }{
        {math.Inf(+1), "+inf"},
        {math.Inf(-1), "-inf"},
        {math.NaN(), "nan"},
    }
    for _, c := range cases {
        got := string(store.FormatScore(c.in))
        if got != c.want {
            t.Fatalf("FormatScore(%v) = %q, want %q", c.in, got, c.want)
        }
    }
}
```

- [ ] **Step 2: Run; verify it fails to compile (`store.FormatScore undefined`).**

- [ ] **Step 3: Implement `FormatScore`.**

```go
package store

import (
    "math"
    "strconv"
)

// FormatScore returns the canonical wire representation of a score, used by
// every score-rendering RESP path (ZSCORE, ZINCRBY, ZRANGE/ZREVRANGE/
// ZRANGEBYSCORE WITHSCORES, ZPOPMIN, ZPOPMAX). This is the SOLE
// score-formatting code path; private wrappers are forbidden by the spec.
//
// Rules (frozen):
//   - -0.0 normalizes to "0" (no negative-zero on the wire)
//   - integer-valued finite floats with abs(f) < 2^53 render WITHOUT a
//     decimal point ("42", "-1")
//   - other finite floats render via strconv.FormatFloat(f, 'g', -1, 64)
//   - non-finite floats are not expected at wire output (they cannot enter
//     the index per validScore); defensive fallback covers them anyway.
func FormatScore(f float64) []byte {
    if math.IsNaN(f) {
        return []byte("nan")
    }
    if math.IsInf(f, +1) {
        return []byte("+inf")
    }
    if math.IsInf(f, -1) {
        return []byte("-inf")
    }
    if f == 0 {
        return []byte("0")
    }
    if math.Abs(f) < (1 << 53) {
        if t := math.Trunc(f); t == f {
            return strconv.AppendInt(nil, int64(f), 10)
        }
    }
    return strconv.AppendFloat(nil, f, 'g', -1, 64)
}
```

- [ ] **Step 4: Run `go test ./internal/store/... -run 'TestFormatScore' -v`.** Expected: PASS for all subtests.

- [ ] **Step 5: Commit.**

```bash
git add internal/store/format_score.go internal/store/format_score_test.go
git commit -m "feat(store): add FormatScore single-source-of-truth wire formatter for Phase 3.4"
```

### Task 1.3 — Implement `skipList` (private, package `store`)

**Files:**
- Create: `internal/store/skiplist.go`

- [ ] **Step 1: Write `skiplist.go` with the Pugh-style implementation.**

**NORMATIVE design constraint (frozen by spec §"Internal data structure", line 87):**
> *The skiplist stores only the member key in each node; comparison during traversal looks up the score from `scores`.*

This means:
- `skipNode` MUST NOT cache a `score` field. Every comparison goes through `sl.scoreOf(member)`.
- `Insert(member, score)` and `Delete(member, score)` accept a transient `score` argument used ONLY for positioning the new/target element relative to existing members. Existing-node scores are always read via `scoreOf` (= the live `zset.scores` map).
- This eliminates score-drift entirely: there is exactly one place a member's score is recorded.

Implementation:

```go
package store

import (
    "math/rand"
    "time"
)

const (
    skipListMaxLevel  = 32
    skipListBranching = 0.25
)

// nodeLink is one level of forward pointer + span (number of nodes skipped
// to the next at this level). Span is required for O(log N) ZRANK.
type nodeLink struct {
    next *skipNode
    span uint32
}

// skipNode stores ONLY the member identity. Per spec §"Internal data
// structure", scores live solely in zset.scores; comparisons fetch them
// via skipList.scoreOf(member).
type skipNode struct {
    member   string
    backward *skipNode
    forward  []nodeLink
}

// skipList is a Pugh skiplist ordered by (score asc, member-bytes-lex asc),
// where score is resolved per-comparison through scoreOf. The header node's
// member is "" and is excluded from comparisons (callers always step PAST
// the header before reading).
type skipList struct {
    header  *skipNode
    tail    *skipNode
    length  uint32
    level   int
    rng     *rand.Rand
    scoreOf func(member string) float64
}

func newSkipList(scoreOf func(string) float64) *skipList {
    return newSkipListWithRand(scoreOf, rand.New(rand.NewSource(time.Now().UnixNano())))
}

// newSkipListWithRand is package-private and accepts a caller-owned *rand.Rand.
// Production callers go through newSkipList; the seeded test constructor lives
// exclusively in skiplist_test.go (per spec line 99: "test-only ...
// gated to _test.go and is NOT exported").
func newSkipListWithRand(scoreOf func(string) float64, rng *rand.Rand) *skipList {
    return &skipList{
        header:  &skipNode{forward: make([]nodeLink, skipListMaxLevel)},
        level:   1,
        rng:     rng,
        scoreOf: scoreOf,
    }
}

func (sl *skipList) randomLevel() int {
    lvl := 1
    for sl.rng.Float64() < skipListBranching && lvl < skipListMaxLevel {
        lvl++
    }
    return lvl
}

// lessExisting compares two ALREADY-INSERTED members. Both scores are
// fetched from scoreOf.
func (sl *skipList) lessExisting(a, b string) bool {
    sa, sb := sl.scoreOf(a), sl.scoreOf(b)
    if sa != sb {
        return sa < sb
    }
    return a < b
}

// lessAgainstNew positions a new (member, score) pair relative to an
// already-inserted node `other`. The new pair's score is supplied directly
// (it is not yet in scoreOf at Insert time, or it is the OLD score at
// Delete time — the caller controls the relationship explicitly).
func (sl *skipList) lessAgainstNew(otherMember string, newScore float64, newMember string) bool {
    so := sl.scoreOf(otherMember)
    if so != newScore {
        return so < newScore
    }
    return otherMember < newMember
}

// Insert places (member, score) into the skiplist. PRECONDITION: the parent
// zset has NOT yet written scoreOf(member) — or, equivalently, scoreOf(member)
// already returns `score`. Either is consistent because Insert never reads
// scoreOf for `member` itself; it only reads scoreOf for OTHER nodes during
// traversal.
//
// Insert assumes member is not already present in the skiplist. Caller (zset)
// must call Delete first when updating an existing member.
func (sl *skipList) Insert(member string, score float64) {
    update := make([]*skipNode, skipListMaxLevel)
    rank := make([]uint32, skipListMaxLevel)

    x := sl.header
    for i := sl.level - 1; i >= 0; i-- {
        if i == sl.level-1 {
            rank[i] = 0
        } else {
            rank[i] = rank[i+1]
        }
        for x.forward[i].next != nil &&
            sl.lessAgainstNew(x.forward[i].next.member, score, member) {
            rank[i] += x.forward[i].span
            x = x.forward[i].next
        }
        update[i] = x
    }

    lvl := sl.randomLevel()
    if lvl > sl.level {
        for i := sl.level; i < lvl; i++ {
            rank[i] = 0
            update[i] = sl.header
            update[i].forward[i].span = sl.length
        }
        sl.level = lvl
    }

    n := &skipNode{
        member:  member,
        forward: make([]nodeLink, lvl),
    }
    for i := 0; i < lvl; i++ {
        n.forward[i].next = update[i].forward[i].next
        update[i].forward[i].next = n
        n.forward[i].span = update[i].forward[i].span - (rank[0] - rank[i])
        update[i].forward[i].span = (rank[0] - rank[i]) + 1
    }
    for i := lvl; i < sl.level; i++ {
        update[i].forward[i].span++
    }

    if update[0] == sl.header {
        n.backward = nil
    } else {
        n.backward = update[0]
    }
    if n.forward[0].next != nil {
        n.forward[0].next.backward = n
    } else {
        sl.tail = n
    }
    sl.length++
}

// Delete removes the node identified by (member, score). The `score`
// parameter MUST be the score that was active when the node was inserted
// (i.e. scoreOf(member) AT CALL TIME — caller must Delete BEFORE rewriting
// scores[member]). Returns true if a node was removed, false if not found.
func (sl *skipList) Delete(member string, score float64) bool {
    update := make([]*skipNode, skipListMaxLevel)
    x := sl.header
    for i := sl.level - 1; i >= 0; i-- {
        for x.forward[i].next != nil &&
            sl.lessAgainstNew(x.forward[i].next.member, score, member) {
            x = x.forward[i].next
        }
        update[i] = x
    }
    target := x.forward[0].next
    if target == nil || target.member != member {
        return false
    }
    sl.deleteNode(target, update)
    return true
}

func (sl *skipList) deleteNode(n *skipNode, update []*skipNode) {
    for i := 0; i < sl.level; i++ {
        if i < len(n.forward) && update[i].forward[i].next == n {
            update[i].forward[i].span += n.forward[i].span - 1
            update[i].forward[i].next = n.forward[i].next
        } else {
            update[i].forward[i].span--
        }
    }
    if n.forward[0].next != nil {
        n.forward[0].next.backward = n.backward
    } else {
        sl.tail = n.backward
    }
    for sl.level > 1 && sl.header.forward[sl.level-1].next == nil {
        sl.level--
    }
    sl.length--
}

// RankOf returns the 0-based rank of `member`, or -1 if not present. The
// member's score is read via scoreOf.
func (sl *skipList) RankOf(member string) int {
    score := sl.scoreOf(member)
    rank := uint32(0)
    x := sl.header
    for i := sl.level - 1; i >= 0; i-- {
        for x.forward[i].next != nil {
            cmpMember := x.forward[i].next.member
            if sl.lessAgainstNew(cmpMember, score, member) {
                rank += x.forward[i].span
                x = x.forward[i].next
            } else if cmpMember == member {
                rank += x.forward[i].span
                return int(rank - 1)
            } else {
                break
            }
        }
    }
    return -1
}

// First returns the node at rank 0, or nil if empty.
func (sl *skipList) First() *skipNode {
    return sl.header.forward[0].next
}

// Last returns the node at rank length-1, or nil if empty.
func (sl *skipList) Last() *skipNode {
    return sl.tail
}

// AtRank returns the node at the given 0-based rank, or nil if out of range.
func (sl *skipList) AtRank(rank int) *skipNode {
    if rank < 0 || uint32(rank) >= sl.length {
        return nil
    }
    target := uint32(rank) + 1 // 1-based aligns with span semantics
    traversed := uint32(0)
    x := sl.header
    for i := sl.level - 1; i >= 0; i-- {
        for x.forward[i].next != nil && traversed+x.forward[i].span <= target {
            traversed += x.forward[i].span
            x = x.forward[i].next
        }
        if traversed == target {
            return x
        }
    }
    return nil
}

// FirstInScoreRange returns the first node n satisfying score(n) > min (if
// minExclusive) or score(n) >= min, or nil if none. Per-node scores read
// via scoreOf.
func (sl *skipList) FirstInScoreRange(min float64, minExclusive bool) *skipNode {
    x := sl.header
    for i := sl.level - 1; i >= 0; i-- {
        for x.forward[i].next != nil {
            n := x.forward[i].next
            ns := sl.scoreOf(n.member)
            if minExclusive {
                if ns <= min {
                    x = n
                    continue
                }
            } else {
                if ns < min {
                    x = n
                    continue
                }
            }
            break
        }
    }
    return x.forward[0].next
}

// nodeWithinMax reports whether the node satisfies the upper bound. Score
// is resolved via scoreOf.
func (sl *skipList) nodeWithinMax(n *skipNode, max float64, maxExclusive bool) bool {
    s := sl.scoreOf(n.member)
    if maxExclusive {
        return s < max
    }
    return s <= max
}
```

Notes:
- No exported `MemberLessOrEqualMax` or `CompareMembers`. The bound check is now `sl.nodeWithinMax`, kept package-private to match the rest of the skiplist surface (Round-2 finding N7).
- `Insert` / `Delete` accept the score by parameter so the skiplist never needs to read its own member's score at call time (it only reads OTHER members' scores during positional comparison). Caller-side ordering for `ZAdd`-update path is documented in Task 2.1.

- [ ] **Step 2: Run `gofmt -d ./...` and `go vet ./...`.** Expected: clean.

- [ ] **Step 3: Run `go build ./...`.** Expected: clean (no callers of `skipList` yet, but the file must compile).

- [ ] **Step 4: Commit.**

```bash
git add internal/store/skiplist.go
git commit -m "feat(store): add Pugh skiplist for Phase 3.4 zset"
```

### Task 1.4 — White-box skiplist tests

**Files:**
- Create: `internal/store/skiplist_test.go`

- [ ] **Step 1: Write skiplist white-box tests.**

```go
package store

import (
    "math/rand"
    "sort"
    "testing"
)

// newSkipListWithSeed is the TEST-ONLY constructor for a skiplist with a
// pinned RNG seed. Per spec §"skipList type" line 99, this constructor lives
// exclusively in `_test.go` and is NOT exported from the package — production
// callers go through newSkipList(scoreOf) which seeds from time.Now.
func newSkipListWithSeed(scoreOf func(string) float64, seed int64) *skipList {
    return newSkipListWithRand(scoreOf, rand.New(rand.NewSource(seed)))
}

// scoreFixture is the test-side score table that mirrors what zset.scores
// would provide in production. Tests must keep it in sync with each
// Insert/Delete sequence.
type scoreFixture struct {
    m map[string]float64
}

func newFixture() *scoreFixture                  { return &scoreFixture{m: map[string]float64{}} }
func (f *scoreFixture) get(member string) float64 { return f.m[member] }
func (f *scoreFixture) set(member string, score float64) { f.m[member] = score }
func (f *scoreFixture) del(member string)         { delete(f.m, member) }

type oracleEntry struct {
    score  float64
    member string
}

func oracleLess(a, b oracleEntry) bool {
    if a.score != b.score {
        return a.score < b.score
    }
    return a.member < b.member
}

func sortOracle(o []oracleEntry) {
    sort.SliceStable(o, func(i, j int) bool { return oracleLess(o[i], o[j]) })
}

func TestSkipListInsertSearchDelete(t *testing.T) {
    f := newFixture()
    sl := newSkipListWithSeed(f.get, 1)
    rng := rand.New(rand.NewSource(2))

    var oracle []oracleEntry
    seen := map[string]float64{}

    for i := 0; i < 1000; i++ {
        member := randMember(rng, 6)
        score := rng.NormFloat64()
        if old, ok := seen[member]; ok {
            // Update flow per spec: Delete with OLD score, then rewrite
            // scores, then Insert with NEW score.
            if !sl.Delete(member, old) {
                t.Fatalf("Delete(%q, %v) returned false", member, old)
            }
            for j := range oracle {
                if oracle[j].member == member {
                    oracle = append(oracle[:j], oracle[j+1:]...)
                    break
                }
            }
        }
        f.set(member, score)
        sl.Insert(member, score)
        seen[member] = score
        oracle = append(oracle, oracleEntry{score, member})
        sortOracle(oracle)
    }

    if int(sl.length) != len(oracle) {
        t.Fatalf("length mismatch: sl=%d oracle=%d", sl.length, len(oracle))
    }
    n := sl.First()
    for idx := 0; idx < len(oracle); idx++ {
        if n == nil {
            t.Fatalf("nil at idx=%d, expected %v", idx, oracle[idx])
        }
        if n.member != oracle[idx].member || f.get(n.member) != oracle[idx].score {
            t.Fatalf("idx=%d got (%q,%v) want (%q,%v)", idx, n.member, f.get(n.member), oracle[idx].member, oracle[idx].score)
        }
        n = n.forward[0].next
    }
}

func TestSkipListUpdate(t *testing.T) {
    f := newFixture()
    sl := newSkipListWithSeed(f.get, 3)
    f.set("m", 1)
    sl.Insert("m", 1)
    // Update m: 1 → 5
    sl.Delete("m", 1)
    f.set("m", 5)
    sl.Insert("m", 5)
    if sl.length != 1 {
        t.Fatalf("length=%d want 1", sl.length)
    }
    if n := sl.First(); n == nil || n.member != "m" || f.get(n.member) != 5 {
        t.Fatalf("First=%+v score=%v", n, f.get(n.member))
    }
}

func TestSkipListRankByMember(t *testing.T) {
    f := newFixture()
    sl := newSkipListWithSeed(f.get, 7)
    members := []string{"alpha", "beta", "gamma", "delta", "epsilon"}
    for i, m := range members {
        f.set(m, float64(i))
        sl.Insert(m, float64(i))
    }
    for i, m := range members {
        if r := sl.RankOf(m); r != i {
            t.Fatalf("RankOf(%q)=%d want %d", m, r, i)
        }
    }
    if r := sl.RankOf("missing"); r != -1 {
        t.Fatalf("RankOf(missing)=%d want -1", r)
    }
}

func TestSkipListAtRank(t *testing.T) {
    f := newFixture()
    sl := newSkipListWithSeed(f.get, 11)
    for i := 0; i < 50; i++ {
        m := randMember(rand.New(rand.NewSource(int64(i+1))), 4)
        if _, exists := f.m[m]; exists {
            // Skip duplicates to keep the skiplist invariant (no double insert).
            continue
        }
        f.set(m, float64(i))
        sl.Insert(m, float64(i))
    }
    var asc []*skipNode
    for n := sl.First(); n != nil; n = n.forward[0].next {
        asc = append(asc, n)
    }
    for i := range asc {
        n := sl.AtRank(i)
        if n == nil || n.member != asc[i].member {
            t.Fatalf("AtRank(%d) got %+v want %+v", i, n, asc[i])
        }
    }
    if n := sl.AtRank(-1); n != nil {
        t.Fatalf("AtRank(-1) want nil, got %+v", n)
    }
    if n := sl.AtRank(int(sl.length)); n != nil {
        t.Fatalf("AtRank(length) want nil, got %+v", n)
    }
}

func TestSkipListFirstInScoreRange(t *testing.T) {
    f := newFixture()
    sl := newSkipListWithSeed(f.get, 13)
    for i := 0; i < 10; i++ {
        m := string(rune('a' + i))
        f.set(m, float64(i))
        sl.Insert(m, float64(i))
    }
    cases := []struct {
        min          float64
        minExclusive bool
        wantMember   string
        wantScore    float64
    }{
        {3, false, "d", 3},
        {3, true, "e", 4},
        {-1, false, "a", 0},
        {9.5, false, "", 0}, // beyond end
    }
    for _, c := range cases {
        got := sl.FirstInScoreRange(c.min, c.minExclusive)
        if c.wantMember == "" {
            if got != nil {
                t.Fatalf("FirstInScoreRange(%v,%v) want nil, got %+v", c.min, c.minExclusive, got)
            }
            continue
        }
        if got == nil || got.member != c.wantMember || f.get(got.member) != c.wantScore {
            t.Fatalf("FirstInScoreRange(%v,%v) got member=%q score=%v want (%q,%v)",
                c.min, c.minExclusive, got.member, f.get(got.member), c.wantMember, c.wantScore)
        }
    }
}

func TestSkipListPopFromEnds(t *testing.T) {
    f := newFixture()
    sl := newSkipListWithSeed(f.get, 17)
    for i := 0; i < 5; i++ {
        m := string(rune('a' + i))
        f.set(m, float64(i))
        sl.Insert(m, float64(i))
    }
    seq := []string{"a", "b", "c", "d", "e"}
    for _, want := range seq {
        n := sl.First()
        if n == nil || n.member != want {
            t.Fatalf("First want %q, got %+v", want, n)
        }
        score := f.get(n.member)
        sl.Delete(n.member, score)
        f.del(n.member)
    }
    if sl.length != 0 || sl.First() != nil || sl.Last() != nil {
        t.Fatalf("post-drain length=%d first=%+v last=%+v", sl.length, sl.First(), sl.Last())
    }
}

func TestSkipListSpanInvariant(t *testing.T) {
    f := newFixture()
    sl := newSkipListWithSeed(f.get, 23)
    rng := rand.New(rand.NewSource(29))
    for i := 0; i < 200; i++ {
        m := randMember(rng, 4)
        if _, exists := f.m[m]; exists {
            continue // skip duplicates (zset would route through update path)
        }
        f.set(m, rng.NormFloat64())
        sl.Insert(m, f.get(m))
        // INVARIANT: at every level L, the sum of all forward[L].span values
        // along the level-L chain equals sl.length (the total number of
        // non-header nodes).
        for L := 0; L < sl.level; L++ {
            var sum uint32
            x := sl.header
            for x.forward[L].next != nil {
                sum += x.forward[L].span
                x = x.forward[L].next
            }
            if sum != sl.length {
                t.Fatalf("after insert %d level %d sum=%d length=%d", i, L, sum, sl.length)
            }
        }
    }
}

func randMember(rng *rand.Rand, n int) string {
    b := make([]byte, n)
    for i := range b {
        b[i] = byte('a' + rng.Intn(26))
    }
    return string(b)
}
```

- [ ] **Step 2: Run `go test ./internal/store/... -run TestSkipList -race -v`.** Expected: all pass.

- [ ] **Step 3: Commit.**

```bash
git add internal/store/skiplist_test.go
git commit -m "test(store): white-box skiplist invariants for Phase 3.4"
```

### Task 1.5 — Implement `zset` container type

**Files:**
- Create: `internal/store/zset.go`

- [ ] **Step 1: Write the `zset` container with constructor + helpers used by Chunk 2.**

```go
package store

// zset is the internal sorted-set container. `scores` is the SOLE source of
// truth for member→score (per spec §"Internal data structure"). The
// skiplist stores only member identities; each comparison reads scores via
// the closure passed to newSkipList.
type zset struct {
    scores map[string]float64
    sl     *skipList
}

func newZSet() *zset {
    z := &zset{
        scores: make(map[string]float64),
    }
    z.sl = newSkipList(func(m string) float64 { return z.scores[m] })
    return z
}

// length is exposed for tests and for store internal callers.
func (z *zset) length() int {
    return int(z.sl.length)
}

// add inserts or updates a member. Returns true iff the member was newly
// added (false on pure score update). Caller MUST hold the store lock.
//
// The update sequence is critical to keep skipList comparisons consistent
// per the "skiplist node stores only member" contract:
//   1. on update: sl.Delete(member, oldScore) BEFORE rewriting scores[member]
//   2. scores[member] = newScore
//   3. sl.Insert(member, newScore)
func (z *zset) add(member string, score float64) (added bool) {
    if old, ok := z.scores[member]; ok {
        if old == score {
            return false
        }
        z.sl.Delete(member, old)
        z.scores[member] = score
        z.sl.Insert(member, score)
        return false
    }
    z.scores[member] = score
    z.sl.Insert(member, score)
    return true
}

// remove drops a member; returns whether something was removed. Caller MUST
// hold the store lock.
func (z *zset) remove(member string) bool {
    score, ok := z.scores[member]
    if !ok {
        return false
    }
    z.sl.Delete(member, score)
    delete(z.scores, member)
    return true
}
```

- [ ] **Step 2: Run `gofmt -d ./...`, `go vet ./...`, `go build ./...`.** Expected: clean.

- [ ] **Step 3: Commit.**

```bash
git add internal/store/zset.go
git commit -m "feat(store): add zset container type for Phase 3.4"
```

### Task 1.6 — Add `ZSetRefForTest` white-box helper + whole-value-replace test

**Files:**
- Modify: `internal/store/internal_test.go`

- [ ] **Step 1: Append the helper after `SetExpiredForTest`.**

```go
// ZSetRefForTest returns the zset's underlying scores map and skiplist length
// for whole-value-replace and white-box tests. Returns (nil, 0) if missing or
// non-zset.
func ZSetRefForTest(s *Store, key []byte) (map[string]float64, int) {
    s.mu.Lock()
    defer s.mu.Unlock()

    v, ok := s.data[string(key)]
    if !ok {
        return nil, 0
    }
    if v.kind != kindZSet || v.zset == nil {
        return nil, 0
    }
    return v.zset.scores, v.zset.length()
}
```

- [ ] **Step 2: Append the whole-value-replace test (mirrors the Set / Hash / List versions).**

```go
func TestZAddReplacesZSetKindWholeValue(t *testing.T) {
    s := New()
    if _, err := s.ZAdd([]byte("k"), []float64{1.0}, [][]byte{[]byte("m")}); err != nil {
        t.Fatalf("ZAdd setup: %v", err)
    }
    if k, ok := KindForTest(s, []byte("k")); !ok || k != kindZSet {
        t.Fatalf("expected kindZSet before SET, got k=%d ok=%v", k, ok)
    }
    if scores, slLen := ZSetRefForTest(s, []byte("k")); scores == nil || slLen == 0 {
        t.Fatalf("expected zset ref before SET, got scores=%v slLen=%d", scores, slLen)
    }

    s.Set([]byte("k"), []byte("s"))

    if k, ok := KindForTest(s, []byte("k")); !ok || k != kindString {
        t.Fatalf("expected kindString after SET, got k=%d ok=%v", k, ok)
    }
    if scores, slLen := ZSetRefForTest(s, []byte("k")); scores != nil || slLen != 0 {
        t.Fatalf("expected nil zset ref after SET, got scores=%v slLen=%d", scores, slLen)
    }
}
```

The test references `s.ZAdd`, which lands in Chunk 2. Test stays RED until then.

- [ ] **Step 3: Run `go test ./internal/store/...`.** Expected: COMPILATION FAILURE in the `store [test]` build with `s.ZAdd undefined` (this is the intentional RED state). `go vet ./internal/store/...` will surface the same compile error because vet runs `go build` first. This is the only RED in Chunk 1; closed by Chunk 2 Task 2.1.

### Chunk 1 verification gate (RELAXED)

Because Task 1.6 references `s.ZAdd` which lands in Chunk 2:

- After Tasks 1.1 + 1.2 + 1.3 + 1.4 + 1.5 (no test referencing yet-undefined methods): `gofmt -d ./... && go vet ./... && go test ./... -race -count=1` MUST pass — only the new field, file, and helper are added; existing code paths are byte-for-byte unchanged.
- After Task 1.6 (the whole-value-replace test added): `go test ./internal/store/...` fails to COMPILE with `undefined: s.ZAdd`. `go vet` and `go build` for that package surface the same compile error. This is INTENTIONAL — Chunk 2 Task 2.1 closes the RED state by introducing `ZAdd`. Other Phase 1/2/3.x tests in `command/`, `persistence/`, `resp/`, `server/`, `tests/integration/` packages are still GREEN because they don't depend on `internal/store/internal_test.go`'s new test.

After Chunk 1, dispatch the spec-compliance + code-quality reviewers (subagent-driven-development pattern). On approval, Chunk 2 closes the RED state.

---

## Chunk 2 — Store API: 11 ZSet methods + tests

### Task 2.1 — Implement `ZAdd` + `ZRem` + `ZScore` + `ZCard` (foundation methods)

**Files:**
- Create: `internal/store/zset_methods.go`
- Modify: `internal/store/store.go` (add `ErrInvalidScore` sentinel)

- [ ] **Step 1: Add the `ErrInvalidScore` sentinel to `internal/store/store.go` `var (...)` block.**

```go
var (
    ErrWrongType    = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
    ErrInvalidArgs  = errors.New("store: invalid arguments")
    ErrInvalidScore = errors.New("store: invalid score (NaN or ±Inf)")
)
```

- [ ] **Step 2: Implement the 4 foundation methods in `zset_methods.go`.**

```go
package store

import (
    "math"
    "time"
)

// validScore reports whether f is a finite real number (no NaN, no ±Inf).
// Frozen by the spec; rejected at every API entry point and at every
// computed-result check point.
func validScore(f float64) bool {
    return !math.IsNaN(f) && !math.IsInf(f, 0)
}

// ZAdd inserts or updates members. Returns the count of NEWLY ADDED members
// (members not previously present). Pure score updates do not contribute.
// Defensive: empty members or mismatched lengths return ErrInvalidArgs.
// Any invalid score (NaN / ±Inf) causes (0, ErrInvalidScore) and ZERO state
// changes.
func (s *Store) ZAdd(key []byte, scores []float64, members [][]byte) (int, error) {
    if len(members) == 0 || len(scores) != len(members) {
        return 0, ErrInvalidArgs
    }
    for _, sc := range scores {
        if !validScore(sc) {
            return 0, ErrInvalidScore
        }
    }

    s.mu.Lock()
    defer s.mu.Unlock()
    s.ensureData()

    mapKey := string(key)
    v, exists := s.data[mapKey]
    if exists && v.expired(time.Now()) {
        delete(s.data, mapKey)
        exists = false
        v = value{}
    }
    if exists && v.kind != kindZSet {
        return 0, ErrWrongType
    }
    if !exists {
        v = value{kind: kindZSet, zset: newZSet()}
    } else if v.zset == nil {
        v.zset = newZSet()
    }

    z := v.zset
    added := 0
    for i, m := range members {
        if z.add(string(m), scores[i]) {
            added++
        }
    }

    s.data[mapKey] = v
    return added, nil
}

// ZRem deletes members. Returns the count actually removed. If the zset
// becomes empty, the key is removed. Missing key returns (0, nil).
func (s *Store) ZRem(key []byte, members [][]byte) (int, error) {
    s.mu.Lock()
    defer s.mu.Unlock()
    s.ensureData()

    mapKey := string(key)
    v, ok := s.data[mapKey]
    if !ok {
        return 0, nil
    }
    if v.expired(time.Now()) {
        delete(s.data, mapKey)
        return 0, nil
    }
    if v.kind != kindZSet {
        return 0, ErrWrongType
    }
    if v.zset == nil {
        delete(s.data, mapKey)
        return 0, nil
    }
    if len(members) == 0 {
        return 0, nil
    }

    removed := 0
    for _, m := range members {
        if v.zset.remove(string(m)) {
            removed++
        }
    }
    if v.zset.length() == 0 {
        delete(s.data, mapKey)
    } else {
        s.data[mapKey] = v
    }
    return removed, nil
}

// ZScore returns the score for member.
//   (score, true,  nil)         on hit
//   (0,     false, nil)         on missing key OR missing member
//   (0,     false, ErrWrongType) on type mismatch
func (s *Store) ZScore(key []byte, member []byte) (float64, bool, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    mapKey := string(key)
    v, ok := s.data[mapKey]
    if !ok {
        return 0, false, nil
    }
    if v.expired(time.Now()) {
        delete(s.data, mapKey)
        return 0, false, nil
    }
    if v.kind != kindZSet {
        return 0, false, ErrWrongType
    }
    if v.zset == nil {
        return 0, false, nil
    }
    score, ok := v.zset.scores[string(member)]
    if !ok {
        return 0, false, nil
    }
    return score, true, nil
}

// ZCard returns the cardinality. 0 for missing key.
func (s *Store) ZCard(key []byte) (int, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    mapKey := string(key)
    v, ok := s.data[mapKey]
    if !ok {
        return 0, nil
    }
    if v.expired(time.Now()) {
        delete(s.data, mapKey)
        return 0, nil
    }
    if v.kind != kindZSet {
        return 0, ErrWrongType
    }
    if v.zset == nil {
        return 0, nil
    }
    return v.zset.length(), nil
}
```

- [ ] **Step 3: Run `go test ./internal/store/...`.** Expected: the white-box `TestZAddReplacesZSetKindWholeValue` from Chunk 1 now PASSES (it can call `s.ZAdd`); the rest of the suite is unchanged.

- [ ] **Step 4: Commit.**

```bash
git add internal/store/store.go internal/store/zset_methods.go
git commit -m "feat(store): add ZAdd/ZRem/ZScore/ZCard for Phase 3.4"
```

### Task 2.2 — Implement `ZIncrBy`

**Files:**
- Modify: `internal/store/zset_methods.go`

- [ ] **Step 1: Append `ZIncrBy`.**

```go
// ZIncrBy adds delta to the score of member, creating the zset/member as
// needed. Returns the new score. NaN delta is rejected. If the resulting
// score is non-finite, returns (0, ErrInvalidScore) AND the prior state is
// untouched. Preserves TTL on existing keys.
func (s *Store) ZIncrBy(key []byte, delta float64, member []byte) (float64, error) {
    if math.IsNaN(delta) {
        return 0, ErrInvalidScore
    }

    s.mu.Lock()
    defer s.mu.Unlock()
    s.ensureData()

    mapKey := string(key)
    v, exists := s.data[mapKey]
    if exists && v.expired(time.Now()) {
        delete(s.data, mapKey)
        exists = false
        v = value{}
    }
    if exists && v.kind != kindZSet {
        return 0, ErrWrongType
    }
    if !exists {
        v = value{kind: kindZSet, zset: newZSet()}
    } else if v.zset == nil {
        v.zset = newZSet()
    }

    mk := string(member)
    oldScore, hadMember := v.zset.scores[mk]
    var newScore float64
    if hadMember {
        newScore = oldScore + delta
    } else {
        newScore = delta
    }
    if !validScore(newScore) {
        // Defensive: do not commit any state change. v.zset.add was NOT
        // called yet, so neither scores nor the skiplist were touched.
        // If exists==false we constructed a fresh empty v but never wrote
        // it back to s.data, so it is naturally garbage-collected.
        return 0, ErrInvalidScore
    }

    v.zset.add(mk, newScore)
    s.data[mapKey] = v
    return newScore, nil
}
```

- [ ] **Step 2: Run `go test ./internal/store/...`.** Expected: existing tests still green; ZIncrBy is exercised in Task 2.5.

- [ ] **Step 3: Commit.**

```bash
git add internal/store/zset_methods.go
git commit -m "feat(store): add ZIncrBy with NaN/Inf rejection for Phase 3.4"
```

### Task 2.3 — Implement `ZRange` + `ZRevRange` + `ZRank`

**Files:**
- Modify: `internal/store/zset_methods.go`

- [ ] **Step 1: Append range / rank methods.**

```go
// clipIndex normalizes a possibly-negative index against length and clips to
// [0, length]. Returns the inclusive bounds (start, stop). Result indices may
// satisfy stop < start, in which case the caller should return an empty slice.
func clipIndex(start, stop, length int) (int, int) {
    if start < 0 {
        start += length
    }
    if stop < 0 {
        stop += length
    }
    if start < 0 {
        start = 0
    }
    if stop >= length {
        stop = length - 1
    }
    return start, stop
}

// ZRange returns members in [start, stop] index order. WithScores interleaves
// member,score-bytes (formatted via FormatScore).
func (s *Store) ZRange(key []byte, start, stop int, withScores bool) ([][]byte, error) {
    return s.zrangeImpl(key, start, stop, withScores, false)
}

// ZRevRange returns members in reversed index order.
func (s *Store) ZRevRange(key []byte, start, stop int, withScores bool) ([][]byte, error) {
    return s.zrangeImpl(key, start, stop, withScores, true)
}

func (s *Store) zrangeImpl(key []byte, start, stop int, withScores, reverse bool) ([][]byte, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    mapKey := string(key)
    v, ok := s.data[mapKey]
    if !ok {
        return [][]byte{}, nil
    }
    if v.expired(time.Now()) {
        delete(s.data, mapKey)
        return [][]byte{}, nil
    }
    if v.kind != kindZSet {
        return nil, ErrWrongType
    }
    if v.zset == nil {
        return [][]byte{}, nil
    }
    length := v.zset.length()
    s2, e2 := clipIndex(start, stop, length)
    if s2 > e2 || length == 0 {
        return [][]byte{}, nil
    }

    out := make([][]byte, 0, (e2-s2+1)*scoreFactor(withScores))
    if !reverse {
        n := v.zset.sl.AtRank(s2)
        for i := s2; i <= e2 && n != nil; i++ {
            out = append(out, []byte(n.member))
            if withScores {
                out = append(out, FormatScore(v.zset.scores[n.member]))
            }
            n = n.forward[0].next
        }
        return out, nil
    }
    // Reverse traversal
    n := v.zset.sl.AtRank(length - 1 - s2)
    for i := s2; i <= e2 && n != nil; i++ {
        out = append(out, []byte(n.member))
        if withScores {
            out = append(out, FormatScore(v.zset.scores[n.member]))
        }
        n = n.backward
    }
    return out, nil
}

func scoreFactor(withScores bool) int {
    if withScores {
        return 2
    }
    return 1
}

// ZRank returns the 0-based rank of member.
//   (rank, true,  nil)         on hit
//   (0,    false, nil)         on missing key OR missing member
//   (0,    false, ErrWrongType) on type mismatch
func (s *Store) ZRank(key []byte, member []byte) (int, bool, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    mapKey := string(key)
    v, ok := s.data[mapKey]
    if !ok {
        return 0, false, nil
    }
    if v.expired(time.Now()) {
        delete(s.data, mapKey)
        return 0, false, nil
    }
    if v.kind != kindZSet {
        return 0, false, ErrWrongType
    }
    if v.zset == nil {
        return 0, false, nil
    }
    score, ok := v.zset.scores[string(member)]
    if !ok {
        return 0, false, nil
    }
    _ = score // RankOf reads the score via the closure passed to newSkipList
    return v.zset.sl.RankOf(string(member)), true, nil
}
```

- [ ] **Step 2: Run `go vet ./...` and `go build ./...`.** Expected: clean.

- [ ] **Step 3: Commit.**

```bash
git add internal/store/zset_methods.go
git commit -m "feat(store): add ZRange/ZRevRange/ZRank for Phase 3.4"
```

### Task 2.4 — Implement `ZRangeByScore` + `ZPopMin` + `ZPopMax`

**Files:**
- Modify: `internal/store/zset_methods.go`

- [ ] **Step 1: Append `ScoreBound` + `ZRangeByScore` + `ZPopMin` + `ZPopMax`.**

```go
// ScoreBound represents a parsed min/max bound for ZRangeByScore.
type ScoreBound struct {
    Value     float64
    Exclusive bool
}

// ZRangeByScore returns members whose score is in [min, max] (or open as
// indicated). Empty key returns empty slice; wrong-type returns ErrWrongType.
func (s *Store) ZRangeByScore(key []byte, min, max ScoreBound, withScores bool) ([][]byte, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    mapKey := string(key)
    v, ok := s.data[mapKey]
    if !ok {
        return [][]byte{}, nil
    }
    if v.expired(time.Now()) {
        delete(s.data, mapKey)
        return [][]byte{}, nil
    }
    if v.kind != kindZSet {
        return nil, ErrWrongType
    }
    if v.zset == nil {
        return [][]byte{}, nil
    }

    n := v.zset.sl.FirstInScoreRange(min.Value, min.Exclusive)
    out := make([][]byte, 0)
    for n != nil {
        if !v.zset.sl.nodeWithinMax(n, max.Value, max.Exclusive) {
            break
        }
        out = append(out, []byte(n.member))
        if withScores {
            out = append(out, FormatScore(v.zset.scores[n.member]))
        }
        n = n.forward[0].next
    }
    return out, nil
}

// ZPopMin removes and returns up to `count` smallest (member, score) pairs.
// count <= 0 returns (nil, nil) without modifying the keyspace.
func (s *Store) ZPopMin(key []byte, count int) ([][]byte, error) {
    return s.zpopImpl(key, count, false)
}

// ZPopMax is ZPopMin from the largest end.
func (s *Store) ZPopMax(key []byte, count int) ([][]byte, error) {
    return s.zpopImpl(key, count, true)
}

func (s *Store) zpopImpl(key []byte, count int, fromMax bool) ([][]byte, error) {
    if count <= 0 {
        return nil, nil
    }

    s.mu.Lock()
    defer s.mu.Unlock()
    s.ensureData()

    mapKey := string(key)
    v, ok := s.data[mapKey]
    if !ok {
        return nil, nil
    }
    if v.expired(time.Now()) {
        delete(s.data, mapKey)
        return nil, nil
    }
    if v.kind != kindZSet {
        return nil, ErrWrongType
    }
    if v.zset == nil || v.zset.length() == 0 {
        delete(s.data, mapKey)
        return nil, nil
    }

    pop := count
    if pop > v.zset.length() {
        pop = v.zset.length()
    }
    out := make([][]byte, 0, pop*2)
    for i := 0; i < pop; i++ {
        var n *skipNode
        if fromMax {
            n = v.zset.sl.Last()
        } else {
            n = v.zset.sl.First()
        }
        if n == nil {
            break
        }
        member := n.member
        score := v.zset.scores[member]
        out = append(out, []byte(member), FormatScore(score))
        // remove() Delete-then-delete-from-scores in the correct order so
        // the skiplist's scoreOf still returns `score` during Delete's
        // positional comparison.
        v.zset.remove(member)
    }
    if v.zset.length() == 0 {
        delete(s.data, mapKey)
    } else {
        s.data[mapKey] = v
    }
    return out, nil
}
```

- [ ] **Step 2: Run `go vet ./...` and `go build ./...`.** Expected: clean.

- [ ] **Step 3: Commit.**

```bash
git add internal/store/zset_methods.go
git commit -m "feat(store): add ZRangeByScore/ZPopMin/ZPopMax for Phase 3.4"
```

### Task 2.5 — Black-box unit tests for all 11 methods

**Files:**
- Create: `internal/store/zset_test.go`

- [ ] **Step 1: Write the comprehensive unit-test suite.**

The test file is large (~1100 lines); it implements every test name listed in the spec's §"`internal/store/zset_test.go`" section. Below are the most critical tests; standard happy-path / wrong-type / TTL-preservation tests follow Phase 3.3's patterns and need no special handling.

Required test names (each MUST be present):
- `TestZAddSingleAndMulti`
- `TestZAddNanRejected`, `TestZAddPositiveInfRejected`, `TestZAddNegativeInfRejected`
- `TestZAddPureUpdateReturnsZero`
- `TestZAddWrongType`
- `TestZAddPreservesTTL`
- `TestZAddDefensiveEmpty`
- `TestZRem` (happy / missing / wrong-type / TTL preserved / empty-deletion)
- `TestZScore` (hit / missing-member / missing-key / wrong-type / Inf-not-storable sanity)
- `TestZIncrBy` (create-on-miss / accumulate / delta=0 / NaN / overflow / wrong-type / TTL preserved)
- `TestZCard`
- `TestZRange` / `TestZRevRange`
- `TestZRangeByScore`
- `TestZRank`
- `TestZPopMin` / `TestZPopMax` (default count / count > cardinality / count == 0 / count < 0 / wrong-type / missing key / TTL preserved / empty deletion)
- `TestZSetTieBreakLexOrder`
- `TestZSetTieBreakBinarySafe`
- `TestZSetTieBreakZRankUnderTies`
- `TestZSetTieBreakZPopMinAllEqualScores`
- `TestZSetTieBreakZPopMaxAllEqualScores`

Tie-break example (the most non-obvious test family):

```go
func TestZSetTieBreakZPopMinAllEqualScores(t *testing.T) {
    s := store.New()
    members := [][]byte{[]byte("delta"), []byte("alpha"), []byte("charlie"), []byte("bravo"), []byte("echo")}
    scores := []float64{5, 5, 5, 5, 5}
    if _, err := s.ZAdd([]byte("k"), scores, members); err != nil {
        t.Fatalf("ZAdd: %v", err)
    }
    expected := []string{"alpha", "bravo", "charlie", "delta", "echo"}
    for _, want := range expected {
        out, err := s.ZPopMin([]byte("k"), 1)
        if err != nil {
            t.Fatalf("ZPopMin: %v", err)
        }
        if len(out) != 2 {
            t.Fatalf("ZPopMin len=%d want 2 (member,score)", len(out))
        }
        if string(out[0]) != want {
            t.Fatalf("popped %q, want %q (lex tie-break)", out[0], want)
        }
        if string(out[1]) != "5" {
            t.Fatalf("popped score %q, want %q", out[1], "5")
        }
    }
}
```

ZIncrBy overflow test (existing-member arm):

```go
func TestZIncrByOverflowRejectedNoStateChange(t *testing.T) {
    s := store.New()
    if _, err := s.ZAdd([]byte("k"), []float64{math.MaxFloat64}, [][]byte{[]byte("m")}); err != nil {
        t.Fatalf("ZAdd setup: %v", err)
    }
    _, err := s.ZIncrBy([]byte("k"), math.MaxFloat64, []byte("m"))
    if !errors.Is(err, store.ErrInvalidScore) {
        t.Fatalf("ZIncrBy err=%v want ErrInvalidScore", err)
    }
    score, ok, _ := s.ZScore([]byte("k"), []byte("m"))
    if !ok || score != math.MaxFloat64 {
        t.Fatalf("post-overflow ZScore=(%v, %v) want (MaxFloat64, true)", score, ok)
    }
}
```

ZIncrBy overflow test (NEW-member arm — exercises the `exists=true, hadMember=false` path that ROUND 1 review flagged as untested):

```go
func TestZIncrByOverflowOnNewMemberRejectedNoStateChange(t *testing.T) {
    s := store.New()
    // Seed an existing zset with one unrelated member.
    if _, err := s.ZAdd([]byte("k"), []float64{1.0}, [][]byte{[]byte("m1")}); err != nil {
        t.Fatalf("ZAdd setup: %v", err)
    }
    // ZINCRBY on a NEW member with +Inf delta. newScore == +Inf must be
    // rejected BEFORE any insertion — the new member must NOT appear.
    _, err := s.ZIncrBy([]byte("k"), math.Inf(+1), []byte("newm"))
    if !errors.Is(err, store.ErrInvalidScore) {
        t.Fatalf("ZIncrBy err=%v want ErrInvalidScore", err)
    }
    if card, _ := s.ZCard([]byte("k")); card != 1 {
        t.Fatalf("post-rejection ZCard=%d want 1 (new member must not be created)", card)
    }
    if _, ok, _ := s.ZScore([]byte("k"), []byte("newm")); ok {
        t.Fatalf("ZScore(newm) ok=true — new member leaked into zset despite rejection")
    }
}
```

ZADD whole-value-replace black-box arm:

```go
func TestZAddWrongTypeAfterStringSet(t *testing.T) {
    s := store.New()
    s.Set([]byte("k"), []byte("hello"))
    _, err := s.ZAdd([]byte("k"), []float64{1.0}, [][]byte{[]byte("m")})
    if !errors.Is(err, store.ErrWrongType) {
        t.Fatalf("ZAdd on string returned err=%v want ErrWrongType", err)
    }
    val, ok, _ := s.Get([]byte("k"))
    if !ok || string(val) != "hello" {
        t.Fatalf("string unchanged check: ok=%v val=%q", ok, val)
    }
}
```

ZPopMin count <= 0:

```go
func TestZPopMinNonPositiveCountUnchanged(t *testing.T) {
    s := store.New()
    if _, err := s.ZAdd([]byte("k"), []float64{1, 2, 3}, [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
        t.Fatalf("ZAdd: %v", err)
    }
    for _, count := range []int{0, -1, -100} {
        out, err := s.ZPopMin([]byte("k"), count)
        if err != nil || out != nil {
            t.Fatalf("ZPopMin count=%d err=%v out=%v want (nil,nil)", count, err, out)
        }
        if card, _ := s.ZCard([]byte("k")); card != 3 {
            t.Fatalf("ZCard after count=%d = %d want 3", count, card)
        }
    }
}
```

- [ ] **Step 2: Run `go test ./internal/store/... -race -run TestZ -v`.** Expected: all pass.

- [ ] **Step 3: Commit.**

```bash
git add internal/store/zset_test.go
git commit -m "test(store): black-box tests for 11 ZSet methods incl tie-break for Phase 3.4"
```

### Task 2.6 — Concurrency tests

**Files:**
- Modify: `internal/store/zset_test.go`

- [ ] **Step 1: Append `TestZSetLinearizationInvariant` and `TestZSetExpireConcurrentInvariant`.**

Pattern follows Phase 3.3 `TestSetLinearizationInvariant`:
- `seedList = []int64{1, 2, 3}`, `goroutines = 8`, `opsPerGoroutine = 200`.
- Mixed `ZADD/ZREM/ZINCRBY/ZSCORE/ZCARD/ZRANGE`.
- Final-state assertion: `ZCard == len(ZRange 0 -1)`.
- Every member returned by `ZRange` has matching `ZScore`.

The expire-race test mirrors `TestSetExpireConcurrentInvariant`:
- `goroutines = 2`, `iterations = 500`. One goroutine: `ZADD k 1 m` + `ZREM k m` cycle. Other: `EXPIRE k 60`.
- Assert no unexpected errors. Final state ∈ {key absent + ZCard==0 + TTL==-2; key present with single member + ZCard==1 + ZScore(m)==1 + TTL ∈ {-1, [0, 60]}}.

- [ ] **Step 2: Run `go test ./internal/store/... -race -run TestZSet -count=3 -v`.** Expected: all pass even under repeated runs (`-count=3` catches race-detector flake).

- [ ] **Step 3: Commit.**

```bash
git add internal/store/zset_test.go
git commit -m "test(store): linearization + expire race invariants for Phase 3.4 ZSet"
```

### Chunk 2 verification gate

```
gofmt -l .                                # MUST be empty
go vet ./...                              # MUST be clean
go test ./... -race -count=1 -timeout=120s   # MUST be GREEN
```

After Chunk 2, dispatch the spec-compliance + code-quality reviewers.

---

## Chunk 3 — Dispatcher: 11 handlers + AOF rules + cross-command consistency

### Task 3.0 — Add RESP `Value` test accessors (prerequisite for cross-command consistency tests)

**Files:**
- Modify: `internal/resp/types.go`
- Create: `internal/resp/types_test.go` (or extend an existing test file)

The cross-command consistency test (Task 3.3 step 10) and the witness test (Chunk 4 Task 4.1) need to peek inside `resp.Value` payloads. `Value`'s `bulk` / `array` fields are unexported by package boundary; black-box tests in `internal/command` and `internal/persistence` cannot reach them via the existing public API.

- [ ] **Step 1: Append two minimal test-friendly accessors to `internal/resp/types.go`.**

```go
// BulkBytes returns the raw payload of a bulk-string value. Returns
// (nil, false) for any non-bulk-string value (including null bulk).
// Intended for tests that need byte-equality assertions on payloads.
func (v Value) BulkBytes() ([]byte, bool) {
    if v.typ != valueTypeBulkString {
        return nil, false
    }
    out := make([]byte, len(v.bulk))
    copy(out, v.bulk)
    return out, true
}

// ArrayElements returns a copy of the array's elements. Returns (nil, false)
// for any non-array value. Intended for tests.
func (v Value) ArrayElements() ([]Value, bool) {
    if v.typ != valueTypeArray {
        return nil, false
    }
    out := make([]Value, len(v.array))
    copy(out, v.array)
    return out, true
}
```

- [ ] **Step 2: Add minimal happy-path tests in `types_test.go` (or extend an existing test file).**

```go
package resp_test

import (
    "bytes"
    "testing"

    "xredis/internal/resp"
)

func TestBulkBytesAccessor(t *testing.T) {
    v := resp.BulkString([]byte("abc"))
    b, ok := v.BulkBytes()
    if !ok || !bytes.Equal(b, []byte("abc")) {
        t.Fatalf("BulkBytes=(%q,%v) want (abc,true)", b, ok)
    }
    if _, ok := resp.NullBulkString().BulkBytes(); ok {
        t.Fatal("NullBulkString().BulkBytes() ok=true want false")
    }
    if _, ok := resp.Array(v).BulkBytes(); ok {
        t.Fatal("Array().BulkBytes() ok=true want false")
    }
}

func TestArrayElementsAccessor(t *testing.T) {
    a := resp.Array(resp.BulkString([]byte("x")), resp.BulkString([]byte("y")))
    elems, ok := a.ArrayElements()
    if !ok || len(elems) != 2 {
        t.Fatalf("ArrayElements ok=%v len=%d want (true,2)", ok, len(elems))
    }
    if _, ok := resp.BulkString([]byte("x")).ArrayElements(); ok {
        t.Fatal("BulkString().ArrayElements() ok=true want false")
    }
}
```

- [ ] **Step 3: Add the two test helpers `bulkPayload` and `arrayElementPayload` near the top of `internal/command/dispatcher_test.go`** (they are NOT part of the resp package — they live in the test file that uses them):

```go
func bulkPayload(t *testing.T, v resp.Value) []byte {
    t.Helper()
    b, ok := v.BulkBytes()
    if !ok {
        t.Fatalf("expected bulk-string, got %#v", v)
    }
    return b
}

func arrayElementPayload(t *testing.T, v resp.Value, idx int) []byte {
    t.Helper()
    elems, ok := v.ArrayElements()
    if !ok {
        t.Fatalf("expected array, got %#v", v)
    }
    if idx < 0 || idx >= len(elems) {
        t.Fatalf("index %d out of range (len=%d)", idx, len(elems))
    }
    b, ok := elems[idx].BulkBytes()
    if !ok {
        t.Fatalf("array elem %d expected bulk-string, got %#v", idx, elems[idx])
    }
    return b
}
```

For Chunk 4's `aof_test.go`, copy these two helpers verbatim (they are tiny; package-local duplication is preferable to introducing a new exported test-helper package). Mirror the same pair into `tests/integration/zset_test.go` if integration tests need them.

- [ ] **Step 4: Run `go test ./internal/resp/... -race -count=1`.** Expected: PASS.

- [ ] **Step 5: Commit.**

```bash
git add internal/resp/types.go internal/resp/types_test.go
git commit -m "feat(resp): expose BulkBytes/ArrayElements test accessors for Phase 3.4 cross-command tests"
```

### Task 3.1 — Add error constants + score parser helpers

**Files:**
- Modify: `internal/command/commands.go`

- [ ] **Step 1: Add new constants near the existing `errWrongArity` / `errInvalidInteger`.**

```go
const (
    errWrongArity         = "ERR wrong number of arguments"
    errInvalidInteger     = "ERR value is not an integer or out of range"
    errInvalidFloat       = "ERR value is not a valid float"
    errInvalidMinMaxFloat = "ERR min or max is not a float"
)
```

- [ ] **Step 2: Add helper `parseScore` near the bottom of `commands.go`.**

```go
// parseScore parses a score argument (used by ZADD and ZINCRBY). Accepts
// finite floats AND non-finite literals (inf / nan) as syntactically valid;
// callers (the store) reject non-finite via validScore.
func parseScore(b []byte) (float64, bool) {
    f, err := strconv.ParseFloat(string(b), 64)
    if err != nil {
        return 0, false
    }
    return f, true
}
```

- [ ] **Step 3: Add helper `parseScoreBound` (for ZRANGEBYSCORE).** Per the spec's normative grammar:

```go
// parseScoreBound parses a ZRANGEBYSCORE bound token. Returns
// (bound, true) on success; (zero, false) on rejection. Rejection rules:
//   - empty input
//   - leading whitespace (defensive double-check; strconv.ParseFloat also
//     rejects " 1" but we keep the explicit check so the spec grammar's
//     "no surrounding whitespace" clause is locally readable)
//   - "((" / "(" alone / any other malformed exclusive prefix
//   - NaN bounds (syntactically valid for ParseFloat but semantically rejected)
//   - trailing whitespace (handled by ParseFloat — "1 " fails parsing)
//   - non-numeric junk (handled by ParseFloat)
func parseScoreBound(b []byte) (store.ScoreBound, bool) {
    if len(b) == 0 {
        return store.ScoreBound{}, false
    }
    if b[0] == ' ' || b[0] == '\t' {
        return store.ScoreBound{}, false
    }
    exclusive := false
    if b[0] == '(' {
        exclusive = true
        b = b[1:]
        if len(b) == 0 {
            return store.ScoreBound{}, false
        }
    }
    f, err := strconv.ParseFloat(string(b), 64)
    if err != nil {
        return store.ScoreBound{}, false
    }
    if math.IsNaN(f) {
        return store.ScoreBound{}, false
    }
    return store.ScoreBound{Value: f, Exclusive: exclusive}, true
}
```

(Add `import "math"` at the top of `commands.go` if not already imported.)

- [ ] **Step 4: Run `gofmt -d ./...` and `go vet ./...`.** Expected: clean (constants and helpers may be unused until Task 3.2).

- [ ] **Step 5: Commit.**

```bash
git add internal/command/commands.go
git commit -m "feat(command): add ZSet error constants + score parsers for Phase 3.4"
```

### Task 3.2 — Implement 11 ZSet dispatcher handlers

**Files:**
- Create: `internal/command/zset_commands.go`

- [ ] **Step 1: Implement all 11 handlers in a new file.**

Style follows Phase 3.3's `commands.go` Set handlers. Critical contracts:

- `zadd`: arity ≥ 4 AND `(argc-2) % 2 == 0`; parse all scores up front; map `ErrInvalidScore` → `errInvalidFloat`; map `ErrInvalidArgs`/`ErrWrongType` accordingly. Return `(resp.Integer(added), args, added > 0)` (append iff added > 0).
- `zrem`: arity ≥ 3. Append iff count > 0.
- `zscore`: arity 3. On hit return `resp.BulkString(store.FormatScore(score))`; miss `resp.NullBulkString()`; wrong-type `resp.Error(errWrongTypeMsg)`. Never appends.
- `zincrby`: arity 4. Parse delta; map errors. Return `resp.BulkString(store.FormatScore(newScore))`. Append iff no error.
- `zcard`: arity 2. Return `resp.Integer(card)`. Never appends.
- `zrange` / `zrevrange`: arity 4 or 5. Parse start/stop as ints (`errInvalidInteger`). Optional `WITHSCORES` (case-insensitive). Format scores via `store.FormatScore` if WITHSCORES.
- `zrangebyscore`: arity 4 or 5. Parse min/max via `parseScoreBound`; on failure return `errInvalidMinMaxFloat`. Optional WITHSCORES.
- `zrank`: arity 3. Return `resp.Integer(rank)` or `resp.NullBulkString()`. Never appends.
- `zpopmin` / `zpopmax`: arity 2 or 3. Optional count argument parsed as int (`errInvalidInteger` on parse failure). Pass through to store. Return `resp.ArrayOfBulks(out)`. Append iff `len(out) > 0`.

Skeleton for `zadd` (full code; treat as authoritative):

```go
package command

import (
    "errors"

    "xredis/internal/resp"
    "xredis/internal/store"
)

func (d *Dispatcher) zadd(args [][]byte) (resp.Value, [][]byte, bool) {
    if len(args) < 4 || (len(args)-2)%2 != 0 {
        return wrongArity(), nil, false
    }

    n := (len(args) - 2) / 2
    scores := make([]float64, n)
    members := make([][]byte, n)
    for i := 0; i < n; i++ {
        f, ok := parseScore(args[2+i*2])
        if !ok {
            return resp.Error(errInvalidFloat), nil, false
        }
        scores[i] = f
        members[i] = args[3+i*2]
    }

    added, err := d.store.ZAdd(args[1], scores, members)
    if err != nil {
        switch {
        case errors.Is(err, store.ErrInvalidScore):
            return resp.Error(errInvalidFloat), nil, false
        case errors.Is(err, store.ErrWrongType):
            return resp.Error(errWrongTypeMsg), nil, false
        default:
            return resp.Error("ERR " + compactError(err)), nil, false
        }
    }
    if added > 0 {
        return resp.Integer(int64(added)), args, true
    }
    return resp.Integer(0), nil, false
}
```

(Implement the remaining 10 in the same style. Each returns `(value, appendArgs, shouldAppend)` from a `dispatchWrite` for write commands or just `value` for read commands.)

- [ ] **Step 2: Wire dispatch cases in `internal/command/dispatcher.go`.** Append after the `SDIFF` case:

```go
case "ZADD":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.zadd(args)
    })
case "ZREM":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.zrem(args)
    })
case "ZSCORE":
    return d.zscore(args)
case "ZINCRBY":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.zincrby(args)
    })
case "ZCARD":
    return d.zcard(args)
case "ZRANGE":
    return d.zrange(args)
case "ZREVRANGE":
    return d.zrevrange(args)
case "ZRANGEBYSCORE":
    return d.zrangebyscore(args)
case "ZRANK":
    return d.zrank(args)
case "ZPOPMIN":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.zpopmin(args)
    })
case "ZPOPMAX":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.zpopmax(args)
    })
```

- [ ] **Step 3: Run `go vet ./...` and `go build ./...`.** Expected: clean.

- [ ] **Step 4: Quick smoke via `redis-cli` against an unrun-instance build is not required; tests in Task 3.3 cover behavior.**

- [ ] **Step 5: Commit.**

```bash
git add internal/command/zset_commands.go internal/command/dispatcher.go
git commit -m "feat(command): wire 11 ZSet command handlers for Phase 3.4"
```

### Task 3.3 — Dispatcher tests (happy + wrong arity + wrong type + AOF rules)

**Files:**
- Modify: `internal/command/dispatcher_test.go`

- [ ] **Step 1: Add per-command happy-path tests.** One per command: `TestDispatchZAdd`, `TestDispatchZRem`, etc.

- [ ] **Step 2: Add `TestDispatchZSetCommandsWrongArity` (table-driven).** Required cases (one per command + ZADD odd-args), each asserting:
  - exact `errWrongArity` body via `resp.Error` encoding
  - **zero AOF frames** (using `recordingAppender`)

- [ ] **Step 3: Add `TestDispatchZSetCommandsWrongType` (table-driven).** Each command on a string key, assert `errWrongTypeMsg` body and zero AOF frames.

- [ ] **Step 4: Add NaN/Inf/overflow rejections.**
  - `TestDispatchZAddNanRejected`
  - `TestDispatchZAddPositiveInfRejected`
  - `TestDispatchZAddNegativeInfRejected`
  - `TestDispatchZIncrByOverflow` (per spec: ZADD MaxFloat64 + ZINCRBY MaxFloat64 → exact `errInvalidFloat`, zero AOF, post-state ZSCORE returns MaxFloat64)

- [ ] **Step 5: Add `TestDispatchZRangeByScoreInvalidBound` (table-driven, 7 cases per spec).**

- [ ] **Step 6: Add `TestDispatchZRangeByScoreInfBounds` (positive case).**

- [ ] **Step 7: Add `TestDispatchZRangeWithscoresEncoding` (verify array length 2*N + each odd-index element equals `store.FormatScore(score)`).**

- [ ] **Step 8: Add `TestDispatchZSetAOFAppendRules` (table-driven).** Per spec — assert frame counts and keyspace-unchanged for count<=0 cases:

```go
func TestDispatchZSetAOFAppendRules(t *testing.T) {
    cases := []struct {
        name        string
        setup       func(*command.Dispatcher)
        cmd         [][]byte
        wantFrames  int
        keyUnchanged bool
        unchangedKey []byte
    }{
        {
            name: "ZADD count>0 → 1 frame",
            cmd:  [][]byte{[]byte("ZADD"), []byte("k"), []byte("1"), []byte("m")},
            wantFrames: 1,
        },
        {
            name: "ZADD pure update → 0 frames (in-memory still updated)",
            setup: func(d *command.Dispatcher) {
                d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("1"), []byte("m")})
            },
            cmd:        [][]byte{[]byte("ZADD"), []byte("k"), []byte("5"), []byte("m")},
            wantFrames: 0,
            // Additionally verify ZSCORE returns 5 (in-memory updated).
        },
        {
            name: "ZREM count==0 → 0 frames",
            cmd:  [][]byte{[]byte("ZREM"), []byte("missingkey"), []byte("m")},
            wantFrames: 0,
        },
        {
            name: "ZINCRBY success → 1 frame",
            cmd:  [][]byte{[]byte("ZINCRBY"), []byte("k"), []byte("3.14"), []byte("m")},
            wantFrames: 1,
        },
        {
            name: "ZINCRBY NaN rejection → 0 frames",
            cmd:  [][]byte{[]byte("ZINCRBY"), []byte("k"), []byte("nan"), []byte("m")},
            wantFrames: 0,
        },
        {
            name: "ZPOPMIN non-empty → 1 frame",
            setup: func(d *command.Dispatcher) {
                d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("1"), []byte("m")})
            },
            cmd:        [][]byte{[]byte("ZPOPMIN"), []byte("k")},
            wantFrames: 1,
        },
        {
            name: "ZPOPMIN missing key → 0 frames",
            cmd:  [][]byte{[]byte("ZPOPMIN"), []byte("missingkey")},
            wantFrames: 0,
        },
        {
            name: "ZPOPMIN count==0 → 0 frames, keyspace unchanged",
            setup: func(d *command.Dispatcher) {
                d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("1"), []byte("m")})
            },
            cmd:        [][]byte{[]byte("ZPOPMIN"), []byte("k"), []byte("0")},
            wantFrames: 0,
            keyUnchanged: true,
            unchangedKey: []byte("k"),
        },
        {
            name: "ZPOPMIN count<0 → 0 frames, keyspace unchanged",
            setup: func(d *command.Dispatcher) {
                d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("1"), []byte("m")})
            },
            cmd:        [][]byte{[]byte("ZPOPMIN"), []byte("k"), []byte("-1")},
            wantFrames: 0,
            keyUnchanged: true,
            unchangedKey: []byte("k"),
        },
        {
            name: "ZSCORE never appends",
            setup: func(d *command.Dispatcher) {
                d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("1"), []byte("m")})
            },
            cmd:        [][]byte{[]byte("ZSCORE"), []byte("k"), []byte("m")},
            wantFrames: 0,
        },
        // ZPOPMAX cases mirror ZPOPMIN.
    }
    for _, c := range cases {
        t.Run(c.name, func(t *testing.T) {
            s := store.New()
            rec := &recordingAppender{}
            d := command.NewDispatcher(s, command.WithAppender(rec))
            if c.setup != nil {
                c.setup(d)
                rec.reset() // ignore setup frames; see helper added in Step 0 below
            }
            d.Dispatch(c.cmd)
            if got := len(rec.frames); got != c.wantFrames {
                t.Fatalf("frames=%d want %d", got, c.wantFrames)
            }
            if c.keyUnchanged {
                card, _ := s.ZCard(c.unchangedKey)
                if card == 0 {
                    t.Fatalf("expected key %q unchanged but ZCard=0", c.unchangedKey)
                }
                // Tightness: also verify the original member is still present
                // with the original score (ZCard non-zero alone could be
                // satisfied by a faulty pop-then-reinsert).
                score, ok, _ := s.ZScore(c.unchangedKey, []byte("m"))
                if !ok || score != 1 {
                    t.Fatalf("ZScore(%q,m)=(%v,%v) want (1,true) — original member must persist verbatim",
                        c.unchangedKey, score, ok)
                }
            }
        })
    }
}
```

**Mandatory Chunk 3 helper additions:**

`recordingAppender` already exists in `internal/command/dispatcher_test.go` (Phase 2). It exposes `mu sync.Mutex` and `frames [][][]byte` directly — `len(rec.frames)` substitutes for any `frameCount()` accessor.

This sub-phase adds ONE method on the existing type (idempotent if it slips into a future re-use):

```go
// reset clears recorded frames so a test can scope assertions to a single
// dispatched command after some setup.
func (r *recordingAppender) reset() {
    r.mu.Lock()
    defer r.mu.Unlock()
    r.frames = nil
}
```

- [ ] **Step 9: Add `TestDispatchZSetLazyExpireNoAOF` (per spec).**

```go
func TestDispatchZSetLazyExpireNoAOF(t *testing.T) {
    s := store.New()
    rec := &recordingAppender{}
    d := command.NewDispatcher(s, command.WithAppender(rec))

    // Seed a zset and force-expire (without eager deletion).
    d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("1"), []byte("m")})
    rec.reset()
    store.SetExpiredForTest(s, []byte("k"), time.Unix(1, 0))

    // ZSCORE on expired key: empty / nil reply, 0 frames.
    d.Dispatch([][]byte{[]byte("ZSCORE"), []byte("k"), []byte("m")})
    if got := len(rec.frames); got != 0 {
        t.Fatalf("ZSCORE on expired key: frames=%d want 0", got)
    }

    // ZADD on expired key: succeeds (creates fresh zset). Exactly 1 frame
    // for the ZADD itself; no separate DEL/EXPIREAT for the cleanup.
    rec.reset()
    d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("5"), []byte("newm")})
    if got := len(rec.frames); got != 1 {
        t.Fatalf("ZADD on expired key: frames=%d want 1", got)
    }
    score, ok, _ := s.ZScore([]byte("k"), []byte("newm"))
    if !ok || score != 5 {
        t.Fatalf("post-ZADD ZScore=(%v,%v) want (5,true)", score, ok)
    }
}
```

- [ ] **Step 10: Add `TestZSetScoreFormatCrossCommandConsistency` (per spec).** This is the NORMATIVE single-source-of-truth test.

```go
func TestZSetScoreFormatCrossCommandConsistency(t *testing.T) {
    scores := []struct {
        name string
        in   float64
    }{
        {"zero", 0.0},
        {"neg-zero", math.Copysign(0, -1)},
        {"one", 1.0},
        {"neg-one", -1.0},
        {"three-fourteen", 3.14},
        {"two-pow-53", math.Pow(2, 53)},
        {"one-e-twenty", 1e20},
        {"max-float", math.MaxFloat64},
    }
    for _, sc := range scores {
        t.Run(sc.name, func(t *testing.T) {
            s := store.New()
            d := command.NewDispatcher(s)
            want := store.FormatScore(sc.in)

            scoreLiteral := string(store.FormatScore(sc.in))
            d.Dispatch([][]byte{[]byte("ZADD"), []byte("kRead"), []byte(scoreLiteral), []byte("m")})

            // ZSCORE: bulk → payload bytes
            r1 := d.Dispatch([][]byte{[]byte("ZSCORE"), []byte("kRead"), []byte("m")})
            // ZRANGE WITHSCORES: array element[1] payload
            r2 := d.Dispatch([][]byte{[]byte("ZRANGE"), []byte("kRead"), []byte("0"), []byte("-1"), []byte("WITHSCORES")})
            // ZREVRANGE WITHSCORES
            r3 := d.Dispatch([][]byte{[]byte("ZREVRANGE"), []byte("kRead"), []byte("0"), []byte("-1"), []byte("WITHSCORES")})
            // ZRANGEBYSCORE -inf +inf WITHSCORES
            r4 := d.Dispatch([][]byte{[]byte("ZRANGEBYSCORE"), []byte("kRead"), []byte("-inf"), []byte("+inf"), []byte("WITHSCORES")})
            // ZINCRBY (separate key)
            d.Dispatch([][]byte{[]byte("ZADD"), []byte("kIncr"), []byte("0"), []byte("m")})
            r5 := d.Dispatch([][]byte{[]byte("ZINCRBY"), []byte("kIncr"), []byte(scoreLiteral), []byte("m")})
            // ZPOPMIN (preloaded single-member key)
            d.Dispatch([][]byte{[]byte("ZADD"), []byte("kPop1"), []byte(scoreLiteral), []byte("m")})
            r6 := d.Dispatch([][]byte{[]byte("ZPOPMIN"), []byte("kPop1"), []byte("1")})
            // ZPOPMAX (preloaded single-member key)
            d.Dispatch([][]byte{[]byte("ZADD"), []byte("kPop2"), []byte(scoreLiteral), []byte("m")})
            r7 := d.Dispatch([][]byte{[]byte("ZPOPMAX"), []byte("kPop2"), []byte("1")})

            // Decode each into payload bytes via test helpers (see helpers below).
            got := [][]byte{
                bulkPayload(t, r1),
                arrayElementPayload(t, r2, 1),
                arrayElementPayload(t, r3, 1),
                arrayElementPayload(t, r4, 1),
                bulkPayload(t, r5),
                arrayElementPayload(t, r6, 1),
                arrayElementPayload(t, r7, 1),
            }
            for i, g := range got {
                if !bytes.Equal(g, want) {
                    t.Fatalf("path #%d got %q want %q", i, g, want)
                }
            }
        })
    }
}
```

Helpers `bulkPayload(t, r)` and `arrayElementPayload(t, r, idx)` decode `resp.Value` into the payload bytes. Implement them in the same test file (or reuse if already present from Phase 3.x).

- [ ] **Step 11: Run `go test ./internal/command/... -race -run 'TestDispatchZ|TestZSetScoreFormat' -v`.** Expected: all pass.

- [ ] **Step 12: Commit.**

```bash
git add internal/command/dispatcher_test.go
git commit -m "test(command): dispatcher + AOF + cross-command consistency for Phase 3.4 ZSet"
```

### Chunk 3 verification gate

```
gofmt -l .
go vet ./...
go test ./... -race -count=1 -timeout=120s
```

After Chunk 3, dispatch the spec-compliance + code-quality reviewers.

---

## Chunk 4 — AOF replay + integration + fuzz + README + final verify

### Task 4.1 — AOF replay tests (incl. 2 Critical witness tests)

**Files:**
- Modify: `internal/persistence/aof_test.go`

- [ ] **Step 1: Add the 7 ZSet AOF tests per spec.**

Critical witness tests (verbatim per spec — these MUST be present):

```go
func TestAOFReplayZAddPureUpdateNotPersisted(t *testing.T) {
    dir := t.TempDir()
    s := store.New()
    aof, err := persistence.Open(filepath.Join(dir, "aof"), "everysec", false)
    if err != nil {
        t.Fatal(err)
    }
    d := command.NewDispatcher(s, command.WithAppender(aof))

    d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("1"), []byte("m")})
    d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("5"), []byte("m")})
    aof.Close()

    s2 := store.New()
    truncated, err := persistence.Replay(filepath.Join(dir, "aof"), command.NewDispatcher(s2).Dispatch)
    if err != nil || truncated {
        t.Fatalf("Replay err=%v truncated=%v want (nil,false)", err, truncated)
    }

    score, ok, _ := s2.ZScore([]byte("k"), []byte("m"))
    if !ok || score != 1 {
        t.Fatalf("post-replay ZScore=(%v,%v) want (1,true) — pure update was not persisted", score, ok)
    }
}

func TestAOFReplayZAddPureUpdateCanShiftPopVictim(t *testing.T) {
    dir := t.TempDir()
    s := store.New()
    aof, err := persistence.Open(filepath.Join(dir, "aof"), "everysec", false)
    if err != nil {
        t.Fatal(err)
    }
    rec := &recordingAppender{} // wraps aof to count frames
    appender := &compositeAppender{aof: aof, rec: rec}
    d := command.NewDispatcher(s, command.WithAppender(appender))

    // Step 1: ZADD k 1 a 2 b → AOF gets 1 frame.
    d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("1"), []byte("a"), []byte("2"), []byte("b")})
    if got := len(rec.frames); got != 1 {
        t.Fatalf("after step 1: frames=%d want 1", got)
    }

    // Step 2: ZADD k 3 a (pure update) → AOF still 1 frame.
    d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("3"), []byte("a")})
    if got := len(rec.frames); got != 1 {
        t.Fatalf("after step 2: frames=%d want 1 (pure update not appended)", got)
    }

    // Step 3: ZPOPMIN k → AOF now has 2 frames; popped = ("b", "2").
    popped := d.Dispatch([][]byte{[]byte("ZPOPMIN"), []byte("k")})
    if got := len(rec.frames); got != 2 {
        t.Fatalf("after step 3: frames=%d want 2", got)
    }
    if string(arrayElementPayload(t, popped, 0)) != "b" || string(arrayElementPayload(t, popped, 1)) != "2" {
        t.Fatalf("step 3 popped wrong pair: %v", popped)
    }

    // Step 4: snapshot original survivor.
    origSurvivors := d.Dispatch([][]byte{[]byte("ZRANGE"), []byte("k"), []byte("0"), []byte("-1"), []byte("WITHSCORES")})
    aof.Close()

    // Step 5: replay into fresh store.
    s2 := store.New()
    truncated, err := persistence.Replay(filepath.Join(dir, "aof"), command.NewDispatcher(s2).Dispatch)
    if err != nil || truncated {
        t.Fatalf("Replay err=%v truncated=%v want (nil,false)", err, truncated)
    }
    d2 := command.NewDispatcher(s2)
    replaySurvivors := d2.Dispatch([][]byte{[]byte("ZRANGE"), []byte("k"), []byte("0"), []byte("-1"), []byte("WITHSCORES")})

    // Step 6: assert original survivor is "a"@"3" and replay survivor is "b"@"2".
    if string(arrayElementPayload(t, origSurvivors, 0)) != "a" || string(arrayElementPayload(t, origSurvivors, 1)) != "3" {
        t.Fatalf("orig survivor: %v want [a, 3]", origSurvivors)
    }
    if string(arrayElementPayload(t, replaySurvivors, 0)) != "b" || string(arrayElementPayload(t, replaySurvivors, 1)) != "2" {
        t.Fatalf("replay survivor: %v want [b, 2]", replaySurvivors)
    }
}
```

**Mandatory test scaffolding for Chunk 4 (ship in this Task):**

Append `compositeAppender` to the same test file (10–15 lines):

```go
// compositeAppender forwards every Appender call to BOTH a real persistence
// AOF (for actual on-disk frames the Replay path will consume) AND a
// recordingAppender (for in-test frame-count assertions). Lock/Unlock are
// taken on the AOF side so dispatchWrite's serialization semantics match
// production exactly.
type compositeAppender struct {
    aof *persistence.AOF
    rec *recordingAppender
}

func (c *compositeAppender) Lock()                { c.aof.Lock() }
func (c *compositeAppender) Unlock()              { c.aof.Unlock() }
func (c *compositeAppender) Strict() bool         { return c.aof.Strict() }
func (c *compositeAppender) Append(args [][]byte) error {
    if err := c.aof.Append(args); err != nil {
        return err
    }
    // The dispatcher's Lock/Unlock contract is satisfied by the AOF mutex;
    // recordingAppender owns a separate mutex (it is normally used as the
    // sole appender). Acquire it explicitly here so concurrent test reads
    // of rec.frames are race-free.
    c.rec.Lock()
    defer c.rec.Unlock()
    return c.rec.Append(args)
}
```

If `persistence.AOF` does not export `Lock` / `Unlock` / `Strict`, add the equivalent methods inline (delegating to `aof.mu` and `aof.strict` via small wrappers — these are already part of the `Appender` interface so they MUST exist).

Other tests (less critical, follow patterns from Phase 3.3 AOF tests):
- `TestAOFReplayZAddRoundTrip`
- `TestAOFReplayZIncrByAccumulates`
- `TestAOFReplayZRemEmptyDeletesKey`
- `TestAOFReplayZPopMinDeterministic`
- `TestAOFReplayZPopMaxDeterministic`
- `TestAOFReplayZSetTailTruncation`

- [ ] **Step 2: Run `go test ./internal/persistence/... -race -run 'TestAOFReplayZ' -v`.** Expected: all pass.

- [ ] **Step 3: Commit.**

```bash
git add internal/persistence/aof_test.go
git commit -m "test(persistence): AOF replay incl 2 critical witness tests for Phase 3.4 ZSet"
```

### Task 4.2 — Integration tests over TCP

**Files:**
- Create: `tests/integration/zset_test.go`

- [ ] **Step 1: Write the 9 integration tests per spec.** Use the same TCP / start-server pattern as `tests/integration/set_test.go`.

Test names:
- `TestZSetEndToEndOverTCP`
- `TestZSetWithscoresOverTCP`
- `TestZSetTieBreakOverTCP`
- `TestZSetWrongTypeOverTCP`
- `TestZSetAOFPersistsAcrossRestart`
- `TestZSetZRemEmptyDeletesKeyAcrossRestart`
- `TestZSetZPopMinDeterministicAcrossRestart`
- `TestZSetExpirePersistsAcrossRestart`
- `TestZSetCoexistsWithStringHashListSetOverTCP`

Each test follows the existing `tests/integration/set_test.go` shape (start server, dial, write RESP, parse reply, assert).

- [ ] **Step 2: Run `go test ./tests/integration/... -race -run TestZSet -v -timeout=60s`.** Expected: all pass.

- [ ] **Step 3: Commit.**

```bash
git add tests/integration/zset_test.go
git commit -m "test(integration): end-to-end TCP tests for Phase 3.4 ZSet"
```

### Task 4.3 — Fuzz tests (oracle-cross-check + replay)

**Files:**
- Create: `internal/store/zset_fuzz_test.go`

- [ ] **Step 1: Implement two fuzz functions per spec, with at least 8 hand-crafted seed corpora each.**

```go
package store

import (
    "encoding/binary"
    "math"
    "sort"
    "testing"
)

// FuzzZSetSkipListVsOracle drives random op sequences and compares the
// internal zset against a sorted-slice oracle.
func FuzzZSetSkipListVsOracle(f *testing.F) {
    // Seed corpus: 8 small handcrafted op streams.
    f.Add([]byte{1, 0, 1, 'a', 1, 0, 2, 'b'})
    f.Add([]byte{1, 0, 1, 'a', 2, 'a'})
    f.Add([]byte{1, 0, 1, 'x', 3, 0, 1, 'x'})
    f.Add([]byte{1, 0, 1, 'a', 1, 0, 1, 'b', 1, 0, 1, 'c'})
    f.Add([]byte{1, 0, 1, 'm', 1, 0, 2, 'm', 1, 0, 3, 'm'})
    f.Add([]byte{1, 0, 1, 'a', 1, 0, 1, 'b', 2, 'a', 2, 'b'})
    f.Add([]byte{1, 0, 1, 'a', 1, 0, 1, 'b', 5, 0, 0, 0, 1})
    f.Add([]byte{1, 0, 1, 'k', 1, 0, 2, 'k', 6, 0, 0, 0, 1})

    f.Fuzz(func(t *testing.T, data []byte) {
        z := newZSet()
        oracle := []oracleEntry{}
        for i := 0; i+1 < len(data); {
            op := data[i] % 4
            i++
            switch op {
            case 0: // add
                if i+1+1 > len(data) {
                    return
                }
                score := float64(int8(data[i]))
                i++
                m := string(data[i : i+1])
                i++
                if _, ok := z.scores[m]; ok {
                    for j := range oracle {
                        if oracle[j].member == m {
                            oracle = append(oracle[:j], oracle[j+1:]...)
                            break
                        }
                    }
                }
                // Use the zset.add helper so the spec-compliant Delete-before-
                // rewrite ordering is preserved.
                z.add(m, score)
                oracle = append(oracle, oracleEntry{score, m})
            case 1: // del
                if i+1 > len(data) {
                    return
                }
                m := string(data[i : i+1])
                i++
                if _, ok := z.scores[m]; ok {
                    z.remove(m)
                    for j := range oracle {
                        if oracle[j].member == m {
                            oracle = append(oracle[:j], oracle[j+1:]...)
                            break
                        }
                    }
                }
            case 2: // rank query
                if i+1 > len(data) {
                    return
                }
                m := string(data[i : i+1])
                i++
                if _, ok := z.scores[m]; ok {
                    sort.SliceStable(oracle, func(i, j int) bool { return oracleLess(oracle[i], oracle[j]) })
                    expected := -1
                    for j, e := range oracle {
                        if e.member == m {
                            expected = j
                            break
                        }
                    }
                    got := z.sl.RankOf(m)
                    if got != expected {
                        t.Fatalf("rank(%q): got=%d want=%d", m, got, expected)
                    }
                }
            case 3: // assert traversal == oracle
                sort.SliceStable(oracle, func(i, j int) bool { return oracleLess(oracle[i], oracle[j]) })
                if int(z.sl.length) != len(oracle) {
                    t.Fatalf("length mismatch sl=%d oracle=%d", z.sl.length, len(oracle))
                }
                n := z.sl.First()
                for k := 0; k < len(oracle); k++ {
                    if n.member != oracle[k].member || z.scores[n.member] != oracle[k].score {
                        t.Fatalf("idx=%d sl=(%q,%v) oracle=(%q,%v)", k, n.member, z.scores[n.member], oracle[k].member, oracle[k].score)
                    }
                    n = n.forward[0].next
                }
            }
        }
        _ = binary.BigEndian
        _ = math.NaN
    })
}
```

Implement `FuzzZSetReplay` similarly: build an AOF in-process, then replay into a fresh store, compare states.

- [ ] **Step 2: Run `go test ./internal/store/... -run='^$' -fuzz=FuzzZSetSkipListVsOracle -fuzztime=10s -race`.** Expected: no failures (10s for the gate; 30s in final-verify).

- [ ] **Step 3: Commit.**

```bash
git add internal/store/zset_fuzz_test.go
git commit -m "test(store): fuzz seeds for skiplist vs oracle + replay determinism for Phase 3.4"
```

### Task 4.4 — README

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Append a "Sorted Set Commands (Phase 3.4)" section listing the 11 commands with one-line behavior + the 3 critical sub-phase decisions: ZADD pure-update non-append, NaN/±Inf rejection, conditional replay determinism.**

- [ ] **Step 2: Append a link under "Design details" → `docs/superpowers/specs/2026-05-09-xredis-phase3.4-zset-design.md`.**

- [ ] **Step 3: Commit.**

```bash
git add README.md
git commit -m "docs: README for Phase 3.4 ZSet commands"
```

### Task 4.5 — Final verification gate

- [ ] **Step 1: Run the full gate.**

```
gofmt -l .
go vet ./...
go test ./... -race -count=1 -timeout=120s
go test ./tests/integration/... -race -count=1 -timeout=120s
go test ./internal/store/... -race -run TestZSet -count=3
go test ./internal/store/... -fuzz=FuzzZSetSkipListVsOracle -fuzztime=30s -run='^$'
go test ./internal/store/... -fuzz=FuzzZSetReplay -fuzztime=30s -run='^$'
```

All MUST pass. If any fuzz seed surfaces a regression, fix before declaring complete.

- [ ] **Step 2: Dispatch final cross-package adversarial review.**

- [ ] **Step 3: Commit final cleanup if any review-driven fixes happen.**

After Chunk 4, all 11 ZSet commands ship with their full test surface and the design's two Critical witness tests are green.

---

## Skill References

- @superpowers:test-driven-development — every chunk follows red → green → refactor.
- @superpowers:verification-before-completion — run the verification gate before declaring complete; never claim a chunk is done from in-memory state alone.
- @superpowers:requesting-code-review — after each chunk, dispatch a spec-compliance reviewer + a code-quality reviewer.
- @superpowers:subagent-driven-development — execute this plan; one subagent per task / chunk; reviews between chunks.

## Frozen items (re-asserted from spec)

- 11-command matrix.
- Comparator: `(score asc, member-bytes-lex asc)`.
- `validScore`: rejects NaN AND ±Inf at every API entry point.
- `FormatScore` is the SOLE score-formatting function, exported from `internal/store`.
- AOF rules: ZADD only when newly-added > 0; ZREM only when count > 0; ZINCRBY always on success; ZPOPMIN/MAX verbatim on non-empty.
- ZPOPMIN/MAX with count <= 0 → empty result, no state change, no AOF frame.
- Lazy expiration NEVER produces an AOF frame.
- Cross-replay determinism is conditional on no skipped pure-update ZADDs.
- **`ZIncrBy` overflow invariant** (spec §Frozen items): when `oldScore + delta` is non-finite (±Inf, NaN), the command MUST return `ErrInvalidScore` (wire: `errInvalidFloat`) AND the prior `(member, oldScore)` entry MUST remain unchanged (no member created, no score updated, no TTL touched, no AOF frame). Witnessed by `TestZIncrByOverflowRejectedNoStateChange`, `TestZIncrByOverflowOnNewMemberRejectedNoStateChange`, and `TestDispatchZIncrByOverflow`.
- **Skiplist node identity**: `skipNode` stores ONLY `member` (no cached score). Comparisons fetch scores via `sl.scoreOf(member)`. The seeded constructor `newSkipListWithSeed` is test-only and physically gated to `internal/store/skiplist_test.go`.
- **Internal data structure (sub-phase only)**: ZSet is implemented as a hand-written Pugh skiplist (`p=0.25`, `maxLevel=32`) plus `map[string]float64`. `internal/store/zset.go` holds the `zset` container; `internal/store/skiplist.go` holds the `skipList` itself; both are unexported.
