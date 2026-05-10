# xredis Phase 3.3 — Set Implementation Plan

Status: Draft for review
Author: xredis
Date: 2026-05-09
Sub-phase: 3.3 (after 3.1 Hash, 3.2 List)
Spec: `docs/superpowers/specs/2026-05-09-xredis-phase3.3-set-design.md` (frozen, 3 rounds of review)

## Goals

Implement the 8 Set commands (SADD, SREM, SMEMBERS, SISMEMBER, SCARD, SUNION, SINTER, SDIFF) end-to-end (store → dispatcher → AOF → integration), strictly following the approved spec. Maintain Phase 1/2/3.1/3.2 byte-for-byte unchanged.

## Process

The implementation is divided into 4 chunks. Each chunk follows TDD (red → green → refactor) and ends with a verification gate. Subagent reviews run after each chunk: spec-compliance review, then code-quality review.

| Chunk | Theme | Roughly |
|-------|-------|---------|
| 1 | Foundation: `set` field on `value`, `SetRefForTest`, whole-value-replace test (Hash + List style). | ~25 lines code, ~30 lines tests. |
| 2 | Store API: 8 Set methods + unit tests + linearization test + Set/EXPIRE race + multi-key wrong-type sweep including the lazy-expire-cleanup case. | ~250 lines code, ~600 lines tests. |
| 3 | Dispatcher: 8 handlers + 8 register cases + AOF append-rule tests + multi-key wrong-type at first/middle/last positions for SUNION/SINTER/SDIFF. | ~180 lines code, ~400 lines tests. |
| 4 | AOF replay tests (3 cases) + integration tests over TCP + README + final verification. | ~80 lines code, ~250 lines tests. |

## Verification gate (every chunk)

```
gofmt -d ./...
go vet ./...
go test ./... -race -count=1
```

All MUST pass before declaring the chunk complete. The final verification gate also runs `go test ./tests/integration/... -race -count=1 -timeout=60s`.

**Note**: Chunk 1's Task 1.3 introduces an intentional RED state (referencing `SAdd` before it exists). The whole-suite gate is therefore relaxed for Chunk 1 only — see "Chunk 1 verification gate (relaxed)" below. Every chunk from Chunk 2 onward must produce a green build before proceeding.

---

## Chunk 1 — Foundation

### Task 1.1 — Extend `value` struct with `set` field

File: `internal/store/value.go`

Append one new field to the existing `value` struct (no other changes; `kindSet` is already declared):

```go
type value struct {
    kind      kind
    expiresAt time.Time

    str  []byte
    hash map[string][]byte
    list *list.List
    set  map[string]struct{}
}
```

No semantics change yet. Existing string + hash + list tests remain green. `gofmt -d ./...` MUST be clean.

### Task 1.2 — Add `SetRefForTest` white-box helper

File: `internal/store/internal_test.go`

Append the helper after `ListRefForTest`:

```go
// SetRefForTest returns the set payload reference for a set key, or nil when
// the key is missing or holds a non-set value.
func SetRefForTest(s *Store, key []byte) map[string]struct{} {
    s.mu.Lock()
    defer s.mu.Unlock()

    v, ok := s.data[string(key)]
    if !ok {
        return nil
    }
    if v.kind != kindSet {
        return nil
    }
    return v.set
}
```

### Task 1.3 — Whole-value-replace test (white-box)

File: `internal/store/internal_test.go`

Append a test mirroring `TestSetReplacesHashKindWholeValue` and `TestSetReplacesListKindWholeValue`:

```go
func TestSetReplacesSetKindWholeValue(t *testing.T) {
    s := New()
    if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("m")}); err != nil {
        t.Fatalf("SAdd setup: %v", err)
    }
    if k, ok := KindForTest(s, []byte("k")); !ok || k != kindSet {
        t.Fatalf("expected kindSet before SET, got k=%d ok=%v", k, ok)
    }
    if r := SetRefForTest(s, []byte("k")); r == nil {
        t.Fatal("expected set ref before SET")
    }

    s.Set([]byte("k"), []byte("s"))

    if k, ok := KindForTest(s, []byte("k")); !ok || k != kindString {
        t.Fatalf("expected kindString after SET, got k=%d ok=%v", k, ok)
    }
    if r := SetRefForTest(s, []byte("k")); r != nil {
        t.Fatalf("expected set ref nil after SET, got len=%d", len(r))
    }
}
```

This test stays RED (won't compile) until Task 2.1 lands `SAdd`.

### Chunk 1 verification gate (relaxed)

The whole-test-suite gate is **relaxed** for Chunk 1, mirroring the Phase 3.2 List plan:

- After Task 1.1 + Task 1.2 (field + helper added, no test referencing yet-undefined methods): `gofmt -d ./... && go vet ./... && go test ./... -race -count=1` MUST pass — only the new field is added, existing code paths are byte-for-byte unchanged.
- After Task 1.3: the new test `TestSetReplacesSetKindWholeValue` references the not-yet-existing `SAdd` method, so the `internal/store` package will fail to compile until Task 2.1 lands. **This is intentional RED state.** Do NOT run `go test ./...` here; instead verify the file compiles in isolation only after the full Chunk 2 lands.

The "every chunk's gate must pass" rule applies again starting Chunk 2.

---

## Chunk 2 — Store API

New file: `internal/store/set.go`. New file: `internal/store/set_test.go` (`package store_test`).

### Chunk 2 TDD granularity (note)

Chunk 2 is treated as **a single TDD unit**. Tasks 2.1 — 2.7 are implemented and tested **together**; tests for `SAdd` may reference `SCard` / `SIsMember` / `SetRefForTest` even before those facilities have a "task number" line above them. The Chunk 2 verification gate is the gate that matters.

### Task 2.1 — `SAdd`

```go
// SAdd inserts members into the set keyed by `key`. Returns the count of
// newly-added members (members not already present). Creates a new set when
// the key is missing or expired. Preserves TTL on existing set keys.
// Returns ErrWrongType if the key exists with a non-set kind.
// Defensive contract: SAdd(key, nil) returns (0, nil) without modifying state.
func (s *Store) SAdd(key []byte, members [][]byte) (int, error) {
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
    if exists && v.kind != kindSet {
        return 0, ErrWrongType
    }
    if len(members) == 0 {
        return 0, nil
    }
    if !exists {
        v = value{kind: kindSet, set: make(map[string]struct{})}
    } else if v.set == nil {
        v.set = make(map[string]struct{})
    }

    added := 0
    for _, m := range members {
        mk := string(m)
        if _, ok := v.set[mk]; ok {
            continue
        }
        v.set[mk] = struct{}{}
        added++
    }

    s.data[mapKey] = v
    return added, nil
}
```

Tests in `set_test.go` (RED → GREEN):
- `TestSAddSingleMember`: SAdd k a → (1, nil); subsequent SAdd k a → (0, nil); SCard == 1.
- `TestSAddMultipleMembers`: SAdd k a b c → (3, nil); SAdd k a b d → (1, nil) (only `d` is new); SCard == 4.
- `TestSAddDuplicatesInSameCall`: SAdd k m m m → (1, nil) (duplicates within one call collapse); SCard == 1.
- `TestSAddReturnsWrongTypeForString`: Set k v; SAdd k m returns `(0, ErrWrongType)`. Get k still returns "v".
- `TestSAddOnStringKeyPreservesTTL`: Set k v; SetExpireAt(k, now+10m); SAdd k m → ErrWrongType; assert TTL is unchanged within ±1s.
- `TestSAddPreservesExistingTTL`: SAdd k a; SetExpireAt(k, now+10m); SAdd k b → (1, nil); TTL unchanged.
- `TestSAddReplacesExpiredKey`: Set k v; SetExpireAt(k, time.Unix(1,0)); SAdd k m → (1, nil); subsequent SCard == 1; TTL == -1.
- `TestSAddBinarySafeMembers`: SAdd k []byte{0,'\r','\n',0xff} → (1, nil); SIsMember == true.
- `TestSAddNilMembersDefensive`: SAdd k nil → (0, nil); Exists(k) == 0 (no key created).
- `TestSAddEmptyMembersDefensive`: SAdd k [][]byte{} → (0, nil); Exists(k) == 0.

### Task 2.2 — `SRem`

```go
func (s *Store) SRem(key []byte, members [][]byte) (int, error) {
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
    if v.kind != kindSet {
        return 0, ErrWrongType
    }
    if v.set == nil {
        // Defensive: a kindSet entry with a nil set map should never arise
        // via the public API (SAdd always allocates the map). If somehow
        // present (corrupt state), treat as an empty container and reclaim.
        delete(s.data, mapKey)
        return 0, nil
    }
    if len(members) == 0 {
        return 0, nil
    }

    removed := 0
    for _, m := range members {
        mk := string(m)
        if _, present := v.set[mk]; present {
            delete(v.set, mk)
            removed++
        }
    }

    if len(v.set) == 0 {
        delete(s.data, mapKey)
        return removed, nil
    }
    s.data[mapKey] = v
    return removed, nil
}
```

Tests:
- `TestSRemHappyPath`: SAdd k a b c; SRem k b → (1, nil); SCard == 2.
- `TestSRemMissingMembers`: SAdd k a; SRem k b c → (0, nil); SCard == 1.
- `TestSRemMissingKey`: SRem missing m → (0, nil); no error.
- `TestSRemReturnsWrongType`: Set k v; SRem k m → (0, ErrWrongType).
- `TestSRemEmptiesDeletesKey`: SAdd k a; SRem k a → (1, nil); Exists(k) == 0; subsequent SAdd k b creates fresh key with TTL == -1.
- `TestSRemNilMembersDefensive`: SAdd k a; SRem k nil → (0, nil); SCard still 1.

### Task 2.3 — `SMembers`, `SIsMember`, `SCard`

```go
func (s *Store) SMembers(key []byte) ([][]byte, error) {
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
    if v.kind != kindSet {
        return nil, ErrWrongType
    }
    if v.set == nil {
        return [][]byte{}, nil
    }
    out := make([][]byte, 0, len(v.set))
    for k := range v.set {
        out = append(out, []byte(k))
    }
    return out, nil
}

func (s *Store) SIsMember(key, member []byte) (bool, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    mapKey := string(key)
    v, ok := s.data[mapKey]
    if !ok {
        return false, nil
    }
    if v.expired(time.Now()) {
        delete(s.data, mapKey)
        return false, nil
    }
    if v.kind != kindSet {
        return false, ErrWrongType
    }
    if v.set == nil {
        return false, nil
    }
    _, present := v.set[string(member)]
    return present, nil
}

func (s *Store) SCard(key []byte) (int, error) {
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
    if v.kind != kindSet {
        return 0, ErrWrongType
    }
    if v.set == nil {
        return 0, nil
    }
    return len(v.set), nil
}
```

Note: `SMembers` returns each member as `[]byte(k)`. Go's `[]byte(string)` conversion already allocates a fresh backing array; no `cloneBytes` is required to defend against caller mutation of the map.

Tests:
- `TestSMembersHappy`: SAdd k a b c; SMembers k returns set-equality {a,b,c}; sort to compare.
- `TestSMembersMissing`: SMembers missing returns `([][]byte{}, nil)` — assert non-nil empty slice.
- `TestSMembersWrongType`: Set k v; SMembers k returns `(nil, ErrWrongType)`.
- `TestSIsMemberHit/Miss/MissingKey/WrongType`: covers each.
- `TestSCardHappy/Missing/WrongType`.

### Task 2.4 — `SUnion`, `SInter`, `SDiff` (multi-key)

```go
// scanSetUnderLock is a helper invoked under s.mu (write lock). It runs lazy
// expiration on key, then enforces the kind contract. Returns:
//   ref        : the underlying map (read-only borrow under the held lock); nil for missing
//   wrongType  : true iff the live key is non-set kind
// Caller MUST hold s.mu.
func (s *Store) scanSetUnderLock(key []byte, now time.Time) (ref map[string]struct{}, wrongType bool) {
    mapKey := string(key)
    v, ok := s.data[mapKey]
    if !ok {
        return nil, false
    }
    if v.expired(now) {
        delete(s.data, mapKey)
        return nil, false
    }
    if v.kind != kindSet {
        return nil, true
    }
    return v.set, false
}

func (s *Store) SUnion(keys [][]byte) ([][]byte, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    if len(keys) == 0 {
        return [][]byte{}, nil
    }

    // Two-pass design symmetric with SInter / SDiff: pass 1 sweeps every key
    // to enforce "wrong-type on ANY participating key returns ErrWrongType"
    // BEFORE allocating any output structures. This avoids materializing a
    // partial union when the wrong-type key is at a later index.
    refs := make([]map[string]struct{}, len(keys))
    now := time.Now()
    for i, k := range keys {
        ref, wrong := s.scanSetUnderLock(k, now)
        if wrong {
            return nil, ErrWrongType
        }
        refs[i] = ref
    }

    out := make(map[string]struct{})
    for _, ref := range refs {
        for m := range ref {
            out[m] = struct{}{}
        }
    }

    res := make([][]byte, 0, len(out))
    for m := range out {
        res = append(res, []byte(m))
    }
    return res, nil
}

func (s *Store) SInter(keys [][]byte) ([][]byte, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    if len(keys) == 0 {
        return [][]byte{}, nil
    }

    // Two-pass design: pass 1 sweeps EVERY key in slice-index order to
    // enforce "wrong-type on ANY participating key returns ErrWrongType".
    // Short-circuiting on missing keys is forbidden during pass 1, otherwise
    // a wrong-type at a later index would be silently masked. Lazy expiration
    // of expired keys still runs as part of scanSetUnderLock.
    refs := make([]map[string]struct{}, len(keys))
    anyMissing := false
    now := time.Now()
    for i, k := range keys {
        ref, wrong := s.scanSetUnderLock(k, now)
        if wrong {
            return nil, ErrWrongType
        }
        refs[i] = ref
        if ref == nil {
            anyMissing = true
        }
    }
    if anyMissing {
        // Intersection with an empty set is empty; pass 1 already ruled out
        // wrong-type on every participant.
        return [][]byte{}, nil
    }

    // Choose the smallest set as the iteration base for efficiency.
    smallest := 0
    for i := 1; i < len(refs); i++ {
        if len(refs[i]) < len(refs[smallest]) {
            smallest = i
        }
    }

    out := make([][]byte, 0)
ITER:
    for m := range refs[smallest] {
        for i, ref := range refs {
            if i == smallest {
                continue
            }
            if _, ok := ref[m]; !ok {
                continue ITER
            }
        }
        out = append(out, []byte(m))
    }
    return out, nil
}

func (s *Store) SDiff(keys [][]byte) ([][]byte, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    if len(keys) == 0 {
        return [][]byte{}, nil
    }

    now := time.Now()
    first, wrong := s.scanSetUnderLock(keys[0], now)
    if wrong {
        return nil, ErrWrongType
    }
    if first == nil {
        // Still iterate the rest to enforce wrong-type sweep ordering.
        for i := 1; i < len(keys); i++ {
            _, wrong := s.scanSetUnderLock(keys[i], now)
            if wrong {
                return nil, ErrWrongType
            }
        }
        return [][]byte{}, nil
    }

    rest := make([]map[string]struct{}, 0, len(keys)-1)
    for i := 1; i < len(keys); i++ {
        ref, wrong := s.scanSetUnderLock(keys[i], now)
        if wrong {
            return nil, ErrWrongType
        }
        if ref != nil {
            rest = append(rest, ref)
        }
    }

    out := make([][]byte, 0)
ITER:
    for m := range first {
        for _, ref := range rest {
            if _, ok := ref[m]; ok {
                continue ITER
            }
        }
        out = append(out, []byte(m))
    }
    return out, nil
}
```

Notes:
- `scanSetUnderLock` is a private helper to keep wrong-type semantics consistent across the three multi-key methods. **Key-scan order in all three follows slice-index order** (matching Redis parameter order). The order of elements in the **returned** result slice is unspecified (Go map iteration is randomized).
- Wrong-type rejection terminates iteration immediately with `(nil, ErrWrongType)`. Live participating keys are NOT modified; already-expired keys earlier in the scan ARE lazily deleted.
- For `SDiff` with a missing first key, the spec mandates returning `[][]byte{}` while still surfacing wrong-type errors on subsequent keys (since wrong-type is ANY participating key). The implementation enforces this by continuing the wrong-type sweep over the remaining keys before returning empty.
- Result `[]byte(m)` allocates fresh storage (Go semantics); no double `cloneBytes`.

Tests in `set_test.go`:
- `TestSUnionSingleKey`: SUnion of a single existing set is set-equality with that set's members. Single-key happy path is the floor case for the multi-key commands' arity contract (≥ 1 key). Mirror tests for SInter and SDiff: `TestSInterSingleKey`, `TestSDiffSingleKey`.
- `TestSUnionTwoSets`, `TestSUnionThreeSets`, `TestSUnionAllMissing`, `TestSUnionRepeatedKey`, `TestSUnionWrongTypeFirst/Middle/Last`, `TestSUnionEmptyKeysDefensive`.
- `TestSInterTwoSets`, `TestSInterDisjoint`, `TestSInterMissingFirst`, `TestSInterMissingMiddle`, `TestSInterRepeatedKey`, `TestSInterWrongTypeFirst/Middle/Last`, `TestSInterEmptyKeysDefensive`.
- `TestSInterMissingThenWrongType`: keys `[missing_set, set_b, string_key]`. Asserts `(nil, ErrWrongType)` — proves the two-pass design correctly enforces wrong-type sweep BEFORE short-circuiting on a missing key.
- `TestSDiffTwoSets`, `TestSDiffThreeSets`, `TestSDiffMissingFirst`, `TestSDiffMissingSubsequent`, `TestSDiffRepeatedKey`, `TestSDiffWrongTypeFirst/Middle/Last`, `TestSDiffEmptyKeysDefensive`.
- `TestMultiKeyWrongTypeSweep`: builds 3 sets (s1, s2, s3) AND assigns each a future TTL via `SetExpireAt(now + 10*time.Minute)`; converts each one in turn to a string in turn (overwriting that key); for each of SUnion / SInter / SDiff, calls the multi-key form and asserts: (a) `ErrWrongType` is returned, (b) the two **live participating set keys** are byte-for-byte unchanged — verify via sorted-equality SMembers AND assert their TTL is still within ±1s of the originally-set future TTL (`TTL` returns seconds; tolerance handles clock progression during the test). This proves the spec's full "type, members, AND TTL on live participating keys are unchanged" claim.
- `TestMultiKeyWrongTypeWithLazyExpiredParticipant`: builds s1=set, s2=set with `SetExpireAt(time.Unix(1,0))`, s3=string. Calls `SUnion(s1, s2, s3)`. Assert `(nil, ErrWrongType)`. Assert `Exists(s2) == 0` (lazy-expire ran AND deleted). Assert s1's members unchanged (live participating key untouched). This validates the spec's "lazy-expire deletions allowed; live keys unchanged" claim.
- All multi-key result comparisons sort both sides before equality check.

### Task 2.5 — Linearization invariant test (deterministic concurrent test)

File: `internal/store/set_test.go` — required imports include `"fmt"`, `"math/rand"`, `"sync"`, `"testing"`.

```go
func TestSetLinearizationInvariant(t *testing.T) {
    seeds := []int64{1, 2, 3}
    for _, seed := range seeds {
        seed := seed
        t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
            s := New()
            const goroutines = 8
            const opsPerG = 200
            var wg sync.WaitGroup
            for g := 0; g < goroutines; g++ {
                wg.Add(1)
                go func(g int) {
                    defer wg.Done()
                    r := rand.New(rand.NewSource(seed + int64(g)*1000))
                    for i := 0; i < opsPerG; i++ {
                        m := []byte{byte('a' + r.Intn(8))}
                        switch r.Intn(5) {
                        case 0:
                            s.SAdd([]byte("k"), [][]byte{m})
                        case 1:
                            s.SRem([]byte("k"), [][]byte{m})
                        case 2:
                            s.SIsMember([]byte("k"), m)
                        case 3:
                            s.SCard([]byte("k"))
                        case 4:
                            s.SMembers([]byte("k"))
                        }
                    }
                }(g)
            }
            wg.Wait()
            members, _ := s.SMembers([]byte("k"))
            card, _ := s.SCard([]byte("k"))
            if card != len(members) {
                t.Fatalf("seed=%d: SCard=%d but len(SMembers)=%d (torn state)", seed, card, len(members))
            }
            for _, m := range members {
                ok, _ := s.SIsMember([]byte("k"), m)
                if !ok {
                    t.Fatalf("seed=%d: SMembers reports %q but SIsMember returns false", seed, m)
                }
            }
        })
    }
}
```

### Task 2.6 — Set + EXPIRE race invariant test

```go
func TestSetExpireConcurrentInvariant(t *testing.T) {
    s := New()
    const iterations = 500
    var wg sync.WaitGroup
    wg.Add(2)
    go func() {
        defer wg.Done()
        for i := 0; i < iterations; i++ {
            s.SAdd([]byte("k"), [][]byte{[]byte("m")})
            s.SRem([]byte("k"), [][]byte{[]byte("m")})
        }
    }()
    go func() {
        defer wg.Done()
        for i := 0; i < iterations; i++ {
            s.Expire([]byte("k"), 60*time.Second)
        }
    }()
    wg.Wait()

    // Acceptable terminal states:
    //  A) key absent: SCard==0, TTL==-2.
    //  B) key present with member m: SCard==1, SIsMember(m)==true, TTL ∈ {-1} ∪ [0..60].
    card, _ := s.SCard([]byte("k"))
    ttl := s.TTL([]byte("k"))
    if card == 0 {
        if ttl != -2 {
            t.Fatalf("missing key but TTL=%d (expected -2)", ttl)
        }
    } else if card == 1 {
        ok, _ := s.SIsMember([]byte("k"), []byte("m"))
        if !ok {
            t.Fatalf("SCard=1 but SIsMember(m)=false")
        }
        if !(ttl == -1 || (ttl >= 0 && ttl <= 60)) {
            t.Fatalf("present-key TTL out of range: %d", ttl)
        }
    } else {
        t.Fatalf("unexpected SCard=%d (only 0 or 1 allowed by churn pattern)", card)
    }
}
```

### Task 2.7 — Black-box whole-value-replace test (pair with Task 1.3)

In `set_test.go` (`package store_test`):

```go
func TestSAddThenSetReturnsWrongType(t *testing.T) {
    s := store.New()
    if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("m")}); err != nil {
        t.Fatalf("SAdd: %v", err)
    }
    s.Set([]byte("k"), []byte("v"))
    if _, err := s.SCard([]byte("k")); !errors.Is(err, store.ErrWrongType) {
        t.Fatalf("expected ErrWrongType after SET overwrite, got %v", err)
    }
}
```

### Chunk 2 verification gate

`gofmt -d ./... && go vet ./... && go test ./... -race -count=1` MUST all be GREEN.

---

## Chunk 3 — Dispatcher

File: `internal/command/commands.go` (append handlers).
File: `internal/command/dispatcher.go` (add cases).
File: `internal/command/dispatcher_test.go` (append tests).

### Task 3.1 — `sadd`, `srem`, `smembers`, `sismember`, `scard` handlers

```go
func (d *Dispatcher) sadd(args [][]byte) (resp.Value, [][]byte, bool) {
    if len(args) < 3 {
        return wrongArity(), nil, false
    }
    n, err := d.store.SAdd(args[1], args[2:])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg), nil, false
        }
        return resp.Error("ERR " + compactError(err)), nil, false
    }
    if n > 0 {
        return resp.Integer(int64(n)), args, true
    }
    return resp.Integer(0), nil, false
}

func (d *Dispatcher) srem(args [][]byte) (resp.Value, [][]byte, bool) {
    if len(args) < 3 {
        return wrongArity(), nil, false
    }
    n, err := d.store.SRem(args[1], args[2:])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg), nil, false
        }
        return resp.Error("ERR " + compactError(err)), nil, false
    }
    if n > 0 {
        return resp.Integer(int64(n)), args, true
    }
    return resp.Integer(0), nil, false
}

func (d *Dispatcher) smembers(args [][]byte) resp.Value {
    if len(args) != 2 {
        return wrongArity()
    }
    out, err := d.store.SMembers(args[1])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg)
        }
        return resp.Error("ERR " + compactError(err))
    }
    return resp.ArrayOfBulks(out)
}

func (d *Dispatcher) sismember(args [][]byte) resp.Value {
    if len(args) != 3 {
        return wrongArity()
    }
    present, err := d.store.SIsMember(args[1], args[2])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg)
        }
        return resp.Error("ERR " + compactError(err))
    }
    if present {
        return resp.Integer(1)
    }
    return resp.Integer(0)
}

func (d *Dispatcher) scard(args [][]byte) resp.Value {
    if len(args) != 2 {
        return wrongArity()
    }
    n, err := d.store.SCard(args[1])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg)
        }
        return resp.Error("ERR " + compactError(err))
    }
    return resp.Integer(int64(n))
}
```

### Task 3.2 — `sunion`, `sinter`, `sdiff` handlers

```go
func (d *Dispatcher) sunion(args [][]byte) resp.Value {
    if len(args) < 2 {
        return wrongArity()
    }
    out, err := d.store.SUnion(args[1:])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg)
        }
        return resp.Error("ERR " + compactError(err))
    }
    return resp.ArrayOfBulks(out)
}

func (d *Dispatcher) sinter(args [][]byte) resp.Value {
    if len(args) < 2 {
        return wrongArity()
    }
    out, err := d.store.SInter(args[1:])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg)
        }
        return resp.Error("ERR " + compactError(err))
    }
    return resp.ArrayOfBulks(out)
}

func (d *Dispatcher) sdiff(args [][]byte) resp.Value {
    if len(args) < 2 {
        return wrongArity()
    }
    out, err := d.store.SDiff(args[1:])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg)
        }
        return resp.Error("ERR " + compactError(err))
    }
    return resp.ArrayOfBulks(out)
}
```

### Task 3.3 — Wire 8 cases into `Dispatch`

In `dispatcher.go`, append after the LREM case:

```go
case "SADD":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.sadd(args)
    })
case "SREM":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.srem(args)
    })
case "SMEMBERS":
    return d.smembers(args)
case "SISMEMBER":
    return d.sismember(args)
case "SCARD":
    return d.scard(args)
case "SUNION":
    return d.sunion(args)
case "SINTER":
    return d.sinter(args)
case "SDIFF":
    return d.sdiff(args)
```

### Task 3.4 — Dispatcher tests

In `dispatcher_test.go`, append (each test independent):

- `TestDispatchSAddHappy`: `SADD k a b c` → `:3\r\n`; subsequent `SADD k a b d` → `:1\r\n`; final `SCARD k` → `:4\r\n`.
- `TestDispatchSetCommandsWrongArity` (table-driven): each command's BELOW-minimum arity returns exact `-ERR wrong number of arguments\r\n`. Specifically:
  - `SADD k` → wrong arity (need ≥ 1 member)
  - `SREM k` → wrong arity
  - `SMEMBERS` (no key) → wrong arity
  - `SISMEMBER k` (no member) → wrong arity
  - `SCARD` → wrong arity
  - `SUNION` (no key) → wrong arity
  - `SINTER` (no key) → wrong arity
  - `SDIFF` (no key) → wrong arity
  - And for each, the single-key minimum form must succeed (e.g., `SUNION k` MUST be valid where `k` is a missing or set key, returning `*0\r\n` for missing).
- `TestDispatchSAddOnStringWrongType`: `SET k v` then `SADD k m` → `-WRONGTYPE Operation against a key holding the wrong kind of value\r\n` (exact body).
- `TestDispatchSAddNoChangeDoesNotAppend`: With `recordingAppender`, `SADD k a b`; then `SADD k a b` (all duplicates). Assert appender saw exactly one frame: `["SADD","k","a","b"]`.
- `TestDispatchSAddVerbatimAppendIncludesNoOpMembers`: `SADD k a`; then `SADD k a b c`. Assert second frame is `["SADD","k","a","b","c"]` (verbatim — includes the no-op `a`).
- `TestDispatchSRemHappy`: SAdd k a b c; `SREM k b` → `:1\r\n`.
- `TestDispatchSRemMissingMembers`: SAdd k a; `SREM k b c` → `:0\r\n`; appender saw 0 frames for the failed SREM.
- `TestDispatchSRemEmptiesDeletesKey`: SAdd k a; `SREM k a` → `:1\r\n`; subsequent `EXISTS k` → `:0\r\n`.
- `TestDispatchSRemWrongType`: `SET k v` then `SREM k m` → exact `errWrongTypeMsg` body; appender saw 0 frames.
- `TestDispatchSMembersHappy`: SAdd k a b c; `SMEMBERS k` → array of 3 bulks. **Test asserts as set equality** by parsing the output via a helper `parseFlatBulkArrayToStringSet(t, encoded)` and comparing with `map[string]struct{}{"a":{},"b":{},"c":{}}`.
- `TestDispatchSMembersMissing`: `SMEMBERS missing` → `*0\r\n`.
- `TestDispatchSMembersWrongType`: Set k v; `SMEMBERS k` → exact `errWrongTypeMsg` body.
- `TestDispatchSIsMemberHit/Miss/MissingKey/WrongType`: each case.
- `TestDispatchSCardHappy/Missing/WrongType`.
- `TestDispatchSUnionTwoSets`: Build sets and verify result via set-equality helper.
- `TestDispatchSUnionWrongTypeAtFirstMiddleLast`: 3 cases — wrong-type key positioned at `args[1]`, `args[2]`, `args[3]`. Each asserts exact `errWrongTypeMsg` body. Also assert `recordingAppender` saw 0 frames in each case (read commands don't append regardless, but explicit verification).
- `TestDispatchSInterTwoSets`, `TestDispatchSInterWrongTypeAtFirstMiddleLast`.
- `TestDispatchSInterMissingThenWrongType`: keys `["missing", "string_key"]` (where `string_key` was previously SET). Asserts exact `errWrongTypeMsg` body (not empty array). Mirrors the store-level regression guard.
- `TestDispatchSDiffTwoSets`, `TestDispatchSDiffWrongTypeAtFirstMiddleLast`.

Helper to add (or reuse if already exists in `dispatcher_test.go`):

```go
// parseFlatBulkArrayToStringSet decodes an encoded RESP flat-bulk array
// (e.g. "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n") into a string set for
// order-insensitive equality assertions. Also returns the count of decoded
// elements so callers can assert no element was lost to set deduplication
// (i.e., the server returned no duplicates).
func parseFlatBulkArrayToStringSet(t *testing.T, encoded string) (set map[string]struct{}, count int)

// assertSetReplyEquals decodes the dispatcher's response and asserts BOTH
// that the parsed set equals `want` AND that the array length equals
// `len(want)` (catches accidental duplicate elements).
func assertSetReplyEquals(t *testing.T, dispatcher *command.Dispatcher, want map[string]struct{}, args ...[]byte)
```

Implementation reads the leading `*N\r\n`, then loops N times reading `$L\r\nbody\r\n`, building the map AND tracking the element count. Used only in dispatcher tests; integration tests use a different (network-side) helper that follows the same length-+ set-equality contract.

### Chunk 3 verification gate

`gofmt -d ./... && go vet ./... && go test ./... -race -count=1` GREEN.

---

## Chunk 4 — AOF replay tests, integration, README, final verify

### Task 4.1 — AOF replay tests in `internal/persistence/aof_test.go`

Append:

- `TestAOFReplaySetRoundTrip`: write a closing sequence of `SADD a x`, `SADD a y`, `SREM a x` frames (each as a complete RESP array). Call `Replay`. Assert `(false, nil)`. Assert post-state via `s.SMembers(a)` equals `{y}` (set equality after sorting).
- `TestAOFReplaySetRemEmptyDeletesKey`: write `SADD a x`, `SREM a x`. Replay. Assert `(false, nil)` and `s.Exists([]byte("a")) == 0` (`Exists` takes `keys ...[]byte`).
- `TestAOFReplaySetTailTruncation`: write a complete `SADD a x` frame followed by a partially-written `SREM` frame (matching the spec's example in `2026-05-09-xredis-phase3.3-set-design.md`). The partial frame should be unmistakably truncated — e.g. write the array header `*3\r\n` and the first element `$4\r\nSREM\r\n`, then stop (omit subsequent bulks). This shape cannot be confused with any complete frame. Assert `Replay` returns `(true, nil)`, the file is truncated to the offset right before the partial frame's `*3\r\n` header, and `s.SMembers([]byte("a"))` returns set-equality `{x}` after sorting.

Use existing AOF test helpers (e.g. `writeFrame`, encode-by-hand). Refer to existing Phase 3.2 list AOF tests for the pattern.

### Task 4.2 — Integration tests over TCP: `tests/integration/set_test.go`

Mirror `tests/integration/list_test.go`. Reuse existing helpers `startAOFServer`, `dialServer`, `respCommand`, `assertResponse`, `readRESPResponse`, plus `assertFlatBulkArrayResponse` / `sendAndReadFlatBulkArray` (for ordered list arrays) — but since Set arrays are unordered, add:

```go
// readFlatBulkArrayAsStringSet sends the given RESP request and parses the
// returned RESP array into a string set for order-insensitive assertions.
// Also returns the array length so callers can assert no element was
// lost (i.e., the server returned no accidental duplicates).
func readFlatBulkArrayAsStringSet(t *testing.T, conn net.Conn, reader *bufio.Reader, request string) (set map[string]struct{}, count int)

// assertSetEqualityResponse asserts the RESP array reply equals the expected
// set (as map[string]struct{}) AND has exactly len(want) elements (catches
// accidental duplicate elements in the response).
func assertSetEqualityResponse(t *testing.T, conn net.Conn, reader *bufio.Reader, request string, want map[string]struct{})
```

Tests:
- `TestSetEndToEndOverTCP`: SADD/SCARD/SISMEMBER/SMEMBERS/SREM happy path. SMEMBERS via `assertSetEqualityResponse`.
- `TestSetMultiKeyOverTCP`: SUNION/SINTER/SDIFF over 2 and 3 sets.
- `TestSetWrongTypeOverTCP`: `SET k v` then each Set command on `k` returns `-WRONGTYPE...\r\n`. Plus `SUNION k other` where `k` is a string returns `-WRONGTYPE`.
- `TestSetAOFPersistsAcrossRestart`: SADD a 1 2 3; SREM a 2; restart server (close and reopen with same AOF path); SMEMBERS a returns set-equal {1,3}.
- `TestSetSRemEmptyDeletesKeyAcrossRestart`: SADD a 1; SREM a 1; restart; EXISTS a returns 0.
- `TestSetExpirePersistsAcrossRestart`: SADD a m; EXPIRE a 60; restart; TTL a returns a value in [0, 60].
- `TestSetCoexistsWithHashAndListOverTCP`: HSET h f v + RPUSH l a + SADD s m → all three keys readable via their respective commands, no cross-contamination.

### Task 4.3 — README update

File: `README.md` (repo root).

Append a "Set Commands (Phase 3.3)" subsection with a markdown table mirroring the Hash and List subsections. Add a link to `docs/superpowers/specs/2026-05-09-xredis-phase3.3-set-design.md` under "Design Details".

| Command | Arity | Returns | Notes |
|---------|-------|---------|-------|
| `SADD key member [member ...]` | ≥ 3 | `:N` (newly added) | TTL preserved on existing key |
| `SREM key member [member ...]` | ≥ 3 | `:N` (actually removed) | Empty set deletes key |
| `SMEMBERS key` | 2 | array of bulks (unordered) | empty array for missing |
| `SISMEMBER key member` | 3 | `:0` / `:1` | |
| `SCARD key` | 2 | `:N` (0 for missing) | |
| `SUNION key [key ...]` | ≥ 2 | array of bulks (unordered) | missing keys = empty sets |
| `SINTER key [key ...]` | ≥ 2 | array of bulks (unordered) | empty if any input is empty |
| `SDIFF key [key ...]` | ≥ 2 | array of bulks (unordered) | first set minus subsequents |

### Task 4.4 — Final verification gate

```
gofmt -d ./...
go vet ./...
go test ./... -race -count=1
go test ./tests/integration/... -race -count=1 -timeout=60s
```

All MUST be clean / GREEN before declaring Phase 3.3 shippable.

---

## Risk + Mitigation

| Risk | Mitigation |
|------|------------|
| Concurrent SADD/SREM/SMEMBERS could observe a torn count vs members. | Single-lock linearization invariant test. |
| Multi-key SUNION/SINTER/SDIFF holds the global lock during the entire scan. | Documented in spec Risk table; production guidance is to avoid huge multi-set operations on latency-sensitive paths. |
| Forgetting to emit empty array for missing key in SMEMBERS → would return null bulk. | Explicit `[][]byte{}` returns + integration tests asserting `*0\r\n`. |
| Implementing wrong-type rejection that returns partial result before erroring. | Explicit "first wrong-type returns `(nil, ErrWrongType)`" in store + dispatcher tests covering wrong-type at all positions. |
| `[]byte → string([]byte)` map key conversion misuse (unsafe pointer aliasing). | Stick to canonical `map[string(member)] = struct{}{}` pattern; no `unsafe`. |

## Roll-out

Each chunk completes with the verification gate. After Chunk 4's gate, run a final cross-package adversarial review against the spec. If clean, declare Phase 3.3 shippable.

## Notes for implementers

- DO NOT add `SPOP`, `SRANDMEMBER`, `SMOVE`, `SMISMEMBER`, `SSCAN`, `SUNIONSTORE`, `SINTERSTORE`, `SDIFFSTORE` — explicitly out of Phase 3.3 scope.
- DO NOT change AOF format or replay rules.
- DO NOT modify the value struct beyond adding the `set` field.
- Mirror the helper-naming and test-naming conventions established in Phase 3.1 (Hash) and Phase 3.2 (List).
