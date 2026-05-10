# xredis Phase 3.2 — List Implementation Plan

Status: Draft for review
Author: xredis
Date: 2026-05-09
Sub-phase: 3.2 (after 3.1 Hash)
Spec: `docs/superpowers/specs/2026-05-09-xredis-phase3.2-list-design.md` (frozen, 3 rounds of review)

## Goals

Implement the 9 List commands (LPUSH, RPUSH, LPOP, RPOP, LLEN, LRANGE, LINDEX, LSET, LREM) end-to-end (store → dispatcher → AOF → integration), strictly following the approved spec. Maintain Phase 1/2/3.1 byte-for-byte unchanged.

## Process

The implementation is divided into 4 chunks. Each chunk follows TDD (red → green → refactor) and ends with a verification gate. Subagent reviews run after each chunk: spec-compliance review, then code-quality review.

| Chunk | Theme | Roughly |
|-------|-------|---------|
| 1 | Foundation: value field, white-box helper, ListRefForTest, value-replace test. | ~30 lines code, ~30 lines tests. |
| 2 | Store API: 9 List methods + unit tests + linearization test + LIST/EXPIRE race test. | ~250 lines code, ~600 lines tests. |
| 3 | Dispatcher: 9 handlers + register cases + AOF append-rule tests. | ~200 lines code, ~400 lines tests. |
| 4 | AOF replay tests + integration tests over TCP + README + final verification. | ~80 lines code, ~250 lines tests. |

## Verification gate (every chunk)

```
gofmt -d ./...
go vet ./...
go test ./... -race -count=1
```

All MUST pass before declaring the chunk complete. The final verification gate also runs `go test ./tests/integration/... -race -count=1 -timeout=60s`.

---

## Chunk 1 — Foundation

### Task 1.1 — Extend `value` struct with `list` field

File: `internal/store/value.go`

Add the import for `container/list` and one new field:

```go
package store

import (
    "container/list"
    "time"
)

// kind enum unchanged (already includes kindList).

type value struct {
    kind      kind
    expiresAt time.Time

    str  []byte
    hash map[string][]byte
    list *list.List
}
```

No semantics change yet. Existing string + hash tests remain green. `gofmt -d ./...` MUST be clean.

### Task 1.2 — Add `ListRefForTest` white-box helper

File: `internal/store/internal_test.go`

Append the helper alongside `KindForTest` and `HashRefForTest`:

```go
// ListRefForTest returns the list payload reference for a list key, or nil
// when the key is missing or holds a non-list value.
func ListRefForTest(s *Store, key []byte) *list.List {
    s.mu.Lock()
    defer s.mu.Unlock()

    v, ok := s.data[string(key)]
    if !ok {
        return nil
    }
    if v.kind != kindList {
        return nil
    }
    return v.list
}
```

Add `"container/list"` to the imports. Same locking discipline as the other helpers.

### Task 1.3 — Add `TestSetReplacesListKindWholeValue`

File: `internal/store/internal_test.go`

Append a parallel-shaped test to `TestSetReplacesHashKindWholeValue`. We cannot call `LPush` here yet (it doesn't exist until Chunk 2). To keep the foundation chunk self-contained, this test is **deferred** to the end of Chunk 2 (Task 2.7) when `LPush` is available. Do NOT put placeholder code in 1.3; it is a known forward-reference.

### Task 1.4 — Verification gate

```
gofmt -d ./...
go vet ./...
go test ./... -race -count=1
```

All green. The new `list` field on `value` is silently introduced; nothing exercises it yet.

### Subagent review after Chunk 1

- Spec-compliance review (focus: did Chunk 1 add exactly the foundation pieces named in the spec? No accidental scope creep into Chunk 2).
- Code-quality review (focus: import order, naming, helper visibility).

---

## Chunk 2 — List store API

This chunk adds all 9 List methods with full unit-test coverage. New file: `internal/store/list.go`. New file: `internal/store/list_test.go`.

### Task 2.1 — `LPush` and `RPush`

File: `internal/store/list.go`

```go
package store

import (
    "container/list"
    "time"
)

// LPush prepends values in argument order. After LPush k a b c on an empty list,
// the list is [c, b, a]. Returns the new list length. Creates a fresh list when
// the key is missing or expired. Preserves TTL on existing list keys.
// Returns ErrWrongType if the key exists with a non-list kind.
func (s *Store) LPush(key []byte, values [][]byte) (int, error) {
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
    if exists && v.kind != kindList {
        return 0, ErrWrongType
    }
    if !exists {
        v = value{kind: kindList, list: list.New()}
    } else if v.list == nil {
        v.list = list.New()
    }

    for _, val := range values {
        v.list.PushFront(cloneBytes(val))
    }

    s.data[mapKey] = v
    return v.list.Len(), nil
}

// RPush is symmetric to LPush, appending to the tail.
func (s *Store) RPush(key []byte, values [][]byte) (int, error) {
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
    if exists && v.kind != kindList {
        return 0, ErrWrongType
    }
    if !exists {
        v = value{kind: kindList, list: list.New()}
    } else if v.list == nil {
        v.list = list.New()
    }

    for _, val := range values {
        v.list.PushBack(cloneBytes(val))
    }

    s.data[mapKey] = v
    return v.list.Len(), nil
}
```

Tests (`internal/store/list_test.go`, `package store_test`):

- `TestLPushSingleAndMultiOrder`: `LPush k a` → list is `[a]`; `LPush k b c d` → list is `[d, c, b, a]` (verify by `LRange 0 -1` once `LRange` exists; **for this task, verify via `LIndex` once added** — see Task 2.2/2.3 ordering note below).
- `TestRPushSingleAndMultiOrder`: parallel.
- `TestLPushOnStringWrongType`: `Set k "v"` then `LPush k a` returns `ErrWrongType`; key still string. **Additionally**: pre-set TTL via `SetExpireAt(future)`; the `LPush` failure MUST NOT modify TTL — assert `s.TTL([]byte("k"))` is unchanged (within an integer-second tolerance).
- `TestLPushPreservesTTL`: `LPush k a`; `SetExpireAt(future)`; `LPush k b`; verify `TTL > 0`.
- `TestLPushReplacesExpiredKey`: `LPush k a`; `SetExpireAt(time.Unix(1,0))` (past); `LPush k b` succeeds; new TTL is unset; new list is `[b]`.
- `TestLPushBinarySafe`: `LPush k []byte{0, '\r', '\n', 0xff}`; verify after `LIndex 0` (added next).

**Note on test ordering**: tasks 2.1/2.2/2.3 in this plan are written as separate Red phases for clarity. The implementer MAY combine them into one TDD cycle (red one method, then green it; or red all three at once and green together). What matters is the cumulative test coverage matches Section "Test coverage required" in the spec.

### Task 2.2 — `LLen` and `LIndex`

```go
// LLen returns the number of elements in the list. 0 for missing key.
func (s *Store) LLen(key []byte) (int, error) {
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
    if v.kind != kindList {
        return 0, ErrWrongType
    }
    if v.list == nil {
        return 0, nil
    }
    return v.list.Len(), nil
}

// LIndex returns the element at index (Redis negative-index semantics).
// (value, true, nil) on hit; (nil, false, nil) on out-of-range or missing key;
// (nil, false, ErrWrongType) on type mismatch.
func (s *Store) LIndex(key []byte, index int) ([]byte, bool, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    mapKey := string(key)
    v, ok := s.data[mapKey]
    if !ok {
        return nil, false, nil
    }
    if v.expired(time.Now()) {
        delete(s.data, mapKey)
        return nil, false, nil
    }
    if v.kind != kindList {
        return nil, false, ErrWrongType
    }
    if v.list == nil {
        return nil, false, nil
    }
    n := v.list.Len()
    if index < 0 {
        index += n
    }
    if index < 0 || index >= n {
        return nil, false, nil
    }
    e := v.list.Front()
    for i := 0; i < index; i++ {
        e = e.Next()
    }
    raw, _ := e.Value.([]byte)
    return cloneBytes(raw), true, nil
}
```

Tests:

- `TestLLenHappy/Missing/WrongType`.
- `TestLIndexHit`: list `[a, b, c]`; `LIndex 0` → `("a", true, nil)`; `LIndex 2` → `("c", true, nil)`; `LIndex -1` → `("c", true, nil)`; `LIndex -3` → `("a", true, nil)`.
- `TestLIndexOutOfRange`: `LIndex 99` → `(nil, false, nil)`; `LIndex -99` → `(nil, false, nil)`.
- `TestLIndexMissingKey/WrongType`.

### Task 2.3 — `LRange`

```go
// LRange returns elements in the closed interval [start, stop] applying
// Redis negative-index semantics. Returns an empty slice (not nil) for
// missing key, empty range, or out-of-range.
func (s *Store) LRange(key []byte, start, stop int) ([][]byte, error) {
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
    if v.kind != kindList {
        return nil, ErrWrongType
    }
    if v.list == nil {
        return [][]byte{}, nil
    }
    n := v.list.Len()
    if start < 0 {
        start += n
        if start < 0 {
            start = 0
        }
    }
    if stop < 0 {
        stop += n
    }
    if stop >= n {
        stop = n - 1
    }
    if start > stop || start >= n {
        return [][]byte{}, nil
    }

    out := make([][]byte, 0, stop-start+1)
    e := v.list.Front()
    for i := 0; i < start; i++ {
        e = e.Next()
    }
    for i := start; i <= stop; i++ {
        raw, _ := e.Value.([]byte)
        out = append(out, cloneBytes(raw))
        e = e.Next()
    }
    return out, nil
}
```

Tests:

- `TestLRangeHappyFull`: `LPush k a b c` → list `[c, b, a]`; `LRange 0 -1` → `[c, b, a]`.
- `TestLRangeHappyMiddle`, `TestLRangeStartGreaterThanStop`, `TestLRangeNegativeIndices`, `TestLRangeOutOfRangeStart` (worked example: `LRange k 99 99` on a 3-element list → empty), `TestLRangeMissingKey` (empty slice, nil error).
- `TestLRangeWrongType`.
- `TestLRangeEmptyRangeNegativeBoth`: list `[a, b, c]`, `LRange k -100 -50` → `[]` (after normalization start=0, stop=-47, start > stop → empty).

### Task 2.4 — `LPop` and `RPop`

```go
// LPop removes and returns the head element. Removes the key if the list
// becomes empty. (value, true, nil) on success; (nil, false, nil) on missing/empty;
// (nil, false, ErrWrongType) on type mismatch.
func (s *Store) LPop(key []byte) ([]byte, bool, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    mapKey := string(key)
    v, ok := s.data[mapKey]
    if !ok {
        return nil, false, nil
    }
    if v.expired(time.Now()) {
        delete(s.data, mapKey)
        return nil, false, nil
    }
    if v.kind != kindList {
        return nil, false, ErrWrongType
    }
    if v.list == nil || v.list.Len() == 0 {
        delete(s.data, mapKey)
        return nil, false, nil
    }

    front := v.list.Front()
    raw, _ := front.Value.([]byte)
    out := cloneBytes(raw)
    v.list.Remove(front)

    if v.list.Len() == 0 {
        delete(s.data, mapKey)
        return out, true, nil
    }
    s.data[mapKey] = v
    return out, true, nil
}

// RPop is symmetric.
func (s *Store) RPop(key []byte) ([]byte, bool, error) { /* … */ }
```

Tests:

- `TestLPopHappy/RPopHappy`: round-trip a 3-element list. After all 3 pops the key is absent.
- `TestLPopMissing` and `TestRPopMissing`: returns `(nil, false, nil)`, no error.
- `TestLPopWrongType/RPopWrongType`: returns `ErrWrongType`.
- `TestLPopDeletesKeyWhenEmptyAfterPop`: `LPush k a`; `LPop k`; `Exists==0`; subsequent `LPush k b` creates a fresh key with no TTL.

### Task 2.5 — `LSet`

```go
type LSetResult int

const (
    LSetOK LSetResult = iota
    LSetMissingKey
    LSetIndexOutOfRange
)

// LSet updates the element at index. Preserves TTL on success.
// When err != nil, the returned LSetResult MUST be ignored (caller
// dispatches on the error first).
func (s *Store) LSet(key []byte, index int, val []byte) (LSetResult, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    mapKey := string(key)
    v, ok := s.data[mapKey]
    if !ok {
        return LSetMissingKey, nil
    }
    if v.expired(time.Now()) {
        delete(s.data, mapKey)
        return LSetMissingKey, nil
    }
    if v.kind != kindList {
        var zero LSetResult
        return zero, ErrWrongType
    }
    if v.list == nil {
        return LSetMissingKey, nil
    }
    n := v.list.Len()
    if index < 0 {
        index += n
    }
    if index < 0 || index >= n {
        return LSetIndexOutOfRange, nil
    }
    e := v.list.Front()
    for i := 0; i < index; i++ {
        e = e.Next()
    }
    e.Value = cloneBytes(val)
    return LSetOK, nil
}
```

Tests:

- `TestLSetHappy`: list `[a, b, c]`, `LSet 1 z`, `LIndex 1` → `"z"`.
- `TestLSetNegativeIndex`: `LSet -1 z`, `LIndex -1` → `"z"`.
- `TestLSetMissingKey`: `LSet 0 v` on missing key returns `LSetMissingKey`.
- `TestLSetOutOfRange`: `LSet 99 v` returns `LSetIndexOutOfRange`.
- `TestLSetWrongType`: returns `ErrWrongType`.
- `TestLSetTTLPreserved`: `LPush k a`; `SetExpireAt(future)`; `LSet 0 b`; assert `TTL > 0` and value reflects.
- `TestLSetNoOpStillSucceeds` (frozen): list `[v]`; `LSet 0 v` → `(LSetOK, nil)`; `LIndex 0` still `"v"`; `LLen==1`; TTL unchanged. This locks the store contract — store does NOT optimize-out the no-op.

### Task 2.6 — `LRem`

```go
// LRem removes elements equal to val:
//   count > 0: from head, up to count matches.
//   count < 0: from tail, up to |count| matches (without overflow on MinInt64).
//   count == 0: remove all matches.
// Removes the key if the list becomes empty.
func (s *Store) LRem(key []byte, count int64, val []byte) (int, error) {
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
    if v.kind != kindList {
        return 0, ErrWrongType
    }
    if v.list == nil {
        return 0, nil
    }

    removed := 0

    // Determine direction and termination predicate.
    // count > 0: scan front->back; stop when removed == count.
    // count < 0: scan back->front; stop when count + int64(removed) == 0
    //            (== removing |count| items without ever computing -count).
    // count == 0: scan front->back; never stop early.
    matches := func(e *list.Element) bool {
        raw, _ := e.Value.([]byte)
        return bytes.Equal(raw, val)
    }

    if count >= 0 {
        e := v.list.Front()
        for e != nil {
            next := e.Next()
            if matches(e) {
                v.list.Remove(e)
                removed++
                if count > 0 && int64(removed) == count {
                    break
                }
            }
            e = next
        }
    } else {
        e := v.list.Back()
        for e != nil {
            prev := e.Prev()
            if matches(e) {
                v.list.Remove(e)
                removed++
                if count+int64(removed) == 0 {
                    break
                }
            }
            e = prev
        }
    }

    if v.list.Len() == 0 {
        delete(s.data, mapKey)
        return removed, nil
    }
    s.data[mapKey] = v
    return removed, nil
}
```

Use the standard library `bytes.Equal` for value comparison; add `"bytes"` to the imports of `internal/store/list.go`. Replace the `bytesEqual(raw, val)` reference in the matcher with `bytes.Equal(raw, val)`. Avoid hand-rolling a comparator — `hash.go` doesn't have one and there's no reason for `list.go` to introduce one.

Tests:

- `TestLRemPositiveCount`: list `[a, x, b, x, c, x]`; `LRem 2 x`; result `[a, b, c, x]`; returned count `2`.
- `TestLRemNegativeCount`: parallel from the tail.
- `TestLRemZeroCount`: removes all; key deleted if list becomes empty.
- `TestLRemNotFound`: returns 0; no error.
- `TestLRemMissingKey`: returns 0; no error.
- `TestLRemWrongType`: returns `ErrWrongType`.
- `TestLRemMaxInt64`: list `[a, x, b, x]`; `LRem(math.MaxInt64, x)` → returned count `2`; result `[a, b]`.
- `TestLRemMinInt64DirectionAsymmetric`: this test is **direction-sensitive** and catches `-count`-overflow regressions that a symmetric list would miss. List = `[x, A, x, B]`. `LRem(math.MinInt64, x)` MUST scan tail→head and remove element `[2]` first (the second `x`). Verify the partial-removal path by **also** asserting that a tail-bounded variant works: separately set up `[x, A, x, B]` and call `LRem(-1, x)`; result MUST be `[x, A, B]` (the LATER `x` was removed; the earlier one survives). The combination "MinInt64 removes both" + "-1 removes only the tail-most one" is what would fail under a buggy `-count` implementation if it accidentally treats negative counts as positive.
  - Concretely: `LRem(-1, x)` on `[x, A, x, B]` → result `[x, A, B]`, returned count `1`. If a buggy impl treats `-1` as "head→tail, count=1", the result would be `[A, x, B]` and the test fails immediately.
  - Then on a fresh `[x, A, x, B]`: `LRem(math.MinInt64, x)` → result `[A, B]`, returned count `2`. If implementation tries `abs := -count` it overflows to `math.MinInt64` (negative), and the comparison `int64(removed) == abs` never holds, but the loop continues until empty, so the FINAL result coincides with the correct one — **this is why the asymmetric `LRem(-1, ...)` test runs side-by-side and provides the actual regression guard**.
- `TestLRemEmptyKeyAfterAllRemoved`: list `[x, x]`; `LRem 0 x`; `Exists==0`.

### Task 2.7 — Whole-value-replace test (deferred from Task 1.3)

File: `internal/store/internal_test.go`

Add the test now that `LPush` is callable:

```go
func TestSetReplacesListKindWholeValue(t *testing.T) {
    s := New()
    if _, err := s.LPush([]byte("k"), [][]byte{[]byte("v")}); err != nil {
        t.Fatalf("LPush setup: %v", err)
    }
    if k, ok := KindForTest(s, []byte("k")); !ok || k != kindList {
        t.Fatalf("expected kindList before SET, got k=%d ok=%v", k, ok)
    }
    if l := ListRefForTest(s, []byte("k")); l == nil {
        t.Fatal("expected list ref before SET")
    }

    s.Set([]byte("k"), []byte("s"))

    if k, ok := KindForTest(s, []byte("k")); !ok || k != kindString {
        t.Fatalf("expected kindString after SET, got k=%d ok=%v", k, ok)
    }
    if l := ListRefForTest(s, []byte("k")); l != nil {
        t.Fatalf("expected list ref nil after SET, got len=%d", l.Len())
    }
}
```

Plus a black-box arm in `list_test.go`:

```go
func TestLPushThenSetReturnsWrongType(t *testing.T) {
    s := store.New()
    if _, err := s.LPush([]byte("k"), [][]byte{[]byte("v")}); err != nil {
        t.Fatal(err)
    }
    s.Set([]byte("k"), []byte("s"))
    if _, err := s.LRange([]byte("k"), 0, -1); !errors.Is(err, store.ErrWrongType) {
        t.Fatalf("expected ErrWrongType, got %v", err)
    }
}
```

### Task 2.8 — Linearization invariant test

File: `internal/store/list_test.go`

Mirror `TestHashLinearizationInvariant`:

```go
func TestListLinearizationInvariant(t *testing.T) {
    seedList := []int64{1, 2, 3}
    const goroutines = 8
    const opsPerGoroutine = 200

    for _, seed := range seedList {
        seed := seed
        t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
            s := store.New()
            // seed with one element so LSET/LINDEX have something to target initially.
            if _, err := s.RPush([]byte("k"), [][]byte{[]byte("seed")}); err != nil {
                t.Fatal(err)
            }

            rng := rand.New(rand.NewSource(seed))
            seeds := make([]int64, goroutines)
            for i := range seeds {
                seeds[i] = rng.Int63()
            }

            var wg sync.WaitGroup
            var errCount atomic.Int64
            for g := 0; g < goroutines; g++ {
                wg.Add(1)
                go func(gseed int64) {
                    defer wg.Done()
                    grng := rand.New(rand.NewSource(gseed))
                    for i := 0; i < opsPerGoroutine; i++ {
                        switch grng.Intn(9) {
                        case 0:
                            if _, err := s.LPush([]byte("k"), [][]byte{[]byte("v")}); err != nil {
                                errCount.Add(1); return
                            }
                        case 1:
                            if _, err := s.RPush([]byte("k"), [][]byte{[]byte("v")}); err != nil {
                                errCount.Add(1); return
                            }
                        case 2:
                            if _, _, err := s.LPop([]byte("k")); err != nil {
                                errCount.Add(1); return
                            }
                        case 3:
                            if _, _, err := s.RPop([]byte("k")); err != nil {
                                errCount.Add(1); return
                            }
                        case 4:
                            if _, err := s.LLen([]byte("k")); err != nil {
                                errCount.Add(1); return
                            }
                        case 5:
                            if _, err := s.LRange([]byte("k"), 0, -1); err != nil {
                                errCount.Add(1); return
                            }
                        case 6:
                            if _, _, err := s.LIndex([]byte("k"), 0); err != nil {
                                errCount.Add(1); return
                            }
                        case 7:
                            // LSet on index 0 if list non-empty.
                            n, _ := s.LLen([]byte("k"))
                            if n > 0 {
                                if _, err := s.LSet([]byte("k"), 0, []byte("v")); err != nil {
                                    // LSetMissingKey is fine; ErrWrongType not.
                                    if errors.Is(err, store.ErrWrongType) {
                                        errCount.Add(1); return
                                    }
                                }
                            }
                        case 8:
                            if _, err := s.LRem([]byte("k"), 1, []byte("v")); err != nil {
                                errCount.Add(1); return
                            }
                        }
                    }
                }(seeds[g])
            }
            wg.Wait()

            if errCount.Load() != 0 {
                t.Fatalf("unexpected list op errors: %d", errCount.Load())
            }

            // Final invariant: LLen == len(LRange 0 -1); every LRange element matches LIndex(i).
            n, err := s.LLen([]byte("k"))
            if err != nil {
                t.Fatalf("LLen: %v", err)
            }
            slice, err := s.LRange([]byte("k"), 0, -1)
            if err != nil {
                t.Fatalf("LRange: %v", err)
            }
            if n != len(slice) {
                t.Fatalf("LLen(%d) != len(LRange) (%d)", n, len(slice))
            }
            for i, want := range slice {
                got, ok, err := s.LIndex([]byte("k"), i)
                if err != nil || !ok {
                    t.Fatalf("LIndex(%d) ok=%v err=%v", i, ok, err)
                }
                if !bytes.Equal(got, want) {
                    t.Fatalf("LIndex(%d)=%q LRange[%d]=%q", i, got, i, want)
                }
            }
        })
    }
}
```

### Task 2.9 — List + EXPIRE race invariant test

```go
func TestListExpireConcurrentInvariant(t *testing.T) {
    s := store.New()
    if _, err := s.RPush([]byte("k"), [][]byte{[]byte("v")}); err != nil {
        t.Fatal(err)
    }
    const iterations = 500

    var errCount atomic.Int64
    var wg sync.WaitGroup
    wg.Add(2)

    go func() {
        defer wg.Done()
        for i := 0; i < iterations; i++ {
            if _, err := s.RPush([]byte("k"), [][]byte{[]byte("v")}); err != nil {
                errCount.Add(1); return
            }
            if _, _, err := s.LPop([]byte("k")); err != nil {
                errCount.Add(1); return
            }
        }
    }()
    go func() {
        defer wg.Done()
        for i := 0; i < iterations; i++ {
            _ = s.Expire([]byte("k"), 60*time.Second)
        }
    }()
    wg.Wait()

    if got := errCount.Load(); got != 0 {
        t.Fatalf("RPush/LPop goroutine encountered %d unexpected errors", got)
    }

    n := s.Exists([]byte("k"))
    switch n {
    case 0:
        if ll, err := s.LLen([]byte("k")); err != nil || ll != 0 {
            t.Fatalf("Exists=0 but LLen=%d err=%v", ll, err)
        }
        if ttl := s.TTL([]byte("k")); ttl != -2 {
            t.Fatalf("Exists=0 but TTL=%d (want -2)", ttl)
        }
    case 1:
        ll, err := s.LLen([]byte("k"))
        if err != nil || ll != 1 {
            t.Fatalf("Exists=1 but LLen=%d err=%v", ll, err)
        }
        head, ok, err := s.LIndex([]byte("k"), 0)
        if err != nil || !ok || string(head) != "v" {
            t.Fatalf("Exists=1, LLen=1, but LIndex(0)=%q ok=%v err=%v", head, ok, err)
        }
        ttl := s.TTL([]byte("k"))
        if !(ttl == -1 || (ttl >= 0 && ttl <= 60)) {
            t.Fatalf("Exists=1 TTL outside expected range: %d", ttl)
        }
    default:
        t.Fatalf("unexpected Exists value: %d", n)
    }
}
```

### Task 2.10 — Verification gate

```
gofmt -d ./...
go vet ./...
go test ./... -race -count=1
```

All green. Total runtime should remain under ~10s on a developer laptop.

### Subagent review after Chunk 2

- Spec-compliance review (focus: every command in the spec's "Store API additions" section is implemented; signatures match; tests cover spec's "Test coverage required" matrix verbatim including binary-safe, MinInt64, no-op LSET, two-arm whole-value-replace).
- Code-quality review (focus: locking discipline, cloneBytes consistency, lazy-expiration first-step, empty-container deletion, idiom).

---

## Chunk 3 — Dispatcher integration + AOF rules

### Task 3.1 — Add 9 List handlers to `internal/command/commands.go`

Append after the Hash handlers, before `parseDurationSeconds`. New error constants near the top (or alongside `errWrongTypeMsg`):

```go
const (
    errNoSuchKey       = "ERR no such key"
    errIndexOutOfRange = "ERR index out of range"
)
```

```go
func (d *Dispatcher) lpush(args [][]byte) (resp.Value, [][]byte, bool) {
    if len(args) < 3 {
        return wrongArity(), nil, false
    }
    n, err := d.store.LPush(args[1], args[2:])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg), nil, false
        }
        return resp.Error("ERR " + compactError(err)), nil, false
    }
    return resp.Integer(int64(n)), args, true
}

func (d *Dispatcher) rpush(args [][]byte) (resp.Value, [][]byte, bool) { /* parallel */ }

func (d *Dispatcher) lpop(args [][]byte) (resp.Value, [][]byte, bool) {
    if len(args) != 2 {
        return wrongArity(), nil, false
    }
    val, ok, err := d.store.LPop(args[1])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg), nil, false
        }
        return resp.Error("ERR " + compactError(err)), nil, false
    }
    if !ok {
        return resp.NullBulkString(), nil, false
    }
    return resp.BulkString(val), args, true
}

func (d *Dispatcher) rpop(args [][]byte) (resp.Value, [][]byte, bool) { /* parallel */ }

func (d *Dispatcher) llen(args [][]byte) resp.Value {
    if len(args) != 2 {
        return wrongArity()
    }
    n, err := d.store.LLen(args[1])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg)
        }
        return resp.Error("ERR " + compactError(err))
    }
    return resp.Integer(int64(n))
}

func (d *Dispatcher) lrange(args [][]byte) resp.Value {
    if len(args) != 4 {
        return wrongArity()
    }
    start, err := strconv.ParseInt(string(args[2]), 10, 64)
    if err != nil {
        return resp.Error(errInvalidInteger)
    }
    stop, err := strconv.ParseInt(string(args[3]), 10, 64)
    if err != nil {
        return resp.Error(errInvalidInteger)
    }
    out, err := d.store.LRange(args[1], int(start), int(stop))
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg)
        }
        return resp.Error("ERR " + compactError(err))
    }
    return resp.ArrayOfBulks(out)
}

func (d *Dispatcher) lindex(args [][]byte) resp.Value {
    if len(args) != 3 {
        return wrongArity()
    }
    idx, err := strconv.ParseInt(string(args[2]), 10, 64)
    if err != nil {
        return resp.Error(errInvalidInteger)
    }
    val, ok, err := d.store.LIndex(args[1], int(idx))
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg)
        }
        return resp.Error("ERR " + compactError(err))
    }
    if !ok {
        return resp.NullBulkString()
    }
    return resp.BulkString(val)
}

func (d *Dispatcher) lset(args [][]byte) (resp.Value, [][]byte, bool) {
    if len(args) != 4 {
        return wrongArity(), nil, false
    }
    idx, err := strconv.ParseInt(string(args[2]), 10, 64)
    if err != nil {
        return resp.Error(errInvalidInteger), nil, false
    }
    res, err := d.store.LSet(args[1], int(idx), args[3])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg), nil, false
        }
        return resp.Error("ERR " + compactError(err)), nil, false
    }
    switch res {
    case store.LSetOK:
        return resp.SimpleString("OK"), args, true
    case store.LSetMissingKey:
        return resp.Error(errNoSuchKey), nil, false
    case store.LSetIndexOutOfRange:
        return resp.Error(errIndexOutOfRange), nil, false
    default:
        return resp.Error("ERR internal error"), nil, false
    }
}
```

**Note on `LSet` ErrWrongType return value**: in `internal/store/list.go`, the `LSet` ErrWrongType branch should return a discarded zero-result for clarity. Use `var zero LSetResult; return zero, ErrWrongType` rather than `return 0, ErrWrongType` (the latter is the same value as `LSetOK` and reads ambiguously). Document in the `LSet` doc comment that `LSetResult` MUST be ignored when `err != nil`.

```go
func (d *Dispatcher) lrem(args [][]byte) (resp.Value, [][]byte, bool) {
    if len(args) != 4 {
        return wrongArity(), nil, false
    }
    count, err := strconv.ParseInt(string(args[2]), 10, 64)
    if err != nil {
        return resp.Error(errInvalidInteger), nil, false
    }
    n, err := d.store.LRem(args[1], count, args[3])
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
```

**Note on `int(start)` etc. in LRANGE/LINDEX**: these widths are unrelated to the LREM count hazard — they parse RESP integer bounds within int range. Out-of-range values are clamped by store-layer normalization. (Acceptable: an attacker passing `2**62` for `start`/`stop`/`index` cannot cause panic; `int(int64)` truncates but the store layer validates against `n` afterward. Cross-platform behavior on 32-bit is the same as Redis: indices beyond representable int are clamped to int range; tests on 64-bit Go are sufficient since CI is 64-bit.)

### Task 3.2 — Wire into `Dispatch` switch

File: `internal/command/dispatcher.go`

Add 9 cases after the existing Hash cases:

```go
case "LPUSH":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.lpush(args)
    })
case "RPUSH":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.rpush(args)
    })
case "LPOP":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.lpop(args)
    })
case "RPOP":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.rpop(args)
    })
case "LLEN":
    return d.llen(args)
case "LRANGE":
    return d.lrange(args)
case "LINDEX":
    return d.lindex(args)
case "LSET":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.lset(args)
    })
case "LREM":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.lrem(args)
    })
```

### Task 3.3 — Dispatcher tests

File: `internal/command/dispatcher_test.go`

Add tests after the Hash dispatcher tests. Use the existing `recordingAppender` mock pattern from Phase 2.

Per command:

- **Happy path** (LPUSH/RPUSH multi-element; LPOP/RPOP head/tail; LLEN; LRANGE full + neg indices; LINDEX hit/miss; LSET happy; LREM positive count)
- **Wrong arity** (per command)
- **Wrong type** (use `SET k v` then call each List command on `k`; assert exact `errWrongTypeMsg` body)
- **Invalid integer** (`LRANGE k abc 0` etc.) → `errInvalidInteger`
- **LSET on missing key** → exact match `errNoSuchKey`
- **LSET out-of-range** → exact match `errIndexOutOfRange`
- **LREM count == 0 / >0 / <0** smoke (signed pass-through)

AOF append-rule tests (using `recordingAppender`):

- LPUSH/RPUSH success → append verbatim. Wrong-type / wrong-arity → no append.
- LPOP/RPOP non-nil → append verbatim. Empty/missing → no append. Wrong-type → no append.
- LSET success → append verbatim. **Including `old == new` no-op (call LSET twice with same value; both append.)** Missing-key / out-of-range / wrong-type → no append.
- LREM count > 0 → append verbatim. count == 0 (no matches) → no append. Wrong-type → no append.
- LLEN / LRANGE / LINDEX → never append (under any input).

Provide one example for the "no-op LSET still appends" test. **Note**: `resp.Value` in this codebase exposes only `IsError()`, `ErrorMessage()`, `IsInteger()`, `IntegerValue()`. There is NO `IsSimpleString()` / `SimpleStringValue()`. To assert `+OK`, use the existing encoding pipeline (whatever the dispatcher tests already use) or compare the raw encoded bytes:

```go
func TestDispatchLSetNoOpStillAppends(t *testing.T) {
    s := store.New()
    appender := &recordingAppender{}
    d := command.NewDispatcher(s, command.WithAppender(appender))

    // setup: list with one element "v"
    _ = d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("v")})
    appender.frames = nil // reset by direct field access (already used in existing tests)

    out := d.Dispatch([][]byte{[]byte("LSET"), []byte("k"), []byte("0"), []byte("v")})

    var buf bytes.Buffer
    if err := resp.Encode(&buf, out); err != nil {
        t.Fatalf("encode: %v", err)
    }
    if got, want := buf.String(), "+OK\r\n"; got != want {
        t.Fatalf("expected %q got %q", want, got)
    }

    assertFrames(t, appender.frames, []string{"LSET", "k", "0", "v"})
}
```

`recordingAppender`, its `frames` field, and `assertFrames` already exist in `internal/command/dispatcher_test.go`; reuse them as in Phase 2/3.1 tests. Verify their actual signature with `rg "func assertFrames|type recordingAppender" internal/command/dispatcher_test.go` before writing the call site.

If `resp.Encode` has a different signature (the implementer should `rg "^func Encode" internal/resp`), match the actual function. If no `Encode` exists at the package level, look for `Value.WriteTo(w io.Writer)` or similar method.

### Task 3.4 — Verification gate

```
gofmt -d ./...
go vet ./...
go test ./... -race -count=1
```

### Subagent review after Chunk 3

- Spec-compliance review (focus: each AOF rule from the spec's table is exercised; LSET no-op append behavior exercised).
- Code-quality review (focus: error-string constants reused, no string-matching against error.Error() text in handlers).

---

## Chunk 4 — AOF replay tests + integration tests + README + final verification

### Task 4.1 — AOF replay tests

File: `internal/persistence/aof_test.go`

`Replay` actual signature (do NOT modify): `func Replay(path string, dispatch Dispatch) (truncated bool, err error)` from `internal/persistence/replay.go`. On healthy replay → `(false, nil)`. On detected partial-tail → it truncates the file in place and returns `(true, nil)`. On strict-mode this is escalated separately (existing Phase 2 behavior — Phase 3.2 does not change it).

Append:

- `TestAOFReplayListRoundTrip`: write a sequence of `RPUSH a x`, `RPUSH a y`, `LSET a 0 z`, `LREM a 0 z` to an in-process AOF (do NOT include the final `LPOP a` — that would empty and delete the key, defeating the round-trip assertion). Close; `Replay`; assert `Replay` returns `(false, nil)` and the post-state shows `LRange("a", 0, -1) == [y]` (`LSET` overwrote position 0 with `z`, `LREM 0 z` removed the only `z`, leaving `[y]`).
- `TestAOFReplayListPopEmptyDeletesKey`: `RPUSH a x` then `LPOP a` ; replay; `Exists("a") == 0`. Assert `(false, nil)`.
- `TestAOFReplayListLremEmptyDeletesKey`: `RPUSH a x` then `LREM a 0 x`; replay; `Exists("a") == 0`. Assert `(false, nil)`.
- `TestAOFReplayListTailTruncation`: write a valid `RPUSH a x` frame followed by an obviously truncated final frame (e.g. via `appendGarbage` or by direct file-write of a partial RESP array such as `"*4\r\n$4\r\nLREM\r\n$1\r\na\r\n"` — missing the trailing count + value bulks). Invoke `Replay`. Assert: (1) returned `truncated == true, err == nil`; (2) the file size after replay equals the post-RPUSH-frame offset (i.e. the partial frame was physically truncated); (3) the in-memory `Store` shows `a == [x]`. Use existing `internal/persistence` test fixtures (the existing AOF tests already build files this way; reuse the helper if any exists, or inline the file-construction).

Do not modify `Replay` itself.

### Task 4.2 — Integration tests

File: `tests/integration/list_test.go` (NEW). Reuse the existing `package integration_test` and the actual helpers from this package:

| Helper | Source file | Purpose |
|--------|-------------|---------|
| `startServer(t)` | `tests/integration/xredis_test.go` | Boot a no-AOF server. |
| `startAOFServer(t, cfg)` | `tests/integration/aof_test.go` | Boot an AOF-enabled server with `cfg`. |
| `dialServer(t, addr)` | `xredis_test.go` | Open a TCP connection. |
| `respCommand(args ...string)` | `xredis_test.go` | Build a RESP request frame. |
| `assertResponse(t, conn, reader, request, want)` | `xredis_test.go` | Send RESP request and assert exact RESP response bytes. |
| `readIntegerResponse(t, conn, reader, request)` | `xredis_test.go` | Send and parse `:N` integer response. |
| `sendAndRead(t, conn, reader, request)` | `xredis_test.go` | Send and read raw RESP response. |
| `waitForResponse(t, conn, reader, request, want, timeout, interval)` | `xredis_test.go` | Poll until response equals `want`. |

There is **no `assertFrames` helper in the integration package** (that name is the recordingAppender helper inside `internal/command/dispatcher_test.go`, scoped to that package). Use `assertResponse` / `sendAndRead` / `readIntegerResponse` for List integration tests.

- `TestListEndToEndOverTCP`:
  - LPUSH/RPUSH, LRANGE check ordering (`RPUSH a 1 2 3`, `LRANGE a 0 -1` → `[1, 2, 3]`).
  - LPOP / RPOP head/tail / empty.
  - LLEN.
  - LINDEX hit / out-of-range / negative.
  - LSET happy / missing-key / out-of-range (use `assertResponse` for the exact `-ERR no such key` and `-ERR index out of range` frames).
  - LREM happy.
- `TestListWrongTypeOverTCP`: `SET k v` then `LPUSH k x`; assert exact `-WRONGTYPE Operation against a key holding the wrong kind of value\r\n`.
- `TestListAOFPersistsAcrossRestart`: start AOF server, `RPUSH a 1 2 3`, `LSET a 1 z`, `LREM a 0 z`, stop server, restart, assert `LRANGE a 0 -1` returns `[1, 3]`. Mirror `TestHashAOFPersistsAcrossRestart` shape from `hash_test.go`.
- `TestListLPopEmptyDeletesKeyAcrossRestart`: `RPUSH a x`, `LPOP a`, stop, restart, assert `EXISTS a` returns 0.
- `TestListExpirePersistsAcrossRestart`: `RPUSH k a`, `EXPIRE k 60`, stop, restart, assert TTL > 0 and list contents intact.
- `TestHashAndListCoexistOverTCP`: `HSET h f v`, `RPUSH l a`, then verify both via `HGET` and `LRANGE` interleaved.

### Task 4.3 — README

File: `README.md` (repository root)

Add a "List Commands (Phase 3.2)" subsection after the "Hash Commands (Phase 3.1)" subsection. Mirror the existing Hash table style:

```markdown
### List Commands (Phase 3.2)

| Command | Behavior |
|---------|----------|
| `LPUSH key value [value ...]` | Prepend values; new head is the last value listed; returns the new length. |
| `RPUSH key value [value ...]` | Append values; returns the new length. |
| `LPOP key` | Remove and return the head element; nil when missing/empty. Removes the key when the list becomes empty. |
| `RPOP key` | Same as `LPOP` for the tail. |
| `LLEN key` | Returns the list length; 0 when missing. |
| `LRANGE key start stop` | Returns elements in `[start, stop]` with Redis negative-index semantics. Empty array when missing. |
| `LINDEX key index` | Returns the element at index (negative indices supported), or nil. |
| `LSET key index value` | Set the element at index. `-ERR no such key` / `-ERR index out of range` errors are returned per Redis. |
| `LREM key count value` | Remove up to `count` occurrences (`>0` head→tail, `<0` tail→head, `0` all). |

All List commands return `-WRONGTYPE` when the key holds a non-list value.
```

Add to the "Design Details" links:

```markdown
*   Phase 3.2 (List): [`docs/superpowers/specs/2026-05-09-xredis-phase3.2-list-design.md`](docs/superpowers/specs/2026-05-09-xredis-phase3.2-list-design.md)
```

### Task 4.4 — Final verification gate

```
gofmt -d ./...
go vet ./...
go test ./... -race -count=1
```

If any test is flaky, fix root cause (do NOT add retries).

### Final cross-package adversarial review

Spawn a final code-quality + spec-compliance review across all 4 chunks. Specifically check:

- All 9 List commands present.
- AOF append rules match the spec's table exactly (LPUSH/RPUSH/LSET-on-OK/LREM-on->0 verbatim; LPOP/RPOP only when non-nil; reads never append).
- No regressions in Phase 1/2/3.1 tests.
- Single-lock linearization rule respected (no RLock in List code).
- TTL preservation respected (LPUSH/RPUSH/LSET/LREM don't touch TTL on existing keys).
- Empty-container deletion respected (LPOP/RPOP/LREM-to-empty deletes the key).
- WRONGTYPE error frame exact match.
- Integer-width contract (LRem int64) respected end-to-end.

---

## Order of file edits

| Chunk | File | Action |
|-------|------|--------|
| 1 | `internal/store/value.go` | Add `list *list.List` field; add import. |
| 1 | `internal/store/internal_test.go` | Add `ListRefForTest` helper; add `container/list` import. |
| 2 | `internal/store/list.go` (NEW) | Add 9 List methods (use `bytes.Equal` from stdlib for value comparisons; no custom helper). |
| 2 | `internal/store/list_test.go` (NEW) | Add unit + linearization + race tests. |
| 2 | `internal/store/internal_test.go` | Append `TestSetReplacesListKindWholeValue`. |
| 3 | `internal/command/commands.go` | Add 9 handlers + 2 new error constants. |
| 3 | `internal/command/dispatcher.go` | Add 9 switch cases. |
| 3 | `internal/command/dispatcher_test.go` | Add Hash-pattern tests for 9 commands + AOF append rules. |
| 4 | `internal/persistence/aof_test.go` | Add 4 List replay tests. |
| 4 | `tests/integration/list_test.go` (NEW) | Add 6 integration tests. |
| 4 | `README.md` | Add List Commands section + Phase 3.2 design link. |

## Frozen checklist before declaring 3.2 complete

- [ ] `gofmt -d ./...` is clean.
- [ ] `go vet ./...` is clean.
- [ ] `go test ./... -race -count=1` is green.
- [ ] All 9 List commands work via `redis-cli` against a running server.
- [ ] AOF round-trip preserves list state across restart.
- [ ] No Phase 1/2/3.1 test was modified except via additive line.
- [ ] README documents the 9 List commands and links to the Phase 3.2 design doc.
