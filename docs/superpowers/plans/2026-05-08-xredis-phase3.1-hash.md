# xredis Phase 3.1 Hash Implementation Plan

> **For agentic workers:** REQUIRED: Use superpowers:subagent-driven-development to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add the Hash data type (HSET / HGET / HDEL / HEXISTS / HLEN / HKEYS / HVALS / HGETALL / HMGET) to xredis, with full AOF persistence integration, WRONGTYPE error semantics, and TTL preservation, without regressing any Phase 1/2 behavior.

**Architecture:** `internal/store.value` gains a `kind` discriminant and a `hash map[string][]byte` payload field. Phase 3.1 keeps the existing single `sync.RWMutex` but commits to the **single-lock linearization rule** (every typed command takes `mu.Lock()`, no `RLock`). Wrong-type detection uses the `ErrWrongType` sentinel translated by the dispatcher into a `-WRONGTYPE` RESP frame. AOF integration extends Phase 2's `dispatchWrite` so that write Hash commands acquire the appender lock around store mutation; HSET appends verbatim on every non-error invocation and HDEL appends only when the deleted count is non-zero.

**Tech Stack:** Go 1.x, `sync`, existing `internal/resp`, `internal/store`, `internal/command`, `internal/persistence`. No new third-party libraries.

**Reference spec:** `docs/superpowers/specs/2026-05-08-xredis-phase3-data-types-design.md` (Sub-phase 3.1).

**Note on commits:** This repository is not currently a git repository. The "Commit" step in each task is replaced by **"Run scoped tests + ensure no regressions"** (`go test ./internal/<pkg>/ -race -count=1`).

---

## File Structure

| File | Status | Responsibility |
|------|--------|----------------|
| `internal/store/store.go` | Modify | Extend `value` with `kind` and `hash`; add `ErrWrongType` and `ErrInvalidArgs` sentinels; tighten existing `Set`/`Get` for kind transitions and `kindString`-only access. |
| `internal/store/store_test.go` | Modify | Black-box tests for kind transition behavior, `Set` whole-replace, `Get` returning `ErrWrongType` for non-string. |
| `internal/store/internal_test.go` | Create | **`package store`** white-box test file. Contains test-only helpers (`KindForTest`, `HashRefForTest`) AND the white-box test `TestSetReplacesHashKindWholeValue`. This is the only `package store` test file. |
| `internal/store/hash.go` | Create | All Hash store methods: `HSet`, `HGet`, `HDel`, `HExists`, `HLen`, `HKeys`, `HVals`, `HGetAll`, `HMGet`. |
| `internal/store/hash_test.go` | Create | **`package store_test`** (external) tests for Hash: per-method positive/negative cases, wrong-type, TTL preservation, linearization invariant, HDEL/EXPIRE race. Does NOT contain the whole-value-replace test (that lives in `internal_test.go`). |
| `internal/resp/types.go` | Modify | Add `ArrayOfBulks(items [][]byte) Value` and `ArrayOfStrings(items []string) Value`. |
| `internal/resp/resp_test.go` | Modify | Add unit tests for the two new constructors including binary-safe and empty-input cases. |
| `internal/command/commands.go` | Modify | Add per-Hash-command handlers; `set`/`get` paths translate `ErrWrongType` to `-WRONGTYPE`. |
| `internal/command/dispatcher.go` | Modify | Register `HSET`/`HGET`/`HDEL`/`HEXISTS`/`HLEN`/`HKEYS`/`HVALS`/`HGETALL`/`HMGET` switch cases; route writes through `dispatchWrite`. |
| `internal/command/dispatcher_test.go` | Modify | Add per-command tests including wrong-type, wrong-arity, AOF append rules. |
| `internal/persistence/aof_test.go` | Modify | Add AOF round-trip tests covering HSET/HDEL replay including HDEL-to-empty deletion. |
| `tests/integration/hash_test.go` | Create | TCP end-to-end tests for the 9 Hash commands plus AOF persistence across server restart. |
| `README.md` | Modify | Document the 9 Hash commands and the WRONGTYPE behavior change for `GET`. |

---

## Chunk 1: Foundation — value extension, sentinels, white-box helpers

**Outcome of chunk:** `internal/store` has the new `value` shape, the two error sentinels, and the white-box test hooks. All existing tests still pass. `Set` and `Get` correctly handle kind transitions and wrong-type access.

### Task 1.1: Add `kind` enum and extend `value` struct (no behavior change yet)

**Files:**
- Modify: `internal/store/store.go`
- Test: (no new test in this task — covered by 1.2 / 1.3)

- [ ] **Step 1: Define the `kind` type and constants**

In `internal/store/store.go`, add at file scope (next to `value`'s declaration):

```go
type kind uint8

const (
    kindString kind = iota
    kindHash
    kindList
    kindSet
    kindZSet
)
```

Phase 3.1 only uses `kindString` and `kindHash`; the others are reserved so future sub-phases need not renumber.

- [ ] **Step 2: Extend `value` struct (one-of payload fields)**

Replace the existing `value` definition with:

```go
type value struct {
    kind      kind
    expiresAt time.Time

    str  []byte             // kindString
    hash map[string][]byte  // kindHash
}
```

(Sub-phase 3.1 only adds `hash`; future sub-phases append `list`, `set`, `zset`.)

Update the existing `value`'s `expired` and `hasExpiration` methods if they reference field names that no longer exist; they should only depend on `expiresAt`.

- [ ] **Step 3: Migrate existing `value{data: ...}` literals**

`Set` currently writes `s.data[key] = value{data: cloneBytes(data)}`. Replace `data` field references in the file with `str` and ensure every `value{}` literal that creates a string sets `kind: kindString` explicitly. Pattern:

```go
s.data[mapKey] = value{kind: kindString, str: cloneBytes(data)}
```

Audit `Get`, `Del`, `Exists`, `Expire`, `SetExpireAt`, `TTL`, `DeleteExpired` — anywhere reading `v.data` becomes `v.str` (only when `kind == kindString`).

- [ ] **Step 4: Run existing tests**

```
go test ./internal/store/ -race -count=1
```

Expected: PASS — no behavior change so far.

- [ ] **Step 5: Verify no other package uses `value.data`**

```
go build ./...
```

Expected: clean. (The `value` struct is unexported; no consumer outside `store` package.)

### Task 1.2: Add `ErrWrongType` and `ErrInvalidArgs` sentinels and adapt `Get`

**Files:**
- Modify: `internal/store/store.go`
- Modify: `internal/store/store_test.go`
- Test: `TestGetReturnsWrongTypeForNonString` (new), `TestStoreErrInvalidArgsExported` (new)

In Task 1.2 we only:

1. Change `Get`'s signature to `(value []byte, ok bool, err error)`, returning a new third error result.
2. Add `ErrWrongType` and `ErrInvalidArgs` sentinels.

The `Get returns -WRONGTYPE for non-string kind` behavioral test belongs to Task 2.2 (after `HSet` exists to construct a non-string keyspace entry).

- [ ] **Step 1: Write the failing tests (black-box, package `store_test`)**

Add to `internal/store/store_test.go`:

```go
func TestGetThreeReturnValuesPreservesStringRoundTrip(t *testing.T) {
    s := store.New()
    s.Set([]byte("k"), []byte("v"))
    got, ok, err := s.Get([]byte("k"))
    if err != nil { t.Fatalf("unexpected error: %v", err) }
    if !ok { t.Fatal("expected ok=true for set key") }
    if string(got) != "v" { t.Fatalf("got %q, want %q", got, "v") }
}

func TestGetMissingKeyReturnsFalseNoError(t *testing.T) {
    s := store.New()
    got, ok, err := s.Get([]byte("missing"))
    if err != nil { t.Fatalf("unexpected error: %v", err) }
    if ok { t.Fatal("expected ok=false") }
    if got != nil { t.Fatalf("expected nil, got %q", got) }
}

func TestStoreSentinelErrorsAreExported(t *testing.T) {
    if store.ErrWrongType == nil { t.Fatal("ErrWrongType must be a non-nil sentinel") }
    if store.ErrInvalidArgs == nil { t.Fatal("ErrInvalidArgs must be a non-nil sentinel") }
}
```

- [ ] **Step 2: Run tests to verify failures**

```
go test ./internal/store/ -run "TestGet|TestStoreSentinel" -count=1 -v
```

Expected: FAIL — undefined `ErrWrongType` / `ErrInvalidArgs`; `Get` returns 2 values not 3.

- [ ] **Step 3: Add the sentinels**

In `internal/store/store.go`:

```go
import "errors"

var (
    // ErrWrongType is returned by typed-command store methods when the key
    // exists with a different kind. The dispatcher translates it into the
    // RESP error frame:
    //   -WRONGTYPE Operation against a key holding the wrong kind of value
    ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

    // ErrInvalidArgs is returned by store-level methods when the dispatcher
    // passes internally-malformed arguments. Defense-in-depth; the dispatcher
    // is expected never to observe this in production paths.
    ErrInvalidArgs = errors.New("store: invalid arguments")
)
```

- [ ] **Step 4: Change `Get` signature and behavior**

Update `Get`:

```go
func (s *Store) Get(key []byte) ([]byte, bool, error) {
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
    if v.kind != kindString {
        return nil, false, ErrWrongType
    }
    return cloneBytes(v.str), true, nil
}
```

- [ ] **Step 5: Run tests; confirm green**

```
go test ./internal/store/ -count=1
```

Expected: most tests fail due to two-return Get callers. Continue to Step 6.

- [ ] **Step 6: Update ALL `Get`'s callers to consume the third return value**

The `Get` signature change ripples through both production code and existing tests. The plan REQUIRES a global sweep before re-running any tests.

**Required imports for `internal/command/commands.go`:** add `"errors"` and `"xredis/internal/store"` to the import block (currently only `strconv`/`time`/`xredis/internal/resp`).

In `internal/command/commands.go`, the `get` handler at line 37 currently calls `s.Get(key)` expecting `(value, ok)`. Replace lines 42-46 with:

```go
value, ok, err := d.store.Get(args[1])
if err != nil {
    if errors.Is(err, store.ErrWrongType) {
        return resp.Error(err.Error())
    }
    return resp.Error("ERR " + compactError(err))
}
if !ok {
    return resp.NullBulkString()
}
return resp.BulkString(value)
```

(`store.ErrWrongType.Error()` already begins with `WRONGTYPE`; the RESP error encoding adds the leading `-`. Confirm by inspection of `internal/resp/types.go`'s `Error` constructor.)

**Now sweep the rest of the repo:**

Search for every `.Get(` call site in non-test and test code:

```
rg "\.Get\(" --type go
```

Update every call site to bind the third return value. Concretely from current basetate:
- `internal/store/store_test.go` lines 18, 32, 41, 50, 70, 84, 104, 118, 172, 185, 211, 227, 238, 257, 271 (all use `got, ok := s.Get(...)` — change to `got, ok, _ := s.Get(...)` since these are existing string round-trip tests where `err` is always nil).
- Anywhere else `rg` finds — fix the same way.

Do NOT proceed until all call sites compile.

- [ ] **Step 7: Re-run all tests**

```
go test ./... -race -count=1
```

Expected: PASS across all packages.

### Task 1.3: Add white-box test helpers in `internal_test.go`

**Files:**
- Create: `internal/store/internal_test.go`

- [ ] **Step 1: Write the helper file**

```go
package store

// This file contains test-only helpers exposing internal state for white-box
// tests in package store. It is gated to test builds (file name `_test.go`).

// KindForTest returns the kind of the keyspace entry for `key`, or false if
// the key is missing. Used by white-box tests to verify whole-value-replace
// discipline on kind transitions. Must NOT be called from production code.
func KindForTest(s *Store, key []byte) (kind, bool) {
    s.mu.Lock()
    defer s.mu.Unlock()
    v, ok := s.data[string(key)]
    if !ok {
        return 0, false
    }
    return v.kind, true
}

// HashRefForTest returns the hash payload reference for a hash key, or nil
// when the key is missing or holds a non-hash value. Used by white-box tests
// to verify whole-value-replace discipline (post-replacement, the previous
// hash payload must not be reachable via the keyspace).
func HashRefForTest(s *Store, key []byte) map[string][]byte {
    s.mu.Lock()
    defer s.mu.Unlock()
    v, ok := s.data[string(key)]
    if !ok {
        return nil
    }
    if v.kind != kindHash {
        return nil
    }
    return v.hash
}
```

- [ ] **Step 2: Verify the file is recognized as test-only**

```
go vet ./internal/store/
go test ./internal/store/ -count=1 -run NonExistentTest
```

Both should be clean (no compile errors, the dummy run shows the test file is treated as test build only).

- [ ] **Step 3: No standalone tests for helpers; coverage comes via Task 2.x**

### Task 1.4: Tighten `Set` to whole-replace value (kind transition)

**Files:**
- Modify: `internal/store/store.go`
- Modify: `internal/store/store_test.go`

- [ ] **Step 1: Audit current `Set` for whole-replacement**

Current `Set`:
```go
s.ensureData()
s.data[string(key)] = value{data: cloneBytes(data)}
```

After Task 1.1, this becomes:
```go
s.ensureData()
s.data[string(key)] = value{kind: kindString, str: cloneBytes(data)}
```

This is already a whole-replace (Go composite literal). **Verify** that it does not preserve any prior `expiresAt`. Per spec: `SET clears TTL on overwrite`. The literal above has zero `time.Time`, so TTL is cleared correctly.

- [ ] **Step 2: Write tests**

```go
func TestSetClearsTTLOnOverwrite(t *testing.T) {
    s := store.New()
    s.Set([]byte("k"), []byte("v1"))
    if !s.Expire([]byte("k"), time.Hour) { t.Fatal("Expire returned false") }
    s.Set([]byte("k"), []byte("v2"))
    if got := s.TTL([]byte("k")); got != -1 {
        t.Fatalf("expected TTL == -1 (no expiry) after Set overwrite, got %d", got)
    }
}
```

(There may already be such a test; if so, skip this step.)

- [ ] **Step 3: Run tests**

```
go test ./internal/store/ -count=1 -run TestSet
```

Expected: PASS.

### Verification gate for Chunk 1

```
gofmt -l internal/
go vet ./...
go test ./... -race -count=1
```

All three must be clean / green before proceeding to Chunk 2.

---

## Chunk 2: Hash store API

**Outcome of chunk:** `internal/store/hash.go` implements all 9 Hash store methods; `internal/store/hash_test.go` (and `internal_test.go` for white-box) cover wrong-type, TTL preservation, empty-key removal, and the linearization invariant.

### Task 2.1: Implement `HSet` (TDD)

**Files:**
- Create: `internal/store/hash.go`
- Create: `internal/store/hash_test.go`

- [ ] **Step 1: Write failing tests**

In `internal/store/hash_test.go` (`package store_test`):

```go
package store_test

import (
    "errors"
    "testing"
    "time"

    "xredis/internal/store"
)

func TestHSetSingleField(t *testing.T) {
    s := store.New()
    n, err := s.HSet([]byte("h"), [][]byte{[]byte("f1")}, [][]byte{[]byte("v1")})
    if err != nil { t.Fatalf("unexpected error: %v", err) }
    if n != 1 { t.Fatalf("expected 1 new field, got %d", n) }
    if got := s.Exists([]byte("h")); got != 1 {
        t.Fatalf("expected key h to exist, got count %d", got)
    }
}

func TestHSetMultipleFieldsCountsOnlyNew(t *testing.T) {
    s := store.New()
    fields := [][]byte{[]byte("f1"), []byte("f2"), []byte("f3")}
    values := [][]byte{[]byte("v1"), []byte("v2"), []byte("v3")}
    if n, err := s.HSet([]byte("h"), fields, values); err != nil || n != 3 {
        t.Fatalf("first HSet: n=%d err=%v want n=3 err=nil", n, err)
    }
    fields2 := [][]byte{[]byte("f1"), []byte("f4")}
    values2 := [][]byte{[]byte("v1-new"), []byte("v4")}
    n, err := s.HSet([]byte("h"), fields2, values2)
    if err != nil { t.Fatalf("unexpected error: %v", err) }
    if n != 1 { t.Fatalf("expected 1 newly created (f4 only), got %d", n) }
}

func TestHSetWrongType(t *testing.T) {
    s := store.New()
    s.Set([]byte("k"), []byte("v"))
    n, err := s.HSet([]byte("k"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")})
    if !errors.Is(err, store.ErrWrongType) {
        t.Fatalf("expected ErrWrongType, got n=%d err=%v", n, err)
    }
    // Store unchanged
    got, ok, gerr := s.Get([]byte("k"))
    if gerr != nil || !ok || string(got) != "v" {
        t.Fatalf("string key mutated: ok=%v err=%v got=%q", ok, gerr, got)
    }
}

func TestHSetPreservesTTL(t *testing.T) {
    s := store.New()
    if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
        t.Fatalf("setup HSet failed: %v", err)
    }
    if !s.Expire([]byte("h"), time.Hour) { t.Fatal("Expire returned false") }
    if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f2")}, [][]byte{[]byte("v2")}); err != nil {
        t.Fatalf("second HSet failed: %v", err)
    }
    if ttl := s.TTL([]byte("h")); ttl < 1 || ttl > 3600 {
        t.Fatalf("expected TTL in (0, 3600], got %d", ttl)
    }
}

func TestHSetUnbalancedReturnsErrInvalidArgs(t *testing.T) {
    s := store.New()
    n, err := s.HSet([]byte("h"), [][]byte{[]byte("f1"), []byte("f2")}, [][]byte{[]byte("v1")})
    if !errors.Is(err, store.ErrInvalidArgs) {
        t.Fatalf("expected ErrInvalidArgs, got n=%d err=%v", n, err)
    }
    if got := s.Exists([]byte("h")); got != 0 {
        t.Fatalf("expected key not created on invalid args, got Exists=%d", got)
    }
}

func TestHSetReplacesExpiredKey(t *testing.T) {
    s := store.New()
    s.Set([]byte("h"), []byte("string-value"))
    if !s.Expire([]byte("h"), time.Nanosecond) { t.Fatal("Expire failed") }
    // Wait or use SetExpireAt to push into past
    if !s.SetExpireAt([]byte("h"), time.Unix(1, 0)) { t.Fatal("SetExpireAt deletion failed") }
    // Now key is gone; HSet should create a fresh hash with no TTL
    if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
        t.Fatalf("HSet on previously-expired key: %v", err)
    }
    if ttl := s.TTL([]byte("h")); ttl != -1 {
        t.Fatalf("expected TTL == -1 (no expiry) on freshly-created hash, got %d", ttl)
    }
}
```

- [ ] **Step 2: Run tests; confirm FAIL**

```
go test ./internal/store/ -run TestHSet -count=1 -v
```

Expected: FAIL — `s.HSet undefined`.

- [ ] **Step 3: Implement `HSet`**

Create `internal/store/hash.go`:

```go
package store

import "time"

// HSet inserts or updates fields. Returns the count of newly created fields.
// Returns ErrInvalidArgs if len(fields) != len(values).
// Returns ErrWrongType if the key exists with a non-hash kind.
// Preserves existing TTL when updating; new keys are created with no TTL.
// Values are cloned before insertion.
func (s *Store) HSet(key []byte, fields [][]byte, values [][]byte) (int, error) {
    if len(fields) != len(values) {
        return 0, ErrInvalidArgs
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
    if exists && v.kind != kindHash {
        return 0, ErrWrongType
    }

    if !exists {
        v = value{kind: kindHash, hash: make(map[string][]byte, len(fields))}
    } else if v.hash == nil {
        v.hash = make(map[string][]byte, len(fields))
    }

    newCount := 0
    for i, field := range fields {
        fk := string(field)
        if _, present := v.hash[fk]; !present {
            newCount++
        }
        v.hash[fk] = cloneBytes(values[i])
    }

    s.data[mapKey] = v
    return newCount, nil
}
```

- [ ] **Step 4: Run tests; confirm PASS**

```
go test ./internal/store/ -run TestHSet -race -count=1 -v
```

Expected: PASS for all `TestHSet*`.

- [ ] **Step 5: Verification gate for this task**

```
gofmt -l internal/store/
go test ./internal/store/ -race -count=1
```

Both clean.

### Task 2.2: Implement `HGet` (TDD)

**Files:**
- Modify: `internal/store/hash.go`
- Modify: `internal/store/hash_test.go`

- [ ] **Step 1: Write failing tests**

```go
func TestHGetExistingField(t *testing.T) {
    s := store.New()
    if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
        t.Fatal(err)
    }
    got, ok, err := s.HGet([]byte("h"), []byte("f"))
    if err != nil || !ok || string(got) != "v" {
        t.Fatalf("got=%q ok=%v err=%v want=v ok=true err=nil", got, ok, err)
    }
}

func TestHGetMissingField(t *testing.T) {
    s := store.New()
    if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
        t.Fatal(err)
    }
    got, ok, err := s.HGet([]byte("h"), []byte("missing"))
    if err != nil { t.Fatalf("unexpected error: %v", err) }
    if ok { t.Fatalf("expected ok=false, got=%q ok=true", got) }
    if got != nil { t.Fatalf("expected nil, got %q", got) }
}

func TestHGetMissingKey(t *testing.T) {
    s := store.New()
    got, ok, err := s.HGet([]byte("missing"), []byte("f"))
    if err != nil || ok || got != nil {
        t.Fatalf("got=%q ok=%v err=%v want=nil false nil", got, ok, err)
    }
}

func TestHGetWrongType(t *testing.T) {
    s := store.New()
    s.Set([]byte("k"), []byte("v"))
    _, _, err := s.HGet([]byte("k"), []byte("f"))
    if !errors.Is(err, store.ErrWrongType) {
        t.Fatalf("expected ErrWrongType, got %v", err)
    }
}

func TestHGetReturnsClonedSlice(t *testing.T) {
    s := store.New()
    if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
        t.Fatal(err)
    }
    got1, _, _ := s.HGet([]byte("h"), []byte("f"))
    got1[0] = 'X'
    got2, _, _ := s.HGet([]byte("h"), []byte("f"))
    if string(got2) != "v" {
        t.Fatalf("HGet returned shared backing array: got %q", got2)
    }
}
```

- [ ] **Step 2: Run; confirm FAIL**

```
go test ./internal/store/ -run TestHGet -count=1 -v
```

- [ ] **Step 3: Implement `HGet`**

```go
// HGet returns the value for a single field. The returned slice is a clone.
func (s *Store) HGet(key []byte, field []byte) ([]byte, bool, error) {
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
    if v.kind != kindHash {
        return nil, false, ErrWrongType
    }
    raw, present := v.hash[string(field)]
    if !present {
        return nil, false, nil
    }
    return cloneBytes(raw), true, nil
}
```

- [ ] **Step 4: Run; confirm PASS**

```
go test ./internal/store/ -run TestHGet -race -count=1 -v
```

### Task 2.3: Implement `HDel` (TDD; includes empty-container deletion)

**Files:**
- Modify: `internal/store/hash.go`
- Modify: `internal/store/hash_test.go`

- [ ] **Step 1: Write failing tests**

```go
func TestHDelOneField(t *testing.T) {
    s := store.New()
    s.HSet([]byte("h"), [][]byte{[]byte("f1"), []byte("f2")}, [][]byte{[]byte("v1"), []byte("v2")})
    n, err := s.HDel([]byte("h"), [][]byte{[]byte("f1")})
    if err != nil || n != 1 {
        t.Fatalf("got n=%d err=%v want n=1 err=nil", n, err)
    }
}

func TestHDelMissingFieldsCountedZero(t *testing.T) {
    s := store.New()
    s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")})
    n, err := s.HDel([]byte("h"), [][]byte{[]byte("missing")})
    if err != nil || n != 0 {
        t.Fatalf("got n=%d err=%v want n=0 err=nil", n, err)
    }
}

func TestHDelMissingKey(t *testing.T) {
    s := store.New()
    n, err := s.HDel([]byte("h"), [][]byte{[]byte("f")})
    if err != nil || n != 0 {
        t.Fatalf("got n=%d err=%v want n=0 err=nil", n, err)
    }
}

func TestHDelWrongType(t *testing.T) {
    s := store.New()
    s.Set([]byte("k"), []byte("v"))
    _, err := s.HDel([]byte("k"), [][]byte{[]byte("f")})
    if !errors.Is(err, store.ErrWrongType) {
        t.Fatalf("expected ErrWrongType, got %v", err)
    }
}

func TestHDelToEmptyRemovesKey(t *testing.T) {
    s := store.New()
    s.HSet([]byte("h"), [][]byte{[]byte("f1"), []byte("f2")}, [][]byte{[]byte("v1"), []byte("v2")})
    if n, err := s.HDel([]byte("h"), [][]byte{[]byte("f1"), []byte("f2")}); err != nil || n != 2 {
        t.Fatalf("HDel both fields: n=%d err=%v", n, err)
    }
    if got := s.Exists([]byte("h")); got != 0 {
        t.Fatalf("expected key removed after deleting last field, Exists=%d", got)
    }
    // Subsequent HSet creates fresh key with no TTL
    if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
        t.Fatal(err)
    }
    if ttl := s.TTL([]byte("h")); ttl != -1 {
        t.Fatalf("re-created hash should have no TTL, got %d", ttl)
    }
}
```

- [ ] **Step 2: Run; confirm FAIL**

- [ ] **Step 3: Implement `HDel`**

```go
// HDel deletes named fields. Returns count actually deleted.
// If after deletion the hash is empty, the key is removed from the keyspace.
func (s *Store) HDel(key []byte, fields [][]byte) (int, error) {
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
    if v.kind != kindHash {
        return 0, ErrWrongType
    }

    deleted := 0
    for _, field := range fields {
        fk := string(field)
        if _, present := v.hash[fk]; present {
            delete(v.hash, fk)
            deleted++
        }
    }

    if len(v.hash) == 0 {
        delete(s.data, mapKey)
        return deleted, nil
    }

    s.data[mapKey] = v
    return deleted, nil
}
```

- [ ] **Step 4: Run; confirm PASS**

### Task 2.4: Implement `HExists` and `HLen`

**Files:**
- Modify: `internal/store/hash.go`
- Modify: `internal/store/hash_test.go`

- [ ] **Step 1: Tests** (single block; concise)

```go
func TestHExistsAndHLen(t *testing.T) {
    s := store.New()
    // Missing key
    if exists, err := s.HExists([]byte("h"), []byte("f")); err != nil || exists {
        t.Fatalf("missing key HExists: exists=%v err=%v", exists, err)
    }
    if n, err := s.HLen([]byte("h")); err != nil || n != 0 {
        t.Fatalf("missing key HLen: n=%d err=%v", n, err)
    }
    // Populated
    s.HSet([]byte("h"), [][]byte{[]byte("f1"), []byte("f2")}, [][]byte{[]byte("v1"), []byte("v2")})
    if exists, err := s.HExists([]byte("h"), []byte("f1")); err != nil || !exists {
        t.Fatalf("present field HExists: exists=%v err=%v", exists, err)
    }
    if exists, err := s.HExists([]byte("h"), []byte("missing")); err != nil || exists {
        t.Fatalf("missing field HExists: exists=%v err=%v", exists, err)
    }
    if n, err := s.HLen([]byte("h")); err != nil || n != 2 {
        t.Fatalf("populated HLen: n=%d err=%v", n, err)
    }
    // Wrong type
    s.Set([]byte("k"), []byte("v"))
    if _, err := s.HExists([]byte("k"), []byte("f")); !errors.Is(err, store.ErrWrongType) {
        t.Fatalf("HExists wrong type: %v", err)
    }
    if _, err := s.HLen([]byte("k")); !errors.Is(err, store.ErrWrongType) {
        t.Fatalf("HLen wrong type: %v", err)
    }
}
```

- [ ] **Step 2: Run; confirm FAIL**

- [ ] **Step 3: Implement**

```go
func (s *Store) HExists(key []byte, field []byte) (bool, error) {
    s.mu.Lock()
    defer s.mu.Unlock()
    v, ok := s.data[string(key)]
    if !ok { return false, nil }
    if v.expired(time.Now()) {
        delete(s.data, string(key))
        return false, nil
    }
    if v.kind != kindHash { return false, ErrWrongType }
    _, present := v.hash[string(field)]
    return present, nil
}

func (s *Store) HLen(key []byte) (int, error) {
    s.mu.Lock()
    defer s.mu.Unlock()
    v, ok := s.data[string(key)]
    if !ok { return 0, nil }
    if v.expired(time.Now()) {
        delete(s.data, string(key))
        return 0, nil
    }
    if v.kind != kindHash { return 0, ErrWrongType }
    return len(v.hash), nil
}
```

- [ ] **Step 4: Run; confirm PASS**

### Task 2.5: Implement `HKeys`, `HVals`, `HGetAll`, `HMGet`

**Files:**
- Modify: `internal/store/hash.go`
- Modify: `internal/store/hash_test.go`

- [ ] **Step 1: Tests**

```go
func TestHKeysHValsHGetAllOnEmptyAndPopulated(t *testing.T) {
    s := store.New()
    if k, err := s.HKeys([]byte("h")); err != nil || len(k) != 0 {
        t.Fatalf("missing HKeys: %v %v", k, err)
    }
    if v, err := s.HVals([]byte("h")); err != nil || len(v) != 0 {
        t.Fatalf("missing HVals: %v %v", v, err)
    }
    if f, v, err := s.HGetAll([]byte("h")); err != nil || len(f) != 0 || len(v) != 0 {
        t.Fatalf("missing HGetAll: %v %v %v", f, v, err)
    }
    s.HSet([]byte("h"), [][]byte{[]byte("a"), []byte("b")}, [][]byte{[]byte("1"), []byte("2")})
    keys, _ := s.HKeys([]byte("h"))
    vals, _ := s.HVals([]byte("h"))
    if len(keys) != 2 || len(vals) != 2 {
        t.Fatalf("HKeys=%v HVals=%v", keys, vals)
    }
    // HGetAll: pairs in unspecified order, but len = 2*fields
    f, v, err := s.HGetAll([]byte("h"))
    if err != nil || len(f) != 2 || len(v) != 2 {
        t.Fatalf("HGetAll lens: f=%d v=%d err=%v", len(f), len(v), err)
    }
}

func TestHMGet(t *testing.T) {
    s := store.New()
    s.HSet([]byte("h"), [][]byte{[]byte("a"), []byte("b")}, [][]byte{[]byte("1"), []byte("2")})
    vals, found, err := s.HMGet([]byte("h"), [][]byte{[]byte("a"), []byte("missing"), []byte("b")})
    if err != nil { t.Fatal(err) }
    if len(vals) != 3 || len(found) != 3 {
        t.Fatalf("expected len 3, got vals=%d found=%d", len(vals), len(found))
    }
    if !found[0] || string(vals[0]) != "1" { t.Fatalf("vals[0]=%q found[0]=%v", vals[0], found[0]) }
    if found[1] || vals[1] != nil { t.Fatalf("vals[1]=%q found[1]=%v", vals[1], found[1]) }
    if !found[2] || string(vals[2]) != "2" { t.Fatalf("vals[2]=%q found[2]=%v", vals[2], found[2]) }
}

func TestHMGetMissingKey(t *testing.T) {
    s := store.New()
    vals, found, err := s.HMGet([]byte("missing"), [][]byte{[]byte("a"), []byte("b")})
    if err != nil { t.Fatal(err) }
    if len(vals) != 2 || len(found) != 2 { t.Fatalf("lens: %d %d", len(vals), len(found)) }
    for i := range found {
        if found[i] { t.Fatalf("found[%d]=true on missing key", i) }
    }
}

func TestHashReadCommandsWrongType(t *testing.T) {
    s := store.New()
    s.Set([]byte("k"), []byte("v"))
    if _, err := s.HKeys([]byte("k")); !errors.Is(err, store.ErrWrongType) { t.Fatal("HKeys") }
    if _, err := s.HVals([]byte("k")); !errors.Is(err, store.ErrWrongType) { t.Fatal("HVals") }
    if _, _, err := s.HGetAll([]byte("k")); !errors.Is(err, store.ErrWrongType) { t.Fatal("HGetAll") }
    if _, _, err := s.HMGet([]byte("k"), [][]byte{[]byte("f")}); !errors.Is(err, store.ErrWrongType) { t.Fatal("HMGet") }
}
```

- [ ] **Step 2: Run; confirm FAIL**

- [ ] **Step 3: Implement**

```go
func (s *Store) HKeys(key []byte) ([][]byte, error) {
    s.mu.Lock()
    defer s.mu.Unlock()
    v, ok := s.data[string(key)]
    if !ok { return [][]byte{}, nil }
    if v.expired(time.Now()) {
        delete(s.data, string(key))
        return [][]byte{}, nil
    }
    if v.kind != kindHash { return nil, ErrWrongType }
    keys := make([][]byte, 0, len(v.hash))
    for k := range v.hash {
        keys = append(keys, []byte(k))
    }
    return keys, nil
}

func (s *Store) HVals(key []byte) ([][]byte, error) {
    s.mu.Lock()
    defer s.mu.Unlock()
    v, ok := s.data[string(key)]
    if !ok { return [][]byte{}, nil }
    if v.expired(time.Now()) {
        delete(s.data, string(key))
        return [][]byte{}, nil
    }
    if v.kind != kindHash { return nil, ErrWrongType }
    vals := make([][]byte, 0, len(v.hash))
    for _, b := range v.hash {
        vals = append(vals, cloneBytes(b))
    }
    return vals, nil
}

func (s *Store) HGetAll(key []byte) ([][]byte, [][]byte, error) {
    s.mu.Lock()
    defer s.mu.Unlock()
    v, ok := s.data[string(key)]
    if !ok { return [][]byte{}, [][]byte{}, nil }
    if v.expired(time.Now()) {
        delete(s.data, string(key))
        return [][]byte{}, [][]byte{}, nil
    }
    if v.kind != kindHash { return nil, nil, ErrWrongType }
    fields := make([][]byte, 0, len(v.hash))
    values := make([][]byte, 0, len(v.hash))
    for k, b := range v.hash {
        fields = append(fields, []byte(k))
        values = append(values, cloneBytes(b))
    }
    return fields, values, nil
}

func (s *Store) HMGet(key []byte, fields [][]byte) ([][]byte, []bool, error) {
    s.mu.Lock()
    defer s.mu.Unlock()
    values := make([][]byte, len(fields))
    found := make([]bool, len(fields))
    v, ok := s.data[string(key)]
    if !ok { return values, found, nil }
    if v.expired(time.Now()) {
        delete(s.data, string(key))
        return values, found, nil
    }
    if v.kind != kindHash { return nil, nil, ErrWrongType }
    for i, f := range fields {
        if raw, present := v.hash[string(f)]; present {
            values[i] = cloneBytes(raw)
            found[i] = true
        }
    }
    return values, found, nil
}
```

- [ ] **Step 4: Run; confirm PASS**

### Task 2.6: White-box test — whole-value-replace verification

**Files:**
- Modify: `internal/store/internal_test.go` (add the test function in same file as helpers, since both must be `package store`)

Wait — `KindForTest`/`HashRefForTest` were defined in `internal_test.go`. The test that USES them must also be in `package store`. Add it to the same file (or a sibling `package store` test file). Below uses the same file.

- [ ] **Step 1: Add white-box test in `internal_test.go`**

```go
package store

import (
    "testing"
)

func TestSetReplacesHashKindWholeValue(t *testing.T) {
    s := New()
    if _, err := s.HSet([]byte("k"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
        t.Fatalf("HSet setup: %v", err)
    }
    if k, ok := KindForTest(s, []byte("k")); !ok || k != kindHash {
        t.Fatalf("expected kindHash before SET, got k=%d ok=%v", k, ok)
    }
    if h := HashRefForTest(s, []byte("k")); h == nil {
        t.Fatal("expected hash ref before SET")
    }
    s.Set([]byte("k"), []byte("v-string"))
    if k, ok := KindForTest(s, []byte("k")); !ok || k != kindString {
        t.Fatalf("expected kindString after SET, got k=%d ok=%v", k, ok)
    }
    if h := HashRefForTest(s, []byte("k")); h != nil {
        t.Fatalf("expected hash ref to be nil after SET, got len=%d", len(h))
    }
}
```

- [ ] **Step 2: Run; confirm PASS**

```
go test ./internal/store/ -run TestSetReplacesHashKindWholeValue -count=1 -v
```

### Task 2.7: Linearization invariant test

**Files:**
- Modify: `internal/store/hash_test.go`

- [ ] **Step 1: Tests (one new function, exact configuration from spec)**

```go
func TestHashLinearizationInvariant(t *testing.T) {
    seedList := []int64{1, 2, 3}
    const goroutines = 8
    const opsPerGoroutine = 200
    for _, seed := range seedList {
        seed := seed
        t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
            s := store.New()
            // Initialize hash so first ops have a target.
            if _, err := s.HSet([]byte("k"), [][]byte{[]byte("seed")}, [][]byte{[]byte("v")}); err != nil {
                t.Fatal(err)
            }

            type entry struct{ op, field string }
            var logMu sync.Mutex
            var entries []entry

            rng := rand.New(rand.NewSource(seed))
            // Generate per-goroutine seeds deterministically from rng to keep the test reproducible.
            seeds := make([]int64, goroutines)
            for i := range seeds { seeds[i] = rng.Int63() }

            var wg sync.WaitGroup
            for g := 0; g < goroutines; g++ {
                wg.Add(1)
                go func(gseed int64) {
                    defer wg.Done()
                    grng := rand.New(rand.NewSource(gseed))
                    for i := 0; i < opsPerGoroutine; i++ {
                        field := fmt.Sprintf("f%d", grng.Intn(16))
                        switch grng.Intn(6) {
                        case 0, 1: // HSET (more common)
                            _, err := s.HSet([]byte("k"), [][]byte{[]byte(field)}, [][]byte{[]byte("v")})
                            if err != nil { return }
                            logMu.Lock(); entries = append(entries, entry{"set", field}); logMu.Unlock()
                        case 2: // HDEL
                            n, err := s.HDel([]byte("k"), [][]byte{[]byte(field)})
                            if err != nil { return }
                            if n > 0 {
                                logMu.Lock(); entries = append(entries, entry{"del", field}); logMu.Unlock()
                            }
                        case 3:
                            _, _, err := s.HGet([]byte("k"), []byte(field))
                            if err != nil { return }
                        case 4:
                            _, err := s.HExists([]byte("k"), []byte(field))
                            if err != nil { return }
                        case 5:
                            _, err := s.HKeys([]byte("k"))
                            if err != nil { return }
                        }
                    }
                }(seeds[g])
            }
            wg.Wait()

            // Final state must satisfy: HLEN == len(HKEYS) == len(HVALS) == len(HGETALL)/2.
            n, err := s.HLen([]byte("k"))
            if err != nil { t.Fatalf("HLen: %v", err) }
            keys, err := s.HKeys([]byte("k"))
            if err != nil { t.Fatalf("HKeys: %v", err) }
            vals, err := s.HVals([]byte("k"))
            if err != nil { t.Fatalf("HVals: %v", err) }
            f, v, err := s.HGetAll([]byte("k"))
            if err != nil { t.Fatalf("HGetAll: %v", err) }
            if !(n == len(keys) && len(keys) == len(vals) && len(f) == len(v) && n == len(f)) {
                t.Fatalf("size invariant violated: HLen=%d HKeys=%d HVals=%d HGetAll fields=%d values=%d",
                    n, len(keys), len(vals), len(f), len(v))
            }
            // Every field returned by HKeys must satisfy HExists == true and be HGet-reachable.
            for _, kb := range keys {
                if exists, _ := s.HExists([]byte("k"), kb); !exists {
                    t.Fatalf("HKeys returned %q but HExists==false", kb)
                }
                if _, ok, _ := s.HGet([]byte("k"), kb); !ok {
                    t.Fatalf("HKeys returned %q but HGet returned not-found", kb)
                }
            }
        })
    }
}
```

(Imports needed: `"fmt"`, `"math/rand"`, `"sync"`.)

- [ ] **Step 2: Run with `-race`**

```
go test ./internal/store/ -run TestHashLinearizationInvariant -race -count=1 -v
```

Expected: PASS for all three seeds.

### Task 2.8: HDEL × EXPIRE concurrent invariant test

**Files:**
- Modify: `internal/store/hash_test.go`

- [ ] **Step 1: Test**

```go
func TestHDelExpireConcurrentInvariant(t *testing.T) {
    s := store.New()
    if _, err := s.HSet([]byte("k"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
        t.Fatal(err)
    }
    const iterations = 500

    var hdelErrCount atomic.Int64
    var wg sync.WaitGroup
    wg.Add(2)

    go func() {
        defer wg.Done()
        for i := 0; i < iterations; i++ {
            if _, err := s.HSet([]byte("k"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
                hdelErrCount.Add(1); return
            }
            if _, err := s.HDel([]byte("k"), [][]byte{[]byte("f")}); err != nil {
                hdelErrCount.Add(1); return
            }
        }
    }()
    go func() {
        defer wg.Done()
        for i := 0; i < iterations; i++ {
            // Set a long TTL so neither cleanup nor lazy expiration deletes mid-test.
            // Expire returns bool, never error; no error to surface.
            _ = s.Expire([]byte("k"), 60*time.Second)
        }
    }()
    wg.Wait()

    if got := hdelErrCount.Load(); got != 0 {
        t.Fatalf("HSet/HDel goroutine encountered %d unexpected errors", got)
    }

    // Final state: either key absent (HDEL won last) or key present with one field.
    n := s.Exists([]byte("k"))
    switch n {
    case 0:
        if hl, err := s.HLen([]byte("k")); err != nil || hl != 0 {
            t.Fatalf("Exists=0 but HLen=%d err=%v", hl, err)
        }
        if ttl := s.TTL([]byte("k")); ttl != -2 {
            t.Fatalf("Exists=0 but TTL=%d (want -2)", ttl)
        }
    case 1:
        hl, err := s.HLen([]byte("k"))
        if err != nil || hl != 1 {
            t.Fatalf("Exists=1 but HLen=%d err=%v", hl, err)
        }
        ex, _ := s.HExists([]byte("k"), []byte("f"))
        if !ex {
            t.Fatal("Exists=1, HLen=1 but HExists(f)=false (torn state)")
        }
        ttl := s.TTL([]byte("k"))
        if !(ttl == -1 || (ttl >= 1 && ttl <= 60)) {
            t.Fatalf("Exists=1 TTL outside expected range: %d", ttl)
        }
    default:
        t.Fatalf("unexpected Exists value: %d", n)
    }
}
```

(Imports needed: `"sync"`, `"sync/atomic"`, `"time"`.)

- [ ] **Step 2: Run with `-race`**

```
go test ./internal/store/ -run TestHDelExpireConcurrentInvariant -race -count=1 -v
```

Expected: PASS.

### Verification gate for Chunk 2

```
gofmt -l internal/
go vet ./...
go test ./... -race -count=1
```

All clean / green.

---

## Chunk 3: RESP helpers + dispatcher integration + AOF append rules

**Outcome of chunk:** All 9 Hash commands are dispatchable via the public protocol, return correct RESP frames, return `-WRONGTYPE` on type mismatch, never append on read commands, and append correctly on writes.

### Task 3.1: Add `resp.ArrayOfBulks` and `resp.ArrayOfStrings`

**Files:**
- Modify: `internal/resp/types.go`
- Modify: `internal/resp/resp_test.go`

- [ ] **Step 1: Tests**

```go
func TestArrayOfBulks(t *testing.T) {
    cases := []struct {
        name  string
        input [][]byte
        want  string
    }{
        {"empty", [][]byte{}, "*0\r\n"},
        {"single", [][]byte{[]byte("foo")}, "*1\r\n$3\r\nfoo\r\n"},
        {"multi-binary-safe", [][]byte{[]byte("a\r\n"), []byte("")}, "*2\r\n$3\r\na\r\n\r\n$0\r\n\r\n"},
    }
    for _, tc := range cases {
        t.Run(tc.name, func(t *testing.T) {
            v := resp.ArrayOfBulks(tc.input)
            var buf bytes.Buffer
            if err := resp.Encode(&buf, v); err != nil { t.Fatal(err) }
            if buf.String() != tc.want { t.Fatalf("got %q want %q", buf.String(), tc.want) }
        })
    }
}

func TestArrayOfStrings(t *testing.T) {
    v := resp.ArrayOfStrings([]string{"OK", "error", ""})
    var buf bytes.Buffer
    if err := resp.Encode(&buf, v); err != nil { t.Fatal(err) }
    want := "*3\r\n$2\r\nOK\r\n$5\r\nerror\r\n$0\r\n\r\n"
    if buf.String() != want { t.Fatalf("got %q want %q", buf.String(), want) }
}
```

- [ ] **Step 2: Run; confirm FAIL**

- [ ] **Step 3: Implement**

```go
func ArrayOfBulks(items [][]byte) Value {
    arr := make([]Value, len(items))
    for i, b := range items {
        arr[i] = BulkString(b)
    }
    return Array(arr...)
}

func ArrayOfStrings(items []string) Value {
    arr := make([]Value, len(items))
    for i, s := range items {
        arr[i] = BulkString([]byte(s))
    }
    return Array(arr...)
}
```

(`Array` is variadic `Array(values ...Value) Value`. The slice spread `arr...` is required.)

- [ ] **Step 4: Run; confirm PASS**

### Task 3.2: Wire `HSET`, `HGET`, `HDEL` in dispatcher

**Files:**
- Modify: `internal/command/commands.go`
- Modify: `internal/command/dispatcher.go`
- Modify: `internal/command/dispatcher_test.go`

- [ ] **Step 1: Dispatcher tests for HSET / HGET / HDEL (basic + arity + wrong-type + AOF)**

Reuse the existing `recordingAppender` (defined at `internal/command/dispatcher_test.go:379-408`) and the existing `assertFrames(t, got [][][]byte, want ...[]string)` helper (`internal/command/dispatcher_test.go:410`). Do NOT add `equalFrames` or any other duplicate helper.

```go
func TestDispatchHSet(t *testing.T) {
    d := command.NewDispatcher(store.New())
    out := d.Dispatch([][]byte{[]byte("HSET"), []byte("h"), []byte("f"), []byte("v")})
    if out.IsError() { t.Fatalf("unexpected error: %s", out.ErrorMessage()) }
    if !out.IsInteger() || out.IntegerValue() != 1 {
        t.Fatalf("expected :1, got int=%v", out.IntegerValue())
    }
}

func TestDispatchHSetWrongArity(t *testing.T) {
    d := command.NewDispatcher(store.New())
    cases := [][][]byte{
        {[]byte("HSET")},
        {[]byte("HSET"), []byte("h")},
        {[]byte("HSET"), []byte("h"), []byte("f")},
        {[]byte("HSET"), []byte("h"), []byte("f1"), []byte("v1"), []byte("f2")}, // odd field/value
    }
    for _, args := range cases {
        out := d.Dispatch(args)
        if !out.IsError() { t.Fatalf("expected error for %v", args) }
        if !strings.Contains(out.ErrorMessage(), "wrong number of arguments") {
            t.Fatalf("expected wrong-arity, got %s", out.ErrorMessage())
        }
    }
}

func TestDispatchHashCommandsWrongType(t *testing.T) {
    s := store.New()
    s.Set([]byte("k"), []byte("v"))
    d := command.NewDispatcher(s)
    cases := [][][]byte{
        {[]byte("HSET"), []byte("k"), []byte("f"), []byte("v")},
        {[]byte("HGET"), []byte("k"), []byte("f")},
        {[]byte("HDEL"), []byte("k"), []byte("f")},
        {[]byte("HEXISTS"), []byte("k"), []byte("f")},
        {[]byte("HLEN"), []byte("k")},
        {[]byte("HKEYS"), []byte("k")},
        {[]byte("HVALS"), []byte("k")},
        {[]byte("HGETALL"), []byte("k")},
        {[]byte("HMGET"), []byte("k"), []byte("f")},
    }
    for _, args := range cases {
        out := d.Dispatch(args)
        if !out.IsError() {
            t.Fatalf("expected -WRONGTYPE for %s, got non-error", args[0])
        }
        if !strings.HasPrefix(out.ErrorMessage(), "WRONGTYPE") {
            t.Fatalf("expected WRONGTYPE prefix, got %q for %s", out.ErrorMessage(), args[0])
        }
    }
}

func TestDispatchHSetAppendsVerbatim(t *testing.T) {
    s := store.New()
    rec := &recordingAppender{}
    d := command.NewDispatcher(s, command.WithAppender(rec))
    d.Dispatch([][]byte{[]byte("HSET"), []byte("h"), []byte("f"), []byte("v")})
    assertFrames(t, rec.frames, []string{"HSET", "h", "f", "v"})
}

func TestDispatchHDelAppendsOnlyWhenDeleted(t *testing.T) {
    s := store.New()
    rec := &recordingAppender{}
    d := command.NewDispatcher(s, command.WithAppender(rec))
    d.Dispatch([][]byte{[]byte("HSET"), []byte("h"), []byte("f"), []byte("v")})
    rec.frames = nil // clear

    // HDEL on missing field: should not append
    out := d.Dispatch([][]byte{[]byte("HDEL"), []byte("h"), []byte("missing")})
    if out.IsError() { t.Fatalf("unexpected error: %s", out.ErrorMessage()) }
    if len(rec.frames) != 0 { t.Fatalf("expected no append on missing field, got %d", len(rec.frames)) }

    // HDEL on existing field: should append
    d.Dispatch([][]byte{[]byte("HDEL"), []byte("h"), []byte("f")})
    assertFrames(t, rec.frames, []string{"HDEL", "h", "f"})
}

func TestDispatchHashReadsNeverAppend(t *testing.T) {
    s := store.New()
    rec := &recordingAppender{}
    d := command.NewDispatcher(s, command.WithAppender(rec))
    d.Dispatch([][]byte{[]byte("HSET"), []byte("h"), []byte("f"), []byte("v")})
    rec.frames = nil

    reads := [][][]byte{
        {[]byte("HGET"), []byte("h"), []byte("f")},
        {[]byte("HEXISTS"), []byte("h"), []byte("f")},
        {[]byte("HLEN"), []byte("h")},
        {[]byte("HKEYS"), []byte("h")},
        {[]byte("HVALS"), []byte("h")},
        {[]byte("HGETALL"), []byte("h")},
        {[]byte("HMGET"), []byte("h"), []byte("f")},
    }
    for _, args := range reads {
        d.Dispatch(args)
    }
    if len(rec.frames) != 0 {
        t.Fatalf("read commands appended %d frames", len(rec.frames))
    }
}
```

- [ ] **Step 2: Run; confirm FAIL**

- [ ] **Step 3: Implement command handlers in `commands.go`**

The existing `wrongArity()` helper at `internal/command/commands.go:138` is **no-arg** and the existing `errWrongArity` constant is `"ERR wrong number of arguments"`. Phase 3.1 keeps both unchanged — Hash handlers call `wrongArity()` with no argument, matching all Phase 1/2 commands.

**Required imports for `internal/command/commands.go`** (add to the existing import block; keep `strconv`, `time`, `xredis/internal/resp`):

```go
import (
    "errors"
    "strconv"
    "time"

    "xredis/internal/resp"
    "xredis/internal/store"
)
```

Append the following functions after the existing `ttl` handler (around line 128) and before `parseDurationSeconds`:

```go
const errWrongTypeMsg = "WRONGTYPE Operation against a key holding the wrong kind of value"

func (d *Dispatcher) hset(args [][]byte) (resp.Value, [][]byte, bool) {
    // HSET key field value [field value ...]
    if len(args) < 4 || (len(args)-2)%2 != 0 {
        return wrongArity(), nil, false
    }
    key := args[1]
    pairs := args[2:]
    fields := make([][]byte, 0, len(pairs)/2)
    values := make([][]byte, 0, len(pairs)/2)
    for i := 0; i < len(pairs); i += 2 {
        fields = append(fields, pairs[i])
        values = append(values, pairs[i+1])
    }
    n, err := d.store.HSet(key, fields, values)
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg), nil, false
        }
        return resp.Error("ERR " + compactError(err)), nil, false
    }
    return resp.Integer(int64(n)), args, true
}

func (d *Dispatcher) hget(args [][]byte) resp.Value {
    if len(args) != 3 {
        return wrongArity()
    }
    v, ok, err := d.store.HGet(args[1], args[2])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) {
            return resp.Error(errWrongTypeMsg)
        }
        return resp.Error("ERR " + compactError(err))
    }
    if !ok {
        return resp.NullBulkString()
    }
    return resp.BulkString(v)
}

func (d *Dispatcher) hdel(args [][]byte) (resp.Value, [][]byte, bool) {
    if len(args) < 3 {
        return wrongArity(), nil, false
    }
    n, err := d.store.HDel(args[1], args[2:])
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

func (d *Dispatcher) hexists(args [][]byte) resp.Value {
    if len(args) != 3 { return wrongArity() }
    ex, err := d.store.HExists(args[1], args[2])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) { return resp.Error(errWrongTypeMsg) }
        return resp.Error("ERR " + compactError(err))
    }
    if ex { return resp.Integer(1) }
    return resp.Integer(0)
}

func (d *Dispatcher) hlen(args [][]byte) resp.Value {
    if len(args) != 2 { return wrongArity() }
    n, err := d.store.HLen(args[1])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) { return resp.Error(errWrongTypeMsg) }
        return resp.Error("ERR " + compactError(err))
    }
    return resp.Integer(int64(n))
}

func (d *Dispatcher) hkeys(args [][]byte) resp.Value {
    if len(args) != 2 { return wrongArity() }
    keys, err := d.store.HKeys(args[1])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) { return resp.Error(errWrongTypeMsg) }
        return resp.Error("ERR " + compactError(err))
    }
    return resp.ArrayOfBulks(keys)
}

func (d *Dispatcher) hvals(args [][]byte) resp.Value {
    if len(args) != 2 { return wrongArity() }
    vals, err := d.store.HVals(args[1])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) { return resp.Error(errWrongTypeMsg) }
        return resp.Error("ERR " + compactError(err))
    }
    return resp.ArrayOfBulks(vals)
}

func (d *Dispatcher) hgetall(args [][]byte) resp.Value {
    if len(args) != 2 { return wrongArity() }
    fields, values, err := d.store.HGetAll(args[1])
    if err != nil {
        if errors.Is(err, store.ErrWrongType) { return resp.Error(errWrongTypeMsg) }
        return resp.Error("ERR " + compactError(err))
    }
    interleaved := make([][]byte, 0, len(fields)*2)
    for i := range fields {
        interleaved = append(interleaved, fields[i], values[i])
    }
    return resp.ArrayOfBulks(interleaved)
}

func (d *Dispatcher) hmget(args [][]byte) resp.Value {
    if len(args) < 3 { return wrongArity() }
    fields := args[2:]
    values, found, err := d.store.HMGet(args[1], fields)
    if err != nil {
        if errors.Is(err, store.ErrWrongType) { return resp.Error(errWrongTypeMsg) }
        return resp.Error("ERR " + compactError(err))
    }
    arr := make([]resp.Value, len(values))
    for i := range values {
        if found[i] {
            arr[i] = resp.BulkString(values[i])
        } else {
            arr[i] = resp.NullBulkString()
        }
    }
    return resp.Array(arr...)
}
```

- [ ] **Step 4: Wire dispatcher switch**

In `internal/command/dispatcher.go`'s `Dispatch` switch:

```go
case "HSET":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.hset(args)
    })
case "HGET":
    return d.hget(args)
case "HDEL":
    return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
        return d.hdel(args)
    })
case "HEXISTS":
    return d.hexists(args)
case "HLEN":
    return d.hlen(args)
case "HKEYS":
    return d.hkeys(args)
case "HVALS":
    return d.hvals(args)
case "HGETALL":
    return d.hgetall(args)
case "HMGET":
    return d.hmget(args)
```

- [ ] **Step 5: Run; confirm PASS**

```
go test ./internal/command/ -race -count=1 -v
```

### Task 3.3: Update `get` to translate `ErrWrongType` to `-WRONGTYPE`

**Files:**
- Modify: `internal/command/commands.go`
- Modify: `internal/command/dispatcher_test.go`

(Already done in Chunk 1 Task 1.2 Step 6, but verify.)

- [ ] **Step 1: Add a regression test**

```go
func TestDispatchGetReturnsWrongTypeForHash(t *testing.T) {
    s := store.New()
    d := command.NewDispatcher(s)
    d.Dispatch([][]byte{[]byte("HSET"), []byte("h"), []byte("f"), []byte("v")})
    out := d.Dispatch([][]byte{[]byte("GET"), []byte("h")})
    if !out.IsError() { t.Fatal("expected error") }
    if !strings.HasPrefix(out.ErrorMessage(), "WRONGTYPE") {
        t.Fatalf("expected WRONGTYPE, got %q", out.ErrorMessage())
    }
}
```

- [ ] **Step 2: Run**

```
go test ./internal/command/ -run TestDispatchGetReturnsWrongTypeForHash -count=1 -v
```

If failing, fix the `get` handler in `commands.go` per Chunk 1 Task 1.2 Step 6 spec.

### Verification gate for Chunk 3

```
gofmt -l internal/
go vet ./...
go test ./... -race -count=1
```

Clean / green.

---

## Chunk 4: AOF persistence tests, integration tests, README

**Outcome of chunk:** AOF correctly persists and replays Hash commands across server restart, including HDEL-to-empty deletion. End-to-end TCP tests confirm wire-level behavior. README documents the new Hash command set and the GET WRONGTYPE behavior change. Final all-package `-race` test suite is green.

### Task 4.1: AOF replay tests for Hash

**Files:**
- Modify: `internal/persistence/aof_test.go`

- [ ] **Step 1: Tests**

Add two test functions to `internal/persistence/aof_test.go`. They mirror the Phase 2 patterns; reuse the existing `tempAOFPath` helper.

```go
func TestAOFReplayHashRoundTrip(t *testing.T) {
    path := filepath.Join(t.TempDir(), "h.aof")
    a, err := persistence.Open(path, "always", false)
    if err != nil { t.Fatal(err) }
    a.Lock()
    a.Append([][]byte{[]byte("HSET"), []byte("h"), []byte("f1"), []byte("v1")})
    a.Append([][]byte{[]byte("HSET"), []byte("h"), []byte("f2"), []byte("v2")})
    a.Append([][]byte{[]byte("HDEL"), []byte("h"), []byte("f1")})
    a.Unlock()
    if err := a.Close(); err != nil { t.Fatal(err) }

    var captured [][][]byte
    dispatch := func(args [][]byte) resp.Value {
        copy := make([][]byte, len(args))
        for i, a := range args { copy[i] = append([]byte(nil), a...) }
        captured = append(captured, copy)
        return resp.SimpleString("OK")
    }
    truncated, err := persistence.Replay(path, dispatch)
    if err != nil { t.Fatal(err) }
    if truncated { t.Fatal("unexpected truncation") }
    if len(captured) != 3 {
        t.Fatalf("expected 3 frames, got %d", len(captured))
    }
}

func TestAOFReplayHashHdelEmptyDeletesKey(t *testing.T) {
    // Verifies that the dispatched semantic — HDEL of last field removes key —
    // is reproduced under replay. We use a real dispatcher here to exercise
    // the integration.
    path := filepath.Join(t.TempDir(), "h.aof")
    a, err := persistence.Open(path, "always", false)
    if err != nil { t.Fatal(err) }
    a.Lock()
    a.Append([][]byte{[]byte("HSET"), []byte("h"), []byte("f"), []byte("v")})
    a.Append([][]byte{[]byte("HDEL"), []byte("h"), []byte("f")})
    a.Unlock()
    if err := a.Close(); err != nil { t.Fatal(err) }

    s := store.New()
    d := command.NewDispatcher(s) // no appender; replay-style dispatch
    truncated, err := persistence.Replay(path, d.Dispatch)
    if err != nil { t.Fatal(err) }
    if truncated { t.Fatal("unexpected truncation") }
    if got := s.Exists([]byte("h")); got != 0 {
        t.Fatalf("expected key removed after replay, Exists=%d", got)
    }
}
```

(Imports: `"path/filepath"`, `"xredis/internal/store"`, `"xredis/internal/command"`, `"xredis/internal/resp"`, `"xredis/internal/persistence"`. Some are already there.)

- [ ] **Step 2: Run; confirm PASS**

```
go test ./internal/persistence/ -race -count=1 -v
```

### Task 4.2: TCP integration tests

**Files:**
- Create: `tests/integration/hash_test.go`

- [ ] **Step 1: Test**

`tests/integration/hash_test.go` uses `package integration_test`, the same package as `tests/integration/aof_test.go`. The existing `startAOFServer`, `dialServer`, `assertResponse`, `respCommand`, and `sendAndRead` helpers are directly callable.

```go
func TestHashEndToEndOverTCP(t *testing.T) {
    cfg := config.Default()
    cfg.Port = 0
    cfg.AOFEnabled = false
    addr, shutdown := startAOFServer(t, cfg)
    defer shutdown()

    conn := dialServer(t, addr)
    defer conn.Close()
    reader := bufio.NewReader(conn)

    // HSET
    assertResponse(t, conn, reader, respCommand("HSET", "h", "f1", "v1", "f2", "v2"), ":2\r\n")
    // HLEN
    assertResponse(t, conn, reader, respCommand("HLEN", "h"), ":2\r\n")
    // HGET
    assertResponse(t, conn, reader, respCommand("HGET", "h", "f1"), "$2\r\nv1\r\n")
    // HMGET
    assertResponse(t, conn, reader, respCommand("HMGET", "h", "f1", "missing", "f2"),
        "*3\r\n$2\r\nv1\r\n$-1\r\n$2\r\nv2\r\n")
    // HEXISTS
    assertResponse(t, conn, reader, respCommand("HEXISTS", "h", "f1"), ":1\r\n")
    assertResponse(t, conn, reader, respCommand("HEXISTS", "h", "missing"), ":0\r\n")
    // HDEL
    assertResponse(t, conn, reader, respCommand("HDEL", "h", "f1", "missing"), ":1\r\n")
    // HKEYS / HVALS / HGETALL — order is implementation-defined but length is fixed
    // We check size only, then assert that the remaining single field is f2.
    keysResp := sendAndRead(t, conn, reader, respCommand("HKEYS", "h"))
    if !strings.HasPrefix(keysResp, "*1\r\n$2\r\nf2\r\n") {
        t.Fatalf("HKEYS: got %q", keysResp)
    }
}

func TestHashWrongTypeOverTCP(t *testing.T) {
    cfg := config.Default()
    cfg.Port = 0
    cfg.AOFEnabled = false
    addr, shutdown := startAOFServer(t, cfg)
    defer shutdown()

    conn := dialServer(t, addr)
    defer conn.Close()
    reader := bufio.NewReader(conn)

    assertResponse(t, conn, reader, respCommand("SET", "k", "v"), "+OK\r\n")
    assertResponse(t, conn, reader, respCommand("HGET", "k", "f"),
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
    assertResponse(t, conn, reader, respCommand("GET", "k"), "$1\r\nv\r\n") // string still works
}

func TestHashAOFPersistsAcrossRestart(t *testing.T) {
    path := filepath.Join(t.TempDir(), "h.aof")
    cfg := config.Default()
    cfg.Port = 0
    cfg.AOFPath = path
    cfg.AOFFsync = "always"

    addr, shutdown := startAOFServer(t, cfg)
    conn := dialServer(t, addr)
    reader := bufio.NewReader(conn)

    assertResponse(t, conn, reader, respCommand("HSET", "h", "f1", "v1", "f2", "v2"), ":2\r\n")
    assertResponse(t, conn, reader, respCommand("HDEL", "h", "f1"), ":1\r\n")
    conn.Close()
    shutdown()

    // Restart with same AOF path
    addr2, shutdown2 := startAOFServer(t, cfg)
    defer shutdown2()
    conn2 := dialServer(t, addr2)
    defer conn2.Close()
    reader2 := bufio.NewReader(conn2)

    assertResponse(t, conn2, reader2, respCommand("HLEN", "h"), ":1\r\n")
    assertResponse(t, conn2, reader2, respCommand("HGET", "h", "f2"), "$2\r\nv2\r\n")
    assertResponse(t, conn2, reader2, respCommand("HEXISTS", "h", "f1"), ":0\r\n")
}

func TestHashHDelToEmptyAcrossRestart(t *testing.T) {
    path := filepath.Join(t.TempDir(), "h.aof")
    cfg := config.Default()
    cfg.Port = 0
    cfg.AOFPath = path
    cfg.AOFFsync = "always"

    addr, shutdown := startAOFServer(t, cfg)
    conn := dialServer(t, addr)
    reader := bufio.NewReader(conn)

    assertResponse(t, conn, reader, respCommand("HSET", "h", "f", "v"), ":1\r\n")
    assertResponse(t, conn, reader, respCommand("HDEL", "h", "f"), ":1\r\n")
    conn.Close()
    shutdown()

    addr2, shutdown2 := startAOFServer(t, cfg)
    defer shutdown2()
    conn2 := dialServer(t, addr2)
    defer conn2.Close()
    reader2 := bufio.NewReader(conn2)

    assertResponse(t, conn2, reader2, respCommand("EXISTS", "h"), ":0\r\n")
}
```

(Both `tests/integration/aof_test.go` and the new `hash_test.go` use `package integration_test`, so the existing `startAOFServer`, `dialServer`, `assertResponse`, `respCommand`, and `sendAndRead` helpers are directly callable from `hash_test.go`. No relocation or duplication is needed.)

- [ ] **Step 2: Run; confirm PASS**

```
go test ./tests/integration/ -race -count=1 -v
```

### Task 4.3: README updates

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Add a "Hash Commands" subsection**

Under the existing "Supported Commands" or equivalent area, add:

```markdown
### Hash Commands (Phase 3.1)

| Command | Behavior |
|---------|----------|
| `HSET key field value [field value ...]` | Set fields; returns count of newly created fields. |
| `HGET key field` | Returns the field's value, or nil if missing. |
| `HDEL key field [field ...]` | Deletes fields; returns count actually deleted. Removes the key from the keyspace if empty afterwards. |
| `HEXISTS key field` | Returns 1 if the field exists, 0 otherwise. |
| `HLEN key` | Returns the number of fields. |
| `HKEYS key` | Returns all field names. |
| `HVALS key` | Returns all field values. |
| `HGETALL key` | Returns all field-value pairs. |
| `HMGET key field [field ...]` | Returns one entry per requested field; missing fields appear as nil. |

All hash commands return `-WRONGTYPE` if the key exists with a non-hash value.

`GET` on a non-string key (e.g. a hash) also returns `-WRONGTYPE`. This matches the Redis protocol.
```

- [ ] **Step 2: Update the linked design docs**

Add to the existing Design list in README:

```markdown
- Phase 3 (Multi-type values): [`docs/superpowers/specs/2026-05-08-xredis-phase3-data-types-design.md`](docs/superpowers/specs/2026-05-08-xredis-phase3-data-types-design.md)
```

- [ ] **Step 3: Verify markdown renders without syntax issues**

```
go test ./... -race -count=1
```

(Should still be green; README is doc-only.)

### Task 4.4: Final verification gate

**Files:** none (commands only)

- [ ] **Step 1: Format**

```
gofmt -l .
```

Expected: no output.

- [ ] **Step 2: Vet**

```
go vet ./...
```

Expected: no output.

- [ ] **Step 3: Race-test all packages**

```
go test ./... -race -count=1
```

Expected: every package PASS.

- [ ] **Step 4: Self-review checklist**

Confirm:
- [ ] No `panic` calls in `internal/store/hash.go` or `internal/store/store.go`.
- [ ] No tests use fixed `time.Sleep` for synchronization (use polling or `SetExpireAt(time.Unix(1,0))` instead).
- [ ] Every Hash command in dispatcher reads through `store` (no direct map access from `command` package).
- [ ] No new third-party dependencies in `go.mod`.
- [ ] All test files use `t.TempDir()` for AOF paths.
- [ ] `internal/store/internal_test.go` is the only `package store` test file (white-box exception is documented in the spec).

### Final review handoff

After Task 4.4 passes:
1. Dispatch a final cross-package code reviewer (subagent-driven-development pattern from Phase 2).
2. Address any Critical / Important findings.
3. Mark the implementation complete.

---

## Risk + rollback notes

- The `value` struct change is the only schema-style change. If a Critical issue surfaces post-Phase-3.1 that requires reverting, the rollback is to remove the `kind`/`hash` fields and revert `Get`'s signature — bounded surface area.
- AOF files written under Phase 3.1 are forward-incompatible with Phase 1/2 binaries (those binaries will fail-fast on `HSET`/`HDEL` as unknown commands during replay, which is per-spec policy error). This is documented and matches Phase 2's forward-compatibility model.
- The `Get` signature change ripples to all `Get` callers — covered explicitly in Task 1.2 Step 6.
