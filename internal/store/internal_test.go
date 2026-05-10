package store

import (
	"container/list"
	"testing"
	"time"
)

// This file contains test-only helpers exposing internal state for white-box
// tests in package store. It is gated to test builds (file name `_test.go`).

// KindForTest returns the kind of the keyspace entry for key, or false if
// the key is missing.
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
// when the key is missing or holds a non-hash value.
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

// SetExpiredForTest forces an existing entry's expiresAt to the given (past)
// time WITHOUT eagerly deleting the entry. This produces an "expired but still
// present" state needed to exercise lazy-expiration branches inside read paths
// that the public Expire / SetExpireAt API would otherwise skip past by
// deleting the key immediately when the deadline is non-future.
func SetExpiredForTest(s *Store, key []byte, deadline time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	v, ok := s.data[string(key)]
	if !ok {
		return
	}
	v.expiresAt = deadline
	s.data[string(key)] = v
}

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
