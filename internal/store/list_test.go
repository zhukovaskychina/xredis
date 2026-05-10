package store_test

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"xredis/internal/store"
)

func rangesEqual(a, b [][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !bytes.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func TestLPushSingleAndMultiOrder(t *testing.T) {
	s := store.New()
	if _, err := s.LPush([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.LRange([]byte("k"), 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	if want := [][]byte{[]byte("a")}; !rangesEqual(got, want) {
		t.Fatalf("after single LPush got %v want %v", got, want)
	}

	if _, err := s.LPush([]byte("k"), [][]byte{[]byte("b"), []byte("c"), []byte("d")}); err != nil {
		t.Fatal(err)
	}
	got, err = s.LRange([]byte("k"), 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	want := [][]byte{[]byte("d"), []byte("c"), []byte("b"), []byte("a")}
	if !rangesEqual(got, want) {
		t.Fatalf("after multi LPush got %v want %v", got, want)
	}
}

func TestRPushSingleAndMultiOrder(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.LRange([]byte("k"), 0, -1)
	if err != nil || !rangesEqual(got, [][]byte{[]byte("a")}) {
		t.Fatalf("single RPush: got %v err=%v", got, err)
	}
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	got, err = s.LRange([]byte("k"), 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	want := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	if !rangesEqual(got, want) {
		t.Fatalf("multi RPush: got %v want %v", got, want)
	}
}

func TestLPushOnStringWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	exp := time.Now().Add(3600 * time.Second)
	if !s.SetExpireAt([]byte("k"), exp) {
		t.Fatal("SetExpireAt")
	}
	ttlBefore := s.TTL([]byte("k"))
	if _, err := s.LPush([]byte("k"), [][]byte{[]byte("a")}); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("want ErrWrongType got %v", err)
	}
	ttlAfter := s.TTL([]byte("k"))
	if ttlBefore < 3595 || ttlBefore > 3600 {
		t.Fatalf("ttlBefore out of band: %d", ttlBefore)
	}
	diff := ttlAfter - ttlBefore
	if diff < -1 || diff > 1 {
		t.Fatalf("TTL changed too much before=%d after=%d", ttlBefore, ttlAfter)
	}
	got, ok, err := s.Get([]byte("k"))
	if err != nil || !ok || string(got) != "v" {
		t.Fatalf("string key mutated: ok=%v err=%v", ok, err)
	}
}

func TestRPushOnStringWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	exp := time.Now().Add(3600 * time.Second)
	if !s.SetExpireAt([]byte("k"), exp) {
		t.Fatal("SetExpireAt")
	}
	ttlBefore := s.TTL([]byte("k"))
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("x")}); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("want ErrWrongType got %v", err)
	}
	ttlAfter := s.TTL([]byte("k"))
	diff := ttlAfter - ttlBefore
	if diff < -1 || diff > 1 {
		t.Fatalf("TTL drift before=%d after=%d", ttlBefore, ttlAfter)
	}
	got, ok, err := s.Get([]byte("k"))
	if err != nil {
		t.Fatalf("Get error after wrong-type RPush: %v", err)
	}
	if !ok || string(got) != "v" {
		t.Fatalf("expected string %q intact, got %q ok=%v", "v", got, ok)
	}
}

func TestLPushPreservesTTL(t *testing.T) {
	s := store.New()
	if _, err := s.LPush([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	if !s.SetExpireAt([]byte("k"), time.Now().Add(time.Hour)) {
		t.Fatal("SetExpireAt")
	}
	if _, err := s.LPush([]byte("k"), [][]byte{[]byte("b")}); err != nil {
		t.Fatal(err)
	}
	if ttl := s.TTL([]byte("k")); ttl < 1 || ttl > 3600 {
		t.Fatalf("expected TTL in (0,3600], got %d", ttl)
	}
}

func TestRPushPreservesTTL(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	if !s.Expire([]byte("k"), time.Hour) {
		t.Fatal("Expire")
	}
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("b")}); err != nil {
		t.Fatal(err)
	}
	if ttl := s.TTL([]byte("k")); ttl < 1 || ttl > 3600 {
		t.Fatalf("TTL out of band: %d", ttl)
	}
}

func TestLPushReplacesExpiredKey(t *testing.T) {
	s := store.New()
	if _, err := s.LPush([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	if !s.SetExpireAt([]byte("k"), time.Unix(1, 0)) {
		t.Fatal("SetExpireAt")
	}
	if _, err := s.LPush([]byte("k"), [][]byte{[]byte("b")}); err != nil {
		t.Fatal(err)
	}
	if ttl := s.TTL([]byte("k")); ttl != -1 {
		t.Fatalf("want no TTL (-1), got %d", ttl)
	}
	got, err := s.LRange([]byte("k"), 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	if !rangesEqual(got, [][]byte{[]byte("b")}) {
		t.Fatalf("want [b], got %#v", got)
	}
}

func TestRPushReplacesExpiredKey(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	if !s.SetExpireAt([]byte("k"), time.Unix(1, 0)) {
		t.Fatal("SetExpireAt")
	}
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("b")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.LRange([]byte("k"), 0, -1)
	if err != nil || !rangesEqual(got, [][]byte{[]byte("b")}) {
		t.Fatalf("got %v err=%v", got, err)
	}
	if s.TTL([]byte("k")) != -1 {
		t.Fatal("TTL should be unset")
	}
}

func TestLPushBinarySafe(t *testing.T) {
	s := store.New()
	payload := []byte{0, '\r', '\n', 0xff, 0x00}
	if _, err := s.LPush([]byte("k"), [][]byte{payload}); err != nil {
		t.Fatal(err)
	}
	rg, err := s.LRange([]byte("k"), 0, -1)
	if err != nil || len(rg) != 1 || !bytes.Equal(rg[0], payload) {
		t.Fatalf("LRange mismatch: %#v err=%v", rg, err)
	}
	idx, ok, err := s.LIndex([]byte("k"), 0)
	if err != nil || !ok || !bytes.Equal(idx, payload) {
		t.Fatalf("LIndex: %#v ok=%v err=%v", idx, ok, err)
	}
	n, err := s.LRem([]byte("k"), 1, payload)
	if err != nil || n != 1 {
		t.Fatalf("LRem got n=%d err=%v", n, err)
	}
	if s.Exists([]byte("k")) != 0 {
		t.Fatal("key should be removed after sole element LRem")
	}
	if _, err := s.RPush([]byte("k"), [][]byte{payload}); err != nil {
		t.Fatal(err)
	}
	v, ok, err := s.LPop([]byte("k"))
	if err != nil || !ok || !bytes.Equal(v, payload) {
		t.Fatalf("LPop: %v ok=%v err=%v", v, ok, err)
	}
}

func TestLPopHappy(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	want := []string{"a", "b", "c"}
	for i := 0; i < 3; i++ {
		v, ok, err := s.LPop([]byte("k"))
		if err != nil || !ok || string(v) != want[i] {
			t.Fatalf("step %d: %#v ok=%v err=%v want %s", i, v, ok, err, want[i])
		}
	}
	if s.Exists([]byte("k")) != 0 {
		t.Fatal("expected key absent after draining")
	}
}

func TestRPopHappy(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	want := []string{"c", "b", "a"}
	for _, w := range want {
		v, ok, err := s.RPop([]byte("k"))
		if err != nil || !ok || string(v) != w {
			t.Fatalf("want %s got %#v ok=%v err=%v", w, v, ok, err)
		}
	}
	if s.Exists([]byte("k")) != 0 {
		t.Fatal("key should be gone")
	}
}

func TestLPopMissing(t *testing.T) {
	s := store.New()
	v, ok, err := s.LPop([]byte("missing"))
	if err != nil || ok || v != nil {
		t.Fatalf("got %#v ok=%v err=%v", v, ok, err)
	}
}

func TestRPopMissing(t *testing.T) {
	s := store.New()
	v, ok, err := s.RPop([]byte("missing"))
	if err != nil || ok || v != nil {
		t.Fatalf("got %#v ok=%v err=%v", v, ok, err)
	}
}

func TestLPopWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("s"))
	v, ok, err := s.LPop([]byte("k"))
	if !errors.Is(err, store.ErrWrongType) || ok || v != nil {
		t.Fatalf("want ErrWrongType got ok=%v err=%v val=%v", ok, err, v)
	}
}

func TestRPopWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("s"))
	v, ok, err := s.RPop([]byte("k"))
	if !errors.Is(err, store.ErrWrongType) || ok || v != nil {
		t.Fatalf("want ErrWrongType got %v", err)
	}
}

func TestLPopDeletesKeyWhenEmptyAfterPop(t *testing.T) {
	s := store.New()
	if _, err := s.LPush([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	v, ok, err := s.LPop([]byte("k"))
	if err != nil || !ok || string(v) != "a" {
		t.Fatal(err)
	}
	if s.Exists([]byte("k")) != 0 {
		t.Fatal("Exists want 0")
	}
	if _, err := s.LPush([]byte("k"), [][]byte{[]byte("b")}); err != nil {
		t.Fatal(err)
	}
	if s.TTL([]byte("k")) != -1 {
		t.Fatalf("fresh push should clear TTL semantics (-1 persist), got %d", s.TTL([]byte("k")))
	}
}

func TestRPopDeletesKeyWhenEmptyAfterPop(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("only")}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.RPop([]byte("k")); err != nil {
		t.Fatal(err)
	}
	if s.Exists([]byte("k")) != 0 {
		t.Fatal("key should be deleted")
	}
}

func TestLLenHappy(t *testing.T) {
	s := store.New()
	if n, err := s.LLen([]byte("k")); err != nil || n != 0 {
		t.Fatalf("missing: %d err=%v", n, err)
	}
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("x"), []byte("y")}); err != nil {
		t.Fatal(err)
	}
	n, err := s.LLen([]byte("k"))
	if err != nil || n != 2 {
		t.Fatalf("want 2 got %d err=%v", n, err)
	}
}

func TestLLenWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("s"))
	if _, err := s.LLen([]byte("k")); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("want ErrWrongType got %v", err)
	}
}

func TestLRangeHappyFull(t *testing.T) {
	s := store.New()
	if _, err := s.LPush([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.LRange([]byte("k"), 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	want := [][]byte{[]byte("c"), []byte("b"), []byte("a")}
	if !rangesEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestLRangeHappyMiddle(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.LRange([]byte("k"), 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	want := [][]byte{[]byte("b"), []byte("c")}
	if !rangesEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestLRangeStartGreaterThanStop(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.LRange([]byte("k"), 2, 0)
	if err != nil || len(got) != 0 {
		t.Fatalf("want empty slice, got %#v err=%v", got, err)
	}
	if got == nil {
		t.Fatal("want non-nil empty slice")
	}
}

func TestLRangeNegativeIndices(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.LRange([]byte("k"), -2, -1)
	if err != nil {
		t.Fatal(err)
	}
	want := [][]byte{[]byte("b"), []byte("c")}
	if !rangesEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	got, err = s.LRange([]byte("k"), -100, 100)
	if err != nil || !rangesEqual(got, [][]byte{[]byte("a"), []byte("b"), []byte("c")}) {
		t.Fatalf("full span: %v err=%v", got, err)
	}
	got, err = s.LRange([]byte("k"), -1, -1)
	if err != nil || !rangesEqual(got, [][]byte{[]byte("c")}) {
		t.Fatalf("single tail: %#v err=%v", got, err)
	}
}

func TestLRangeOutOfRangeStart(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.LRange([]byte("k"), 99, 99)
	if err != nil || len(got) != 0 {
		t.Fatalf("want empty, got %#v err=%v", got, err)
	}
}

func TestLRangeOutOfRangeStop(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("x"), []byte("y")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.LRange([]byte("k"), 0, 999)
	if err != nil {
		t.Fatal(err)
	}
	if !rangesEqual(got, [][]byte{[]byte("x"), []byte("y")}) {
		t.Fatalf("clamped stop: %v", got)
	}
}

func TestLRangeMissingKey(t *testing.T) {
	s := store.New()
	got, err := s.LRange([]byte("k"), 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 || got == nil {
		t.Fatalf("want empty non-nil slice, got %#v", got)
	}
}

func TestLRangeWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("s"))
	if _, err := s.LRange([]byte("k"), 0, -1); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("want ErrWrongType got %v", err)
	}
}

func TestLRangeEmptyRangeNegativeBoth(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.LRange([]byte("k"), -100, -50)
	if err != nil || len(got) != 0 {
		t.Fatalf("want empty, got %#v err=%v", got, err)
	}
}

func TestLIndexHit(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		idx  int
		want string
	}{
		{0, "a"},
		{2, "c"},
		{-1, "c"},
		{-3, "a"},
	}
	for _, tc := range tests {
		got, ok, err := s.LIndex([]byte("k"), tc.idx)
		if err != nil || !ok || string(got) != tc.want {
			t.Fatalf("idx %d: got %q ok=%v err=%v want %s", tc.idx, got, ok, err, tc.want)
		}
	}
}

func TestLIndexOutOfRange(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	v, ok, err := s.LIndex([]byte("k"), 99)
	if err != nil || ok || v != nil {
		t.Fatalf("99: %#v ok=%v err=%v", v, ok, err)
	}
	v, ok, err = s.LIndex([]byte("k"), -99)
	if err != nil || ok || v != nil {
		t.Fatalf("-99: %#v ok=%v", v, ok)
	}
}

func TestLIndexMissingKey(t *testing.T) {
	s := store.New()
	v, ok, err := s.LIndex([]byte("k"), 0)
	if err != nil || ok || v != nil {
		t.Fatal("expected miss")
	}
}

func TestLIndexWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("s"))
	_, _, err := s.LIndex([]byte("k"), 0)
	if !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("want ErrWrongType got %v", err)
	}
}

func TestLSetHappy(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	res, err := s.LSet([]byte("k"), 1, []byte("z"))
	if err != nil || res != store.LSetOK {
		t.Fatalf("LSet: res=%v err=%v", res, err)
	}
	got, ok, err := s.LIndex([]byte("k"), 1)
	if err != nil || !ok || string(got) != "z" {
		t.Fatalf("LIndex 1: %q ok=%v", got, ok)
	}
}

func TestLSetNegativeIndex(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	if res, err := s.LSet([]byte("k"), -1, []byte("z")); err != nil || res != store.LSetOK {
		t.Fatal(err)
	}
	got, _, _ := s.LIndex([]byte("k"), -1)
	if string(got) != "z" {
		t.Fatalf("got %q", got)
	}
}

func TestLSetMissingKey(t *testing.T) {
	s := store.New()
	res, err := s.LSet([]byte("k"), 0, []byte("v"))
	if err != nil || res != store.LSetMissingKey {
		t.Fatalf("res=%v err=%v", res, err)
	}
}

func TestLSetOutOfRange(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	res, err := s.LSet([]byte("k"), 99, []byte("x"))
	if err != nil || res != store.LSetIndexOutOfRange {
		t.Fatalf("res=%v err=%v", res, err)
	}
}

func TestLSetWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("s"))
	res, err := s.LSet([]byte("k"), 0, []byte("x"))
	if !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("want ErrWrongType got res=%v err=%v", res, err)
	}
}

func TestLSetTTLPreserved(t *testing.T) {
	s := store.New()
	if _, err := s.LPush([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	if !s.SetExpireAt([]byte("k"), time.Now().Add(time.Hour)) {
		t.Fatal("SetExpireAt")
	}
	if res, err := s.LSet([]byte("k"), 0, []byte("b")); err != nil || res != store.LSetOK {
		t.Fatal(err)
	}
	if ttl := s.TTL([]byte("k")); ttl < 1 || ttl > 3600 {
		t.Fatalf("TTL lost: %d", ttl)
	}
	got, _, _ := s.LIndex([]byte("k"), 0)
	if string(got) != "b" {
		t.Fatalf("value %q", got)
	}
}

func TestLSetNoOpStillSucceeds(t *testing.T) {
	s := store.New()
	v := []byte("v")
	if _, err := s.RPush([]byte("k"), [][]byte{v}); err != nil {
		t.Fatal(err)
	}
	if !s.SetExpireAt([]byte("k"), time.Now().Add(90*time.Second)) {
		t.Fatal("SetExpireAt")
	}
	ttlBefore := s.TTL([]byte("k"))
	res, err := s.LSet([]byte("k"), 0, v)
	if err != nil || res != store.LSetOK {
		t.Fatalf("no-op LSet: res=%v err=%v", res, err)
	}
	ttlAfter := s.TTL([]byte("k"))
	if ttlAfter < 85 || ttlAfter > 90 {
		t.Fatalf("TTL drift before=%d after=%d", ttlBefore, ttlAfter)
	}
	if n, _ := s.LLen([]byte("k")); n != 1 {
		t.Fatalf("len want 1 got %d", n)
	}
	got, ok, err := s.LIndex([]byte("k"), 0)
	if err != nil || !ok || !bytes.Equal(got, v) {
		t.Fatalf("LIndex: %#v", got)
	}
}

func TestLRemPositiveCount(t *testing.T) {
	s := store.New()
	vals := [][]byte{[]byte("a"), []byte("x"), []byte("b"), []byte("x"), []byte("c"), []byte("x")}
	if _, err := s.RPush([]byte("k"), vals); err != nil {
		t.Fatal(err)
	}
	n, err := s.LRem([]byte("k"), 2, []byte("x"))
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	got, _ := s.LRange([]byte("k"), 0, -1)
	want := [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("x")}
	if !rangesEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestLRemNegativeCount(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("x"), []byte("a"), []byte("x"), []byte("b"), []byte("x")}); err != nil {
		t.Fatal(err)
	}
	n, err := s.LRem([]byte("k"), -2, []byte("x"))
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	got, _ := s.LRange([]byte("k"), 0, -1)
	want := [][]byte{[]byte("x"), []byte("a"), []byte("b")}
	if !rangesEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestLRemZeroCount(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("x"), []byte("b"), []byte("x")}); err != nil {
		t.Fatal(err)
	}
	n, err := s.LRem([]byte("k"), 0, []byte("x"))
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	got, _ := s.LRange([]byte("k"), 0, -1)
	if !rangesEqual(got, [][]byte{[]byte("a"), []byte("b")}) {
		t.Fatalf("got %v", got)
	}
}

func TestLRemNotFound(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	n, err := s.LRem([]byte("k"), 5, []byte("z"))
	if err != nil || n != 0 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if n2, _ := s.LLen([]byte("k")); n2 != 2 {
		t.Fatalf("len unchanged want 2 got %d", n2)
	}
}

func TestLRemMissingKey(t *testing.T) {
	s := store.New()
	n, err := s.LRem([]byte("k"), 1, []byte("x"))
	if err != nil || n != 0 {
		t.Fatalf("%d err=%v", n, err)
	}
}

func TestLRemWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("s"))
	if _, err := s.LRem([]byte("k"), 1, []byte("x")); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("got %v", err)
	}
}

func TestLRemMaxInt64(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("a"), []byte("x"), []byte("b"), []byte("x")}); err != nil {
		t.Fatal(err)
	}
	n, err := s.LRem([]byte("k"), math.MaxInt64, []byte("x"))
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	got, _ := s.LRange([]byte("k"), 0, -1)
	if !rangesEqual(got, [][]byte{[]byte("a"), []byte("b")}) {
		t.Fatalf("got %v", got)
	}
}

func TestLRemMinInt64DirectionAsymmetric(t *testing.T) {
	t.Run("tail_minus_one", func(t *testing.T) {
		s := store.New()
		if _, err := s.RPush([]byte("k"), [][]byte{[]byte("x"), []byte("A"), []byte("x"), []byte("B")}); err != nil {
			t.Fatal(err)
		}
		n, err := s.LRem([]byte("k"), -1, []byte("x"))
		if err != nil || n != 1 {
			t.Fatalf("n=%d err=%v", n, err)
		}
		got, _ := s.LRange([]byte("k"), 0, -1)
		want := [][]byte{[]byte("x"), []byte("A"), []byte("B")}
		if !rangesEqual(got, want) {
			t.Fatalf("got %v want %v", got, want)
		}
	})
	t.Run("min_int64", func(t *testing.T) {
		s := store.New()
		if _, err := s.RPush([]byte("k"), [][]byte{[]byte("x"), []byte("A"), []byte("x"), []byte("B")}); err != nil {
			t.Fatal(err)
		}
		n, err := s.LRem([]byte("k"), math.MinInt64, []byte("x"))
		if err != nil || n != 2 {
			t.Fatalf("n=%d err=%v", n, err)
		}
		got, _ := s.LRange([]byte("k"), 0, -1)
		want := [][]byte{[]byte("A"), []byte("B")}
		if !rangesEqual(got, want) {
			t.Fatalf("got %v want %v", got, want)
		}
	})
}

func TestLRemEmptyKeyAfterAllRemoved(t *testing.T) {
	s := store.New()
	if _, err := s.RPush([]byte("k"), [][]byte{[]byte("x"), []byte("x")}); err != nil {
		t.Fatal(err)
	}
	n, err := s.LRem([]byte("k"), 0, []byte("x"))
	if err != nil || n != 2 {
		t.Fatal(err)
	}
	if s.Exists([]byte("k")) != 0 {
		t.Fatal("Exists should be 0")
	}
}

func TestLPushThenSetReturnsWrongType(t *testing.T) {
	s := store.New()
	if _, err := s.LPush([]byte("k"), [][]byte{[]byte("v")}); err != nil {
		t.Fatal(err)
	}
	s.Set([]byte("k"), []byte("s"))
	if _, err := s.LRange([]byte("k"), 0, -1); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("want ErrWrongType got %v", err)
	}
}

func TestListLinearizationInvariant(t *testing.T) {
	seedList := []int64{1, 2, 3}
	const goroutines = 8
	const opsPerGoroutine = 200

	for _, seed := range seedList {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			s := store.New()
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
								errCount.Add(1)
								return
							}
						case 1:
							if _, err := s.RPush([]byte("k"), [][]byte{[]byte("v")}); err != nil {
								errCount.Add(1)
								return
							}
						case 2:
							if _, _, err := s.LPop([]byte("k")); err != nil {
								errCount.Add(1)
								return
							}
						case 3:
							if _, _, err := s.RPop([]byte("k")); err != nil {
								errCount.Add(1)
								return
							}
						case 4:
							if _, err := s.LLen([]byte("k")); err != nil {
								errCount.Add(1)
								return
							}
						case 5:
							if _, err := s.LRange([]byte("k"), 0, -1); err != nil {
								errCount.Add(1)
								return
							}
						case 6:
							if _, _, err := s.LIndex([]byte("k"), 0); err != nil {
								errCount.Add(1)
								return
							}
						case 7:
							n, _ := s.LLen([]byte("k"))
							if n > 0 {
								_, err := s.LSet([]byte("k"), 0, []byte("v"))
								if errors.Is(err, store.ErrWrongType) {
									errCount.Add(1)
									return
								}
							}
						case 8:
							if _, err := s.LRem([]byte("k"), 1, []byte("v")); err != nil {
								errCount.Add(1)
								return
							}
						}
					}
				}(seeds[g])
			}
			wg.Wait()

			if errCount.Load() != 0 {
				t.Fatalf("unexpected list op errors: %d", errCount.Load())
			}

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
				errCount.Add(1)
				return
			}
			if _, _, err := s.LPop([]byte("k")); err != nil {
				errCount.Add(1)
				return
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
