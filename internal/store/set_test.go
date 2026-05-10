package store_test

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"
	"testing"
	"time"

	"xredis/internal/store"
)

func sortByteSlices(ss [][]byte) {
	sort.Slice(ss, func(i, j int) bool {
		return bytes.Compare(ss[i], ss[j]) < 0
	})
}

func assertByteSetEqual(t *testing.T, got [][]byte, want [][]byte) {
	t.Helper()
	sortByteSlices(got)
	sortByteSlices(want)
	if len(got) != len(want) {
		t.Fatalf("length mismatch: got %d want %d", len(got), len(want))
	}
	for i := range got {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("element %d: got %q want %q", i, got[i], want[i])
		}
	}
}

func TestSAddSingleMember(t *testing.T) {
	s := store.New()
	n, err := s.SAdd([]byte("k"), [][]byte{[]byte("a")})
	if err != nil || n != 1 {
		t.Fatalf("first SAdd: n=%d err=%v", n, err)
	}
	n, err = s.SAdd([]byte("k"), [][]byte{[]byte("a")})
	if err != nil || n != 0 {
		t.Fatalf("second SAdd: n=%d err=%v", n, err)
	}
	c, err := s.SCard([]byte("k"))
	if err != nil || c != 1 {
		t.Fatalf("SCard: %d err=%v", c, err)
	}
}

func TestSAddMultipleMembers(t *testing.T) {
	s := store.New()
	n, err := s.SAdd([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	if err != nil || n != 3 {
		t.Fatalf("first SAdd: n=%d err=%v", n, err)
	}
	n, err = s.SAdd([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("d")})
	if err != nil || n != 1 {
		t.Fatalf("second SAdd: n=%d err=%v", n, err)
	}
	c, err := s.SCard([]byte("k"))
	if err != nil || c != 4 {
		t.Fatalf("SCard: %d err=%v", c, err)
	}
}

func TestSAddDuplicatesInSameCall(t *testing.T) {
	s := store.New()
	n, err := s.SAdd([]byte("k"), [][]byte{[]byte("m"), []byte("m"), []byte("m")})
	if err != nil || n != 1 {
		t.Fatalf("SAdd: n=%d err=%v", n, err)
	}
	c, err := s.SCard([]byte("k"))
	if err != nil || c != 1 {
		t.Fatalf("SCard: %d err=%v", c, err)
	}
}

func TestSAddReturnsWrongTypeForString(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	n, err := s.SAdd([]byte("k"), [][]byte{[]byte("m")})
	if !errors.Is(err, store.ErrWrongType) || n != 0 {
		t.Fatalf("want ErrWrongType n=0 got n=%d err=%v", n, err)
	}
	got, ok, gerr := s.Get([]byte("k"))
	if gerr != nil || !ok || string(got) != "v" {
		t.Fatalf("string key mutated: ok=%v err=%v got=%q", ok, gerr, got)
	}
}

func TestSAddOnStringKeyPreservesTTL(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	deadline := time.Now().Add(10 * time.Minute)
	if !s.SetExpireAt([]byte("k"), deadline) {
		t.Fatal("SetExpireAt failed")
	}
	before := s.TTL([]byte("k"))
	n, err := s.SAdd([]byte("k"), [][]byte{[]byte("m")})
	if !errors.Is(err, store.ErrWrongType) || n != 0 {
		t.Fatalf("SAdd: n=%d err=%v", n, err)
	}
	after := s.TTL([]byte("k"))
	if math.Abs(float64(after-before)) > 1 {
		t.Fatalf("TTL drift too large: before=%d after=%d", before, after)
	}
}

func TestSAddPreservesExistingTTL(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Minute)
	if !s.SetExpireAt([]byte("k"), deadline) {
		t.Fatal("SetExpireAt failed")
	}
	before := s.TTL([]byte("k"))
	n, err := s.SAdd([]byte("k"), [][]byte{[]byte("b")})
	if err != nil || n != 1 {
		t.Fatalf("SAdd: n=%d err=%v", n, err)
	}
	after := s.TTL([]byte("k"))
	if math.Abs(float64(after-before)) > 1 {
		t.Fatalf("TTL drift too large: before=%d after=%d", before, after)
	}
}

func TestSAddReplacesExpiredKey(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	if !s.SetExpireAt([]byte("k"), time.Unix(1, 0)) {
		t.Fatal("SetExpireAt failed")
	}
	n, err := s.SAdd([]byte("k"), [][]byte{[]byte("m")})
	if err != nil || n != 1 {
		t.Fatalf("SAdd: n=%d err=%v", n, err)
	}
	c, err := s.SCard([]byte("k"))
	if err != nil || c != 1 {
		t.Fatalf("SCard: %d err=%v", c, err)
	}
	if s.TTL([]byte("k")) != -1 {
		t.Fatalf("expected no TTL, got %d", s.TTL([]byte("k")))
	}
}

func TestSAddBinarySafeMembers(t *testing.T) {
	s := store.New()
	member := []byte{0, '\r', '\n', 0xff}
	n, err := s.SAdd([]byte("k"), [][]byte{member})
	if err != nil || n != 1 {
		t.Fatalf("SAdd: n=%d err=%v", n, err)
	}
	ok, err := s.SIsMember([]byte("k"), member)
	if err != nil || !ok {
		t.Fatalf("SIsMember: ok=%v err=%v", ok, err)
	}
	got, err := s.SMembers([]byte("k"))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !bytes.Equal(got[0], member) {
		t.Fatalf("SMembers round-trip: got %v want %v", got, member)
	}
}

func TestSAddNilMembersDefensive(t *testing.T) {
	s := store.New()
	n, err := s.SAdd([]byte("k"), nil)
	if err != nil || n != 0 {
		t.Fatalf("SAdd(nil members): n=%d err=%v", n, err)
	}
	if s.Exists([]byte("k")) != 0 {
		t.Fatal("expected no key created")
	}
}

func TestSAddEmptyMembersDefensive(t *testing.T) {
	s := store.New()
	n, err := s.SAdd([]byte("k"), [][]byte{})
	if err != nil || n != 0 {
		t.Fatalf("SAdd(empty): n=%d err=%v", n, err)
	}
	if s.Exists([]byte("k")) != 0 {
		t.Fatal("expected no key created")
	}
}

func TestSRemHappyPath(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	n, err := s.SRem([]byte("k"), [][]byte{[]byte("b")})
	if err != nil || n != 1 {
		t.Fatalf("SRem: n=%d err=%v", n, err)
	}
	c, err := s.SCard([]byte("k"))
	if err != nil || c != 2 {
		t.Fatalf("SCard: %d err=%v", c, err)
	}
}

func TestSRemMissingMembers(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	n, err := s.SRem([]byte("k"), [][]byte{[]byte("b"), []byte("c")})
	if err != nil || n != 0 {
		t.Fatalf("SRem: n=%d err=%v", n, err)
	}
	c, err := s.SCard([]byte("k"))
	if err != nil || c != 1 {
		t.Fatalf("SCard: %d err=%v", c, err)
	}
}

func TestSRemMissingKey(t *testing.T) {
	s := store.New()
	n, err := s.SRem([]byte("missing"), [][]byte{[]byte("m")})
	if err != nil || n != 0 {
		t.Fatalf("SRem: n=%d err=%v", n, err)
	}
}

func TestSRemReturnsWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	n, err := s.SRem([]byte("k"), [][]byte{[]byte("m")})
	if !errors.Is(err, store.ErrWrongType) || n != 0 {
		t.Fatalf("want ErrWrongType got n=%d err=%v", n, err)
	}
}

func TestSRemEmptiesDeletesKey(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	n, err := s.SRem([]byte("k"), [][]byte{[]byte("a")})
	if err != nil || n != 1 {
		t.Fatalf("SRem: n=%d err=%v", n, err)
	}
	if s.Exists([]byte("k")) != 0 {
		t.Fatal("expected key deleted")
	}
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("b")}); err != nil {
		t.Fatal(err)
	}
	if s.TTL([]byte("k")) != -1 {
		t.Fatalf("fresh key should have no TTL, got %d", s.TTL([]byte("k")))
	}
}

func TestSRemNilMembersDefensive(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	n, err := s.SRem([]byte("k"), nil)
	if err != nil || n != 0 {
		t.Fatalf("SRem(nil): n=%d err=%v", n, err)
	}
	c, err := s.SCard([]byte("k"))
	if err != nil || c != 1 {
		t.Fatalf("SCard: %d err=%v", c, err)
	}
}

func TestSMembersHappy(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SMembers([]byte("k"))
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, got, [][]byte{[]byte("a"), []byte("b"), []byte("c")})
}

func TestSMembersMissing(t *testing.T) {
	s := store.New()
	got, err := s.SMembers([]byte("missing"))
	if err != nil {
		t.Fatal(err)
	}
	if got == nil {
		t.Fatal("expected non-nil empty slice")
	}
	if len(got) != 0 {
		t.Fatalf("expected empty, got len=%d", len(got))
	}
}

func TestSMembersWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	got, err := s.SMembers([]byte("k"))
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want nil ErrWrongType got err=%v len(got)=%d", err, len(got))
	}
}

func TestSIsMemberHit(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("m")}); err != nil {
		t.Fatal(err)
	}
	ok, err := s.SIsMember([]byte("k"), []byte("m"))
	if err != nil || !ok {
		t.Fatalf("hit: ok=%v err=%v", ok, err)
	}
}

func TestSIsMemberMiss(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("m")}); err != nil {
		t.Fatal(err)
	}
	ok, err := s.SIsMember([]byte("k"), []byte("x"))
	if err != nil || ok {
		t.Fatalf("miss: ok=%v err=%v", ok, err)
	}
}

func TestSIsMemberMissingKey(t *testing.T) {
	s := store.New()
	ok, err := s.SIsMember([]byte("missing"), []byte("m"))
	if err != nil || ok {
		t.Fatalf("missing key: ok=%v err=%v", ok, err)
	}
}

func TestSIsMemberWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	ok, err := s.SIsMember([]byte("k"), []byte("m"))
	if !errors.Is(err, store.ErrWrongType) || ok {
		t.Fatalf("wrong type: ok=%v err=%v", ok, err)
	}
}

func TestSCardHappy(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	n, err := s.SCard([]byte("k"))
	if err != nil || n != 2 {
		t.Fatalf("SCard: %d err=%v", n, err)
	}
}

func TestSCardMissing(t *testing.T) {
	s := store.New()
	n, err := s.SCard([]byte("missing"))
	if err != nil || n != 0 {
		t.Fatalf("SCard: %d err=%v", n, err)
	}
}

func TestSCardWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	n, err := s.SCard([]byte("k"))
	if !errors.Is(err, store.ErrWrongType) || n != 0 {
		t.Fatalf("wrong type: n=%d err=%v", n, err)
	}
}

func TestSUnionSingleKey(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("x"), []byte("y")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SUnion([][]byte{[]byte("a")})
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, got, [][]byte{[]byte("x"), []byte("y")})
}

func TestSInterSingleKey(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("x"), []byte("y")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SInter([][]byte{[]byte("a")})
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, got, [][]byte{[]byte("x"), []byte("y")})
}

func TestSDiffSingleKey(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("x"), []byte("y")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SDiff([][]byte{[]byte("a")})
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, got, [][]byte{[]byte("x"), []byte("y")})
}

func TestSUnionTwoSets(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("1"), []byte("2")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("b"), [][]byte{[]byte("2"), []byte("3")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SUnion([][]byte{[]byte("a"), []byte("b")})
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, got, [][]byte{[]byte("1"), []byte("2"), []byte("3")})
}

func TestSUnionThreeSets(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("x")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("b"), [][]byte{[]byte("y")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("c"), [][]byte{[]byte("z")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SUnion([][]byte{[]byte("a"), []byte("b"), []byte("c")})
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, got, [][]byte{[]byte("x"), []byte("y"), []byte("z")})
}

func TestSUnionAllMissing(t *testing.T) {
	s := store.New()
	got, err := s.SUnion([][]byte{[]byte("u1"), []byte("u2")})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("expected empty union, got %d elems", len(got))
	}
}

func TestSUnionRepeatedKey(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SUnion([][]byte{[]byte("k"), []byte("k")})
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, got, [][]byte{[]byte("a"), []byte("b")})
}

func TestSUnionWrongTypeFirst(t *testing.T) {
	s := store.New()
	s.Set([]byte("bad"), []byte("x"))
	if _, err := s.SAdd([]byte("ok"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SUnion([][]byte{[]byte("bad"), []byte("ok")})
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want ErrWrongType, got err=%v", err)
	}
}

func TestSUnionWrongTypeMiddle(t *testing.T) {
	s := store.New()
	s.Set([]byte("bad"), []byte("x"))
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("1")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("b"), [][]byte{[]byte("2")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SUnion([][]byte{[]byte("a"), []byte("bad"), []byte("b")})
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want ErrWrongType, got err=%v", err)
	}
}

func TestSUnionWrongTypeLast(t *testing.T) {
	s := store.New()
	s.Set([]byte("bad"), []byte("x"))
	if _, err := s.SAdd([]byte("ok"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SUnion([][]byte{[]byte("ok"), []byte("bad")})
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want ErrWrongType, got err=%v", err)
	}
}

func TestSUnionEmptyKeysDefensive(t *testing.T) {
	s := store.New()
	got, err := s.SUnion(nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("SUnion(nil): len=%d err=%v", len(got), err)
	}
	got, err = s.SUnion([][]byte{})
	if err != nil || len(got) != 0 {
		t.Fatalf("SUnion(empty): len=%d err=%v", len(got), err)
	}
}

func TestSInterTwoSets(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("1"), []byte("2"), []byte("3")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("b"), [][]byte{[]byte("2"), []byte("3"), []byte("4")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SInter([][]byte{[]byte("a"), []byte("b")})
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, got, [][]byte{[]byte("2"), []byte("3")})
}

func TestSInterDisjoint(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("1")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("b"), [][]byte{[]byte("2")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SInter([][]byte{[]byte("a"), []byte("b")})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("expected empty intersection, got %d", len(got))
	}
}

func TestSInterMissingFirst(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("b"), [][]byte{[]byte("x")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SInter([][]byte{[]byte("missing"), []byte("b")})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("expected empty, got %d", len(got))
	}
}

func TestSInterMissingMiddle(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("x")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("c"), [][]byte{[]byte("x")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SInter([][]byte{[]byte("a"), []byte("missing"), []byte("c")})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("expected empty, got %d", len(got))
	}
}

func TestSInterRepeatedKey(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SInter([][]byte{[]byte("k"), []byte("k")})
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, got, [][]byte{[]byte("a"), []byte("b")})
}

func TestSInterWrongTypeFirst(t *testing.T) {
	s := store.New()
	s.Set([]byte("bad"), []byte("x"))
	if _, err := s.SAdd([]byte("ok"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SInter([][]byte{[]byte("bad"), []byte("ok")})
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want ErrWrongType, got err=%v", err)
	}
}

func TestSInterWrongTypeMiddle(t *testing.T) {
	s := store.New()
	s.Set([]byte("bad"), []byte("x"))
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("1")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("b"), [][]byte{[]byte("2")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SInter([][]byte{[]byte("a"), []byte("bad"), []byte("b")})
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want ErrWrongType, got err=%v", err)
	}
}

func TestSInterWrongTypeLast(t *testing.T) {
	s := store.New()
	s.Set([]byte("bad"), []byte("x"))
	if _, err := s.SAdd([]byte("ok"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SInter([][]byte{[]byte("ok"), []byte("bad")})
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want ErrWrongType, got err=%v", err)
	}
}

func TestSInterEmptyKeysDefensive(t *testing.T) {
	s := store.New()
	got, err := s.SInter(nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("SInter(nil): len=%d err=%v", len(got), err)
	}
	got, err = s.SInter([][]byte{})
	if err != nil || len(got) != 0 {
		t.Fatalf("SInter(empty): len=%d err=%v", len(got), err)
	}
}

func TestSInterMissingThenWrongType(t *testing.T) {
	s := store.New()
	missing := []byte("missing_set")
	if _, err := s.SAdd([]byte("set_b"), [][]byte{[]byte("x")}); err != nil {
		t.Fatal(err)
	}
	s.Set([]byte("string_key"), []byte("str"))
	got, err := s.SInter([][]byte{missing, []byte("set_b"), []byte("string_key")})
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want ErrWrongType, got err=%v len=%d", err, len(got))
	}
}

func TestSDiffTwoSets(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("1"), []byte("2"), []byte("3")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("b"), [][]byte{[]byte("2"), []byte("4")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SDiff([][]byte{[]byte("a"), []byte("b")})
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, got, [][]byte{[]byte("1"), []byte("3")})
}

func TestSDiffThreeSets(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("1"), []byte("2"), []byte("3"), []byte("4")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("b"), [][]byte{[]byte("2")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("c"), [][]byte{[]byte("3")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SDiff([][]byte{[]byte("a"), []byte("b"), []byte("c")})
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, got, [][]byte{[]byte("1"), []byte("4")})
}

func TestSDiffMissingFirst(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("b"), [][]byte{[]byte("x")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SDiff([][]byte{[]byte("missing"), []byte("b")})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("expected empty diff, got %d", len(got))
	}
}

func TestSDiffMissingSubsequent(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("1"), []byte("2")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SDiff([][]byte{[]byte("a"), []byte("missing")})
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, got, [][]byte{[]byte("1"), []byte("2")})
}

func TestSDiffRepeatedKey(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SDiff([][]byte{[]byte("k"), []byte("k")})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("expected empty diff, got %d", len(got))
	}
}

func TestSDiffWrongTypeFirst(t *testing.T) {
	s := store.New()
	s.Set([]byte("bad"), []byte("x"))
	if _, err := s.SAdd([]byte("ok"), [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SDiff([][]byte{[]byte("bad"), []byte("ok")})
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want ErrWrongType, got err=%v", err)
	}
}

func TestSDiffWrongTypeMiddle(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("1")}); err != nil {
		t.Fatal(err)
	}
	s.Set([]byte("bad"), []byte("x"))
	if _, err := s.SAdd([]byte("b"), [][]byte{[]byte("2")}); err != nil {
		t.Fatal(err)
	}
	got, err := s.SDiff([][]byte{[]byte("a"), []byte("bad"), []byte("b")})
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want ErrWrongType, got err=%v", err)
	}
}

func TestSDiffWrongTypeLast(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("a"), [][]byte{[]byte("1")}); err != nil {
		t.Fatal(err)
	}
	s.Set([]byte("bad"), []byte("x"))
	got, err := s.SDiff([][]byte{[]byte("a"), []byte("bad")})
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want ErrWrongType, got err=%v", err)
	}
}

func TestSDiffEmptyKeysDefensive(t *testing.T) {
	s := store.New()
	got, err := s.SDiff(nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("SDiff(nil): len=%d err=%v", len(got), err)
	}
}

// TestSDiffMissingThenWrongType is a regression guard mirroring
// TestSInterMissingThenWrongType. SDiff has a dedicated branch for the case
// where the first key is missing AND a later key is wrong-type; if a refactor
// drops the post-missing wrong-type sweep, SDiff would silently return [] for
// inputs that should produce ErrWrongType per the spec.
func TestSDiffMissingThenWrongType(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("set_b"), [][]byte{[]byte("x")}); err != nil {
		t.Fatal(err)
	}
	s.Set([]byte("string_key"), []byte("v"))
	got, err := s.SDiff([][]byte{[]byte("missing"), []byte("set_b"), []byte("string_key")})
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want ErrWrongType, got err=%v len=%d", err, len(got))
	}
}

func TestMultiKeyWrongTypeSweep(t *testing.T) {
	type mkCmd func(*store.Store, [][]byte) ([][]byte, error)
	cmds := []struct {
		name string
		fn   mkCmd
	}{
		{"SUnion", func(s *store.Store, keys [][]byte) ([][]byte, error) { return s.SUnion(keys) }},
		{"SInter", func(s *store.Store, keys [][]byte) ([][]byte, error) { return s.SInter(keys) }},
		{"SDiff", func(s *store.Store, keys [][]byte) ([][]byte, error) { return s.SDiff(keys) }},
	}
	for _, tc := range cmds {
		for wrongIdx := 0; wrongIdx < 3; wrongIdx++ {
			name := fmt.Sprintf("%s/wrongAt%d", tc.name, wrongIdx)
			t.Run(name, func(t *testing.T) {
				s := store.New()
				s1, s2, s3 := []byte("s1"), []byte("s2"), []byte("s3")
				deadline := time.Now().Add(10 * time.Minute)
				if _, err := s.SAdd(s1, [][]byte{[]byte("a1"), []byte("a2")}); err != nil {
					t.Fatal(err)
				}
				if _, err := s.SAdd(s2, [][]byte{[]byte("b1")}); err != nil {
					t.Fatal(err)
				}
				if _, err := s.SAdd(s3, [][]byte{[]byte("c1"), []byte("c2"), []byte("c3")}); err != nil {
					t.Fatal(err)
				}
				for _, k := range [][]byte{s1, s2, s3} {
					if !s.SetExpireAt(k, deadline) {
						t.Fatalf("SetExpireAt failed for %q", k)
					}
				}

				want1, err := s.SMembers(s1)
				if err != nil {
					t.Fatal(err)
				}
				want2, err := s.SMembers(s2)
				if err != nil {
					t.Fatal(err)
				}
				want3, err := s.SMembers(s3)
				if err != nil {
					t.Fatal(err)
				}
				ttl1 := s.TTL(s1)
				ttl2 := s.TTL(s2)
				ttl3 := s.TTL(s3)

				targets := [][]byte{s1, s2, s3}
				s.Set(targets[wrongIdx], []byte("not-a-set"))

				keys := [][]byte{s1, s2, s3}
				got, err := tc.fn(s, keys)
				if !errors.Is(err, store.ErrWrongType) || got != nil {
					t.Fatalf("want ErrWrongType, got err=%v len(got)=%d", err, len(got))
				}

				for i, k := range [][]byte{s1, s2, s3} {
					if i == wrongIdx {
						continue
					}
					members, err := s.SMembers(k)
					if err != nil {
						t.Fatalf("SMembers %q: %v", k, err)
					}
					var want [][]byte
					switch i {
					case 0:
						want = want1
					case 1:
						want = want2
					case 2:
						want = want3
					}
					assertByteSetEqual(t, members, want)
					gotTTL := s.TTL(k)
					var wantTTL int64
					switch i {
					case 0:
						wantTTL = ttl1
					case 1:
						wantTTL = ttl2
					case 2:
						wantTTL = ttl3
					}
					if math.Abs(float64(gotTTL-wantTTL)) > 1 {
						t.Fatalf("key %q TTL drift: got=%d want~%d", k, gotTTL, wantTTL)
					}
				}
			})
		}
	}
}

// TestMultiKeyWrongTypeWithLazyExpiredParticipant validates the spec's claim
// that during a multi-key SUNION/SINTER/SDIFF wrong-type rejection, lazy
// expiration of an already-expired-but-still-present participant DOES delete
// that participant (per cross-cutting "lazy TTL precedes type checks").
//
// It uses SetExpiredForTest to inject "expired but still present" state
// directly into the keyspace; the public SetExpireAt API would eagerly delete
// the entry whenever the deadline is non-future, so this scenario can only be
// constructed via the white-box helper.
func TestMultiKeyWrongTypeWithLazyExpiredParticipant(t *testing.T) {
	s := store.New()
	s1 := []byte("s1")
	s2 := []byte("s2")
	s3 := []byte("s3")
	if _, err := s.SAdd(s1, [][]byte{[]byte("x"), []byte("y")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd(s2, [][]byte{[]byte("z")}); err != nil {
		t.Fatal(err)
	}
	store.SetExpiredForTest(s, s2, time.Unix(1, 0))
	// Sanity-check that s2 is still resident as a set entry (just with
	// expiresAt in the past). SetRefForTest acquires the store mutex but does
	// NOT run lazy expiration, so a non-nil reference here proves the fixture
	// produced the "expired but still present" state SUnion's pass-1 scan
	// must clean up.
	if store.SetRefForTest(s, s2) == nil {
		t.Fatalf("fixture broken: expected s2 still resident as set kind before SUnion")
	}
	s.Set(s3, []byte("string"))

	got, err := s.SUnion([][]byte{s1, s2, s3})
	if !errors.Is(err, store.ErrWrongType) || got != nil {
		t.Fatalf("want ErrWrongType, got err=%v", err)
	}
	if s.Exists(s2) != 0 {
		t.Fatal("expected lazy-expired s2 removed during SUnion's pass-1 scan")
	}
	members, err := s.SMembers(s1)
	if err != nil {
		t.Fatal(err)
	}
	assertByteSetEqual(t, members, [][]byte{[]byte("x"), []byte("y")})
}

func TestSetLinearizationInvariant(t *testing.T) {
	seeds := []int64{1, 2, 3}
	for _, seed := range seeds {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			s := store.New()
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

func TestSetExpireConcurrentInvariant(t *testing.T) {
	s := store.New()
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
