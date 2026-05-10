package store_test

import (
	"errors"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"xredis/internal/store"
)

// ---------- ZAdd ----------

func TestZAddSingleAndMulti(t *testing.T) {
	s := store.New()
	added, err := s.ZAdd([]byte("k"), []float64{1.0}, [][]byte{[]byte("a")})
	if err != nil || added != 1 {
		t.Fatalf("ZAdd single = (%d, %v) want (1, nil)", added, err)
	}
	added, err = s.ZAdd([]byte("k"), []float64{2, 3, 4}, [][]byte{[]byte("b"), []byte("c"), []byte("d")})
	if err != nil || added != 3 {
		t.Fatalf("ZAdd multi = (%d, %v) want (3, nil)", added, err)
	}
	if card, _ := s.ZCard([]byte("k")); card != 4 {
		t.Fatalf("ZCard = %d want 4", card)
	}
}

func TestZAddNanRejected(t *testing.T) {
	s := store.New()
	_, err := s.ZAdd([]byte("k"), []float64{math.NaN()}, [][]byte{[]byte("m")})
	if !errors.Is(err, store.ErrInvalidScore) {
		t.Fatalf("ZAdd NaN err=%v want ErrInvalidScore", err)
	}
	if card, _ := s.ZCard([]byte("k")); card != 0 {
		t.Fatalf("ZCard after NaN = %d want 0 (no state)", card)
	}
}

func TestZAddPositiveInfRejected(t *testing.T) {
	s := store.New()
	_, err := s.ZAdd([]byte("k"), []float64{math.Inf(+1)}, [][]byte{[]byte("m")})
	if !errors.Is(err, store.ErrInvalidScore) {
		t.Fatalf("ZAdd +Inf err=%v want ErrInvalidScore", err)
	}
	if card, _ := s.ZCard([]byte("k")); card != 0 {
		t.Fatalf("ZCard after +Inf = %d want 0", card)
	}
}

func TestZAddNegativeInfRejected(t *testing.T) {
	s := store.New()
	_, err := s.ZAdd([]byte("k"), []float64{math.Inf(-1)}, [][]byte{[]byte("m")})
	if !errors.Is(err, store.ErrInvalidScore) {
		t.Fatalf("ZAdd -Inf err=%v want ErrInvalidScore", err)
	}
}

func TestZAddPureUpdateReturnsZero(t *testing.T) {
	s := store.New()
	if _, err := s.ZAdd([]byte("k"), []float64{1, 2}, [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	added, err := s.ZAdd([]byte("k"), []float64{5, 6}, [][]byte{[]byte("a"), []byte("b")})
	if err != nil || added != 0 {
		t.Fatalf("ZAdd pure update = (%d,%v) want (0,nil)", added, err)
	}
	score, _, _ := s.ZScore([]byte("k"), []byte("a"))
	if score != 5 {
		t.Fatalf("ZScore(a) after update = %v want 5", score)
	}
}

func TestZAddWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("hello"))
	_, err := s.ZAdd([]byte("k"), []float64{1}, [][]byte{[]byte("m")})
	if !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("ZAdd on string err=%v want ErrWrongType", err)
	}
	got, _, _ := s.Get([]byte("k"))
	if string(got) != "hello" {
		t.Fatalf("string clobbered: %q", got)
	}
}

func TestZAddPreservesTTL(t *testing.T) {
	s := store.New()
	if _, err := s.ZAdd([]byte("k"), []float64{1}, [][]byte{[]byte("m")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	s.SetExpireAt([]byte("k"), time.Now().Add(60*time.Second))
	if _, err := s.ZAdd([]byte("k"), []float64{2}, [][]byte{[]byte("m2")}); err != nil {
		t.Fatalf("ZAdd: %v", err)
	}
	if ttl := s.TTL([]byte("k")); ttl <= 0 || ttl > 60 {
		t.Fatalf("TTL after ZAdd = %d want (0,60]", ttl)
	}
}

func TestZAddDefensiveEmpty(t *testing.T) {
	s := store.New()
	if added, err := s.ZAdd([]byte("k"), nil, nil); err == nil || added != 0 {
		t.Fatalf("ZAdd nil = (%d,%v) want (0, ErrInvalidArgs)", added, err)
	}
	if added, err := s.ZAdd([]byte("k"), []float64{1}, [][]byte{}); err == nil || added != 0 {
		t.Fatalf("ZAdd empty members = (%d,%v) want (0, ErrInvalidArgs)", added, err)
	}
	if added, err := s.ZAdd([]byte("k"), []float64{1, 2}, [][]byte{[]byte("a")}); err == nil || added != 0 {
		t.Fatalf("ZAdd mismatched = (%d,%v) want (0, ErrInvalidArgs)", added, err)
	}
}

// ---------- ZRem ----------

func TestZRem(t *testing.T) {
	s := store.New()
	if _, err := s.ZAdd([]byte("k"), []float64{1, 2, 3}, [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	removed, err := s.ZRem([]byte("k"), [][]byte{[]byte("a"), []byte("missing"), []byte("b")})
	if err != nil || removed != 2 {
		t.Fatalf("ZRem = (%d,%v) want (2,nil)", removed, err)
	}
	if card, _ := s.ZCard([]byte("k")); card != 1 {
		t.Fatalf("ZCard = %d want 1", card)
	}

	// Missing key.
	if removed, err := s.ZRem([]byte("missing-key"), [][]byte{[]byte("a")}); err != nil || removed != 0 {
		t.Fatalf("ZRem missing = (%d,%v) want (0,nil)", removed, err)
	}
	// Wrong type.
	s.Set([]byte("str"), []byte("x"))
	if _, err := s.ZRem([]byte("str"), [][]byte{[]byte("a")}); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("ZRem on string err=%v want ErrWrongType", err)
	}
	// Empty deletion drops the key.
	if _, err := s.ZRem([]byte("k"), [][]byte{[]byte("c")}); err != nil {
		t.Fatalf("ZRem c: %v", err)
	}
	if card, _ := s.ZCard([]byte("k")); card != 0 {
		t.Fatalf("ZCard final = %d want 0", card)
	}
}

func TestZRemPreservesTTL(t *testing.T) {
	s := store.New()
	if _, err := s.ZAdd([]byte("k"), []float64{1, 2}, [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	s.SetExpireAt([]byte("k"), time.Now().Add(60*time.Second))
	if _, err := s.ZRem([]byte("k"), [][]byte{[]byte("a")}); err != nil {
		t.Fatalf("ZRem: %v", err)
	}
	if ttl := s.TTL([]byte("k")); ttl <= 0 || ttl > 60 {
		t.Fatalf("TTL after ZRem = %d want (0,60]", ttl)
	}
}

// ---------- ZScore ----------

func TestZScore(t *testing.T) {
	s := store.New()
	if _, err := s.ZAdd([]byte("k"), []float64{3.14}, [][]byte{[]byte("m")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	score, ok, err := s.ZScore([]byte("k"), []byte("m"))
	if err != nil || !ok || score != 3.14 {
		t.Fatalf("ZScore hit = (%v,%v,%v) want (3.14,true,nil)", score, ok, err)
	}
	if _, ok, _ := s.ZScore([]byte("k"), []byte("missing")); ok {
		t.Fatal("ZScore missing member ok=true want false")
	}
	if _, ok, _ := s.ZScore([]byte("missing-key"), []byte("m")); ok {
		t.Fatal("ZScore missing key ok=true want false")
	}
	s.Set([]byte("str"), []byte("x"))
	if _, _, err := s.ZScore([]byte("str"), []byte("m")); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("ZScore on string err=%v want ErrWrongType", err)
	}
	// ±Inf sanity: ZAdd rejects Inf, ZScore returns (0,false,nil).
	if _, ok, _ := s.ZScore([]byte("inf-key"), []byte("m")); ok {
		t.Fatal("ZScore inf-not-stored ok=true")
	}
}

// ---------- ZIncrBy ----------

func TestZIncrBy(t *testing.T) {
	s := store.New()
	// Create on miss.
	score, err := s.ZIncrBy([]byte("k"), 2.5, []byte("m"))
	if err != nil || score != 2.5 {
		t.Fatalf("ZIncrBy create = (%v,%v) want (2.5,nil)", score, err)
	}
	// Accumulate.
	for i := 0; i < 3; i++ {
		s.ZIncrBy([]byte("k"), 1.5, []byte("m"))
	}
	score, _, _ = s.ZScore([]byte("k"), []byte("m"))
	if score != 7.0 {
		t.Fatalf("ZScore after accumulate = %v want 7.0", score)
	}
	// delta == 0 is a no-op for the score but still succeeds.
	if score, err := s.ZIncrBy([]byte("k"), 0, []byte("m")); err != nil || score != 7.0 {
		t.Fatalf("ZIncrBy 0 = (%v,%v) want (7.0,nil)", score, err)
	}
	// NaN rejected.
	if _, err := s.ZIncrBy([]byte("k"), math.NaN(), []byte("m")); !errors.Is(err, store.ErrInvalidScore) {
		t.Fatalf("ZIncrBy NaN err=%v want ErrInvalidScore", err)
	}
	// Wrong type.
	s.Set([]byte("str"), []byte("x"))
	if _, err := s.ZIncrBy([]byte("str"), 1, []byte("m")); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("ZIncrBy on string err=%v want ErrWrongType", err)
	}
	// TTL preserved.
	s.SetExpireAt([]byte("k"), time.Now().Add(60*time.Second))
	if _, err := s.ZIncrBy([]byte("k"), 1, []byte("m")); err != nil {
		t.Fatalf("ZIncrBy: %v", err)
	}
	if ttl := s.TTL([]byte("k")); ttl <= 0 || ttl > 60 {
		t.Fatalf("TTL after ZIncrBy = %d want (0,60]", ttl)
	}
}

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
		t.Fatalf("post-overflow ZScore=(%v,%v) want (MaxFloat64,true)", score, ok)
	}
}

func TestZIncrByOverflowOnNewMemberRejectedNoStateChange(t *testing.T) {
	s := store.New()
	if _, err := s.ZAdd([]byte("k"), []float64{1.0}, [][]byte{[]byte("m1")}); err != nil {
		t.Fatalf("ZAdd setup: %v", err)
	}
	_, err := s.ZIncrBy([]byte("k"), math.Inf(+1), []byte("newm"))
	if !errors.Is(err, store.ErrInvalidScore) {
		t.Fatalf("ZIncrBy err=%v want ErrInvalidScore", err)
	}
	if card, _ := s.ZCard([]byte("k")); card != 1 {
		t.Fatalf("post-rejection ZCard=%d want 1 (new member must not be created)", card)
	}
	if _, ok, _ := s.ZScore([]byte("k"), []byte("newm")); ok {
		t.Fatal("ZScore(newm) ok=true — new member leaked into zset despite rejection")
	}
}

// ---------- ZCard ----------

func TestZCard(t *testing.T) {
	s := store.New()
	if c, _ := s.ZCard([]byte("missing")); c != 0 {
		t.Fatalf("ZCard missing = %d want 0", c)
	}
	if _, err := s.ZAdd([]byte("k"), []float64{1, 2, 3}, [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if c, _ := s.ZCard([]byte("k")); c != 3 {
		t.Fatalf("ZCard = %d want 3", c)
	}
	s.Set([]byte("str"), []byte("x"))
	if _, err := s.ZCard([]byte("str")); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("ZCard on string err=%v want ErrWrongType", err)
	}
}

// ---------- ZRange / ZRevRange ----------

func TestZRange(t *testing.T) {
	s := store.New()
	if _, err := s.ZAdd([]byte("k"), []float64{3, 1, 2, 4, 5}, [][]byte{[]byte("c"), []byte("a"), []byte("b"), []byte("d"), []byte("e")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	cases := []struct {
		name       string
		start, end int
		withScores bool
		want       []string
	}{
		{"all", 0, -1, false, []string{"a", "b", "c", "d", "e"}},
		{"first-two", 0, 1, false, []string{"a", "b"}},
		{"last-two", -2, -1, false, []string{"d", "e"}},
		{"out-of-range-clipped", -100, 100, false, []string{"a", "b", "c", "d", "e"}},
		{"empty-window", 3, 1, false, []string{}},
		{"with-scores", 0, 2, true, []string{"a", "1", "b", "2", "c", "3"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := s.ZRange([]byte("k"), c.start, c.end, c.withScores)
			if err != nil {
				t.Fatalf("ZRange err=%v", err)
			}
			if len(got) != len(c.want) {
				t.Fatalf("ZRange len=%d want %d (got=%v)", len(got), len(c.want), bytesToStrings(got))
			}
			for i, w := range c.want {
				if string(got[i]) != w {
					t.Fatalf("ZRange[%d] = %q want %q", i, got[i], w)
				}
			}
		})
	}

	// Wrong type.
	s.Set([]byte("str"), []byte("x"))
	if _, err := s.ZRange([]byte("str"), 0, -1, false); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("ZRange on string err=%v want ErrWrongType", err)
	}
	// Missing key returns empty.
	if got, err := s.ZRange([]byte("missing"), 0, -1, false); err != nil || len(got) != 0 {
		t.Fatalf("ZRange missing = (%v,%v) want ([],nil)", got, err)
	}
}

func TestZRevRange(t *testing.T) {
	s := store.New()
	s.ZAdd([]byte("k"), []float64{1, 2, 3, 4, 5}, [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d"), []byte("e")})
	got, err := s.ZRevRange([]byte("k"), 0, -1, false)
	if err != nil {
		t.Fatalf("ZRevRange err=%v", err)
	}
	want := []string{"e", "d", "c", "b", "a"}
	if len(got) != len(want) {
		t.Fatalf("len=%d want %d", len(got), len(want))
	}
	for i, w := range want {
		if string(got[i]) != w {
			t.Fatalf("[%d] = %q want %q", i, got[i], w)
		}
	}
	// With scores.
	got, _ = s.ZRevRange([]byte("k"), 0, 1, true)
	wantWithScores := []string{"e", "5", "d", "4"}
	for i, w := range wantWithScores {
		if string(got[i]) != w {
			t.Fatalf("withscores[%d] = %q want %q", i, got[i], w)
		}
	}
}

// ---------- ZRangeByScore ----------

func TestZRangeByScore(t *testing.T) {
	s := store.New()
	s.ZAdd([]byte("k"), []float64{1, 2, 3, 4, 5}, [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d"), []byte("e")})
	cases := []struct {
		name string
		min  store.ScoreBound
		max  store.ScoreBound
		want []string
	}{
		{"inclusive both", store.ScoreBound{Value: 2, Exclusive: false}, store.ScoreBound{Value: 4, Exclusive: false}, []string{"b", "c", "d"}},
		{"exclusive min", store.ScoreBound{Value: 2, Exclusive: true}, store.ScoreBound{Value: 4, Exclusive: false}, []string{"c", "d"}},
		{"exclusive max", store.ScoreBound{Value: 2, Exclusive: false}, store.ScoreBound{Value: 4, Exclusive: true}, []string{"b", "c"}},
		{"both exclusive", store.ScoreBound{Value: 2, Exclusive: true}, store.ScoreBound{Value: 4, Exclusive: true}, []string{"c"}},
		{"-inf +inf", store.ScoreBound{Value: math.Inf(-1)}, store.ScoreBound{Value: math.Inf(+1)}, []string{"a", "b", "c", "d", "e"}},
		{"empty", store.ScoreBound{Value: 10}, store.ScoreBound{Value: 20}, []string{}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := s.ZRangeByScore([]byte("k"), c.min, c.max, false)
			if err != nil {
				t.Fatalf("err=%v", err)
			}
			if len(got) != len(c.want) {
				t.Fatalf("len=%d want %d (got=%v)", len(got), len(c.want), bytesToStrings(got))
			}
			for i, w := range c.want {
				if string(got[i]) != w {
					t.Fatalf("[%d] = %q want %q", i, got[i], w)
				}
			}
		})
	}
}

// ---------- ZRank ----------

func TestZRank(t *testing.T) {
	s := store.New()
	s.ZAdd([]byte("k"), []float64{1, 2, 3}, [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	r, ok, err := s.ZRank([]byte("k"), []byte("b"))
	if err != nil || !ok || r != 1 {
		t.Fatalf("ZRank(b) = (%d,%v,%v) want (1,true,nil)", r, ok, err)
	}
	if _, ok, _ := s.ZRank([]byte("k"), []byte("missing")); ok {
		t.Fatal("ZRank missing ok=true want false")
	}
}

// ---------- ZPopMin / ZPopMax ----------

func TestZPopMin(t *testing.T) {
	s := store.New()
	s.ZAdd([]byte("k"), []float64{1, 2, 3}, [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	out, err := s.ZPopMin([]byte("k"), 1)
	if err != nil || len(out) != 2 || string(out[0]) != "a" || string(out[1]) != "1" {
		t.Fatalf("ZPopMin 1 = %v err=%v want [a 1]", bytesToStrings(out), err)
	}
	// count > cardinality.
	out, _ = s.ZPopMin([]byte("k"), 100)
	if len(out) != 4 || string(out[0]) != "b" || string(out[2]) != "c" {
		t.Fatalf("ZPopMin all = %v want [b 2 c 3]", bytesToStrings(out))
	}
	if card, _ := s.ZCard([]byte("k")); card != 0 {
		t.Fatalf("ZCard after drain = %d want 0", card)
	}
	// Missing key.
	if out, err := s.ZPopMin([]byte("k"), 1); err != nil || out != nil {
		t.Fatalf("ZPopMin empty key = (%v,%v) want (nil,nil)", out, err)
	}
}

func TestZPopMax(t *testing.T) {
	s := store.New()
	s.ZAdd([]byte("k"), []float64{1, 2, 3}, [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	out, err := s.ZPopMax([]byte("k"), 2)
	if err != nil || len(out) != 4 || string(out[0]) != "c" || string(out[2]) != "b" {
		t.Fatalf("ZPopMax 2 = %v err=%v want [c 3 b 2]", bytesToStrings(out), err)
	}
}

func TestZPopMinNonPositiveCountUnchanged(t *testing.T) {
	s := store.New()
	if _, err := s.ZAdd([]byte("k"), []float64{1, 2, 3}, [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	for _, count := range []int{0, -1, -100} {
		out, err := s.ZPopMin([]byte("k"), count)
		if err != nil || out != nil {
			t.Fatalf("ZPopMin count=%d = (%v,%v) want (nil,nil)", count, out, err)
		}
		if card, _ := s.ZCard([]byte("k")); card != 3 {
			t.Fatalf("ZCard after count=%d = %d want 3", count, card)
		}
	}
}

func TestZPopMinPreservesTTL(t *testing.T) {
	s := store.New()
	s.ZAdd([]byte("k"), []float64{1, 2}, [][]byte{[]byte("a"), []byte("b")})
	s.SetExpireAt([]byte("k"), time.Now().Add(60*time.Second))
	if _, err := s.ZPopMin([]byte("k"), 1); err != nil {
		t.Fatalf("ZPopMin: %v", err)
	}
	if ttl := s.TTL([]byte("k")); ttl <= 0 || ttl > 60 {
		t.Fatalf("TTL after ZPopMin = %d want (0,60]", ttl)
	}
}

// ---------- Tie-break tests ----------

func TestZSetTieBreakLexOrder(t *testing.T) {
	s := store.New()
	s.ZAdd([]byte("k"), []float64{5, 5, 5}, [][]byte{[]byte("delta"), []byte("alpha"), []byte("charlie")})
	got, _ := s.ZRange([]byte("k"), 0, -1, false)
	want := []string{"alpha", "charlie", "delta"}
	for i, w := range want {
		if string(got[i]) != w {
			t.Fatalf("[%d] = %q want %q", i, got[i], w)
		}
	}
}

func TestZSetTieBreakBinarySafe(t *testing.T) {
	s := store.New()
	s.ZAdd([]byte("k"), []float64{1, 1, 1}, [][]byte{
		[]byte("a\x00b"),
		[]byte("a"),
		[]byte("a\x00a"),
	})
	got, _ := s.ZRange([]byte("k"), 0, -1, false)
	// bytes.Compare orders: "a" < "a\x00a" < "a\x00b" (NUL is 0x00, lower than any printable)
	want := []string{"a", "a\x00a", "a\x00b"}
	for i, w := range want {
		if string(got[i]) != w {
			t.Fatalf("[%d] = %q want %q", i, got[i], w)
		}
	}
}

func TestZSetTieBreakZRankUnderTies(t *testing.T) {
	s := store.New()
	s.ZAdd([]byte("k"), []float64{5, 5, 5, 5}, [][]byte{[]byte("d"), []byte("a"), []byte("b"), []byte("c")})
	for i, m := range []string{"a", "b", "c", "d"} {
		r, ok, _ := s.ZRank([]byte("k"), []byte(m))
		if !ok || r != i {
			t.Fatalf("ZRank(%q) = (%d,%v) want (%d,true)", m, r, ok, i)
		}
	}
}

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
		if err != nil || len(out) != 2 {
			t.Fatalf("ZPopMin: out=%v err=%v", out, err)
		}
		if string(out[0]) != want || string(out[1]) != "5" {
			t.Fatalf("ZPopMin = (%q,%q) want (%q,5)", out[0], out[1], want)
		}
	}
}

func TestZSetTieBreakZPopMaxAllEqualScores(t *testing.T) {
	s := store.New()
	members := [][]byte{[]byte("delta"), []byte("alpha"), []byte("charlie"), []byte("bravo"), []byte("echo")}
	scores := []float64{5, 5, 5, 5, 5}
	if _, err := s.ZAdd([]byte("k"), scores, members); err != nil {
		t.Fatalf("ZAdd: %v", err)
	}
	expected := []string{"echo", "delta", "charlie", "bravo", "alpha"}
	for _, want := range expected {
		out, _ := s.ZPopMax([]byte("k"), 1)
		if len(out) != 2 || string(out[0]) != want {
			t.Fatalf("ZPopMax = %v want %q", bytesToStrings(out), want)
		}
	}
}

// ---------- Concurrency ----------

func TestZSetLinearizationInvariant(t *testing.T) {
	for _, seed := range []int64{1, 2, 3} {
		t.Run("", func(t *testing.T) {
			s := store.New()
			const goroutines = 8
			const opsPerGoroutine = 200
			var wg sync.WaitGroup
			memberCount := int32(20)
			counter := int32(0)
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					rng := atomic.AddInt32(&counter, 1) + int32(seed)
					_ = rng
					for op := 0; op < opsPerGoroutine; op++ {
						mIdx := (g*opsPerGoroutine + op) % int(memberCount)
						m := []byte{byte('a' + mIdx)}
						switch (g*opsPerGoroutine + op) % 5 {
						case 0:
							s.ZAdd([]byte("k"), []float64{float64(g)}, [][]byte{m})
						case 1:
							s.ZIncrBy([]byte("k"), 1, m)
						case 2:
							s.ZScore([]byte("k"), m)
						case 3:
							s.ZRange([]byte("k"), 0, -1, false)
						case 4:
							s.ZRem([]byte("k"), [][]byte{m})
						}
					}
				}(g)
			}
			wg.Wait()

			// Final invariant: ZCard == len(ZRange 0 -1) && every returned
			// member has a matching ZScore.
			card, _ := s.ZCard([]byte("k"))
			members, _ := s.ZRange([]byte("k"), 0, -1, false)
			if card != len(members) {
				t.Fatalf("ZCard=%d but ZRange returned %d members", card, len(members))
			}
			for _, m := range members {
				_, ok, err := s.ZScore([]byte("k"), m)
				if err != nil || !ok {
					t.Fatalf("member %q in ZRange but ZScore returned (%v,%v)", m, ok, err)
				}
			}
		})
	}
}

func TestZSetExpireConcurrentInvariant(t *testing.T) {
	for trial := 0; trial < 5; trial++ {
		s := store.New()
		const iterations = 500
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				s.ZAdd([]byte("k"), []float64{1}, [][]byte{[]byte("m")})
				s.ZRem([]byte("k"), [][]byte{[]byte("m")})
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				s.SetExpireAt([]byte("k"), time.Now().Add(60*time.Second))
			}
		}()
		wg.Wait()
		// Final: either key absent (ZCard==0, TTL==-2) OR present with single member m@1.
		card, err := s.ZCard([]byte("k"))
		if err != nil {
			t.Fatalf("ZCard: %v", err)
		}
		ttl := s.TTL([]byte("k"))
		switch card {
		case 0:
			if ttl != -2 {
				t.Fatalf("card=0 but ttl=%d want -2", ttl)
			}
		case 1:
			score, ok, _ := s.ZScore([]byte("k"), []byte("m"))
			if !ok || score != 1 {
				t.Fatalf("card=1 but ZScore=(%v,%v) want (1,true)", score, ok)
			}
			if ttl < -1 || ttl > 60 {
				t.Fatalf("card=1 but ttl=%d out of [-1,60]", ttl)
			}
		default:
			t.Fatalf("unexpected card=%d", card)
		}
	}
}

// ---------- helpers ----------

func bytesToStrings(b [][]byte) []string {
	out := make([]string, len(b))
	for i, x := range b {
		out[i] = string(x)
	}
	return out
}

// _ used to keep imports honest if any sort-based future tests need it.
var _ = sort.Sort
