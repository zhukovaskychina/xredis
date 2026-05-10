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

func newFixture() *scoreFixture                          { return &scoreFixture{m: map[string]float64{}} }
func (f *scoreFixture) get(member string) float64        { return f.m[member] }
func (f *scoreFixture) set(member string, score float64) { f.m[member] = score }
func (f *scoreFixture) del(member string)                { delete(f.m, member) }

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
		// INVARIANT: at every level L, the sum of forward[L].span across
		// the entire level-L chain (INCLUDING the trailing node whose
		// forward[L].next is nil — that span represents the distance from
		// the trailing node to the logical end of the list) equals
		// sl.length. This is the standard Pugh-skiplist invariant: spans
		// are measured in level-0 hops.
		for L := 0; L < sl.level; L++ {
			var sum uint32
			x := sl.header
			for {
				sum += x.forward[L].span
				if x.forward[L].next == nil {
					break
				}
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
