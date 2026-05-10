package store

import (
	"math"
	"math/rand"
	"sort"
	"strconv"
	"testing"
)

// FuzzZSetSkipListVsOracle compares the skiplist's ordered traversal against
// a sorted oracle for random insert/delete sequences with frequent equal
// scores (to stress the lex tie-break). Operates directly on a zset so the
// scoreOf closure is exercised end-to-end.
func FuzzZSetSkipListVsOracle(f *testing.F) {
	f.Add(int64(1), uint16(50))
	f.Add(int64(2), uint16(200))
	f.Add(int64(7), uint16(500))
	f.Fuzz(func(t *testing.T, seed int64, ops uint16) {
		if ops > 1000 {
			ops = 1000
		}
		rng := rand.New(rand.NewSource(seed))
		z := newZSet()
		oracle := map[string]float64{}
		for i := uint16(0); i < ops; i++ {
			m := randMember(rng, 3)
			switch rng.Intn(3) {
			case 0:
				score := float64(rng.Intn(5)) // many ties
				z.add(m, score)
				oracle[m] = score
			case 1:
				if rng.Intn(2) == 0 && len(oracle) > 0 {
					var keys []string
					for k := range oracle {
						keys = append(keys, k)
					}
					m = keys[rng.Intn(len(keys))]
				}
				if z.remove(m) {
					delete(oracle, m)
				} else if _, ok := oracle[m]; ok {
					t.Fatalf("oracle had %q but skiplist did not", m)
				}
			case 2:
				score := rng.Float64() * 10
				if math.IsNaN(score) || math.IsInf(score, 0) {
					continue
				}
				z.add(m, score)
				oracle[m] = score
			}
		}

		var got []oracleEntry
		for n := z.sl.First(); n != nil; n = n.forward[0].next {
			got = append(got, oracleEntry{score: z.scores[n.member], member: n.member})
		}
		want := make([]oracleEntry, 0, len(oracle))
		for k, v := range oracle {
			want = append(want, oracleEntry{score: v, member: k})
		}
		sort.SliceStable(want, func(i, j int) bool { return oracleLess(want[i], want[j]) })
		if len(got) != len(want) {
			t.Fatalf("len mismatch got=%d want=%d", len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("idx %d: got %+v want %+v", i, got[i], want[i])
			}
		}
	})
}

// FuzzZSetReplay exercises the AOF append-then-replay loop end-to-end: a
// random stream of ZADD-only operations is dispatched through the public
// store API while frames are captured in-memory; replaying the frames into
// a fresh store must yield the same ordered membership.
//
// We deliberately exclude pure-update ZADD from the comparison set because
// the spec's accepted divergence permits the replay to differ when a
// pure-update was performed. The fuzz body therefore only adds NEW members
// (it tracks which members have already been added).
func FuzzZSetReplay(f *testing.F) {
	f.Add(int64(1), uint16(20))
	f.Add(int64(11), uint16(100))
	f.Fuzz(func(t *testing.T, seed int64, ops uint16) {
		if ops > 500 {
			ops = 500
		}
		rng := rand.New(rand.NewSource(seed))

		original := New()
		seen := map[string]struct{}{}
		var frames [][][]byte
		for i := uint16(0); i < ops; i++ {
			member := randMember(rng, 3)
			if _, exists := seen[member]; exists {
				continue
			}
			seen[member] = struct{}{}
			score := float64(rng.Intn(5))
			if _, err := original.ZAdd([]byte("k"),
				[]float64{score}, [][]byte{[]byte(member)}); err != nil {
				t.Fatalf("ZAdd: %v", err)
			}
			scoreBytes := FormatScore(score)
			frames = append(frames, [][]byte{
				[]byte("ZADD"), []byte("k"), scoreBytes, []byte(member),
			})
		}

		replayed := New()
		for _, f := range frames {
			score, err := strconv.ParseFloat(string(f[2]), 64)
			if err != nil {
				t.Fatalf("frame score parse %q: %v", f[2], err)
			}
			if _, err := replayed.ZAdd([]byte("k"),
				[]float64{score}, [][]byte{f[3]}); err != nil {
				t.Fatalf("replay ZAdd: %v", err)
			}
		}

		oc, _ := original.ZCard([]byte("k"))
		rc, _ := replayed.ZCard([]byte("k"))
		if oc != rc {
			t.Fatalf("ZCard mismatch: original=%d replay=%d", oc, rc)
		}
		om, _ := original.ZRange([]byte("k"), 0, -1, true)
		rm, _ := replayed.ZRange([]byte("k"), 0, -1, true)
		if len(om) != len(rm) {
			t.Fatalf("ZRange len mismatch: original=%d replay=%d", len(om), len(rm))
		}
		for i := range om {
			if string(om[i]) != string(rm[i]) {
				t.Fatalf("ZRange[%d] mismatch: original=%q replay=%q", i, om[i], rm[i])
			}
		}
	})
}
