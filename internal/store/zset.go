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
//  1. on update: sl.Delete(member, oldScore) BEFORE rewriting scores[member]
//  2. scores[member] = newScore
//  3. sl.Insert(member, newScore)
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
