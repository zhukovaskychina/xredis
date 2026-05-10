package store

import (
	"math"
	"time"
)

// validScore reports whether f is a finite real number (no NaN, no ±Inf).
// Frozen by the spec; rejected at every API entry point and at every
// computed-result check point.
func validScore(f float64) bool {
	return !math.IsNaN(f) && !math.IsInf(f, 0)
}

// ZAdd inserts or updates members. Returns the count of NEWLY ADDED members
// (members not previously present). Pure score updates do not contribute.
// Defensive: empty members or mismatched lengths return ErrInvalidArgs.
// Any invalid score (NaN / ±Inf) causes (0, ErrInvalidScore) and ZERO state
// changes.
func (s *Store) ZAdd(key []byte, scores []float64, members [][]byte) (int, error) {
	if len(members) == 0 || len(scores) != len(members) {
		return 0, ErrInvalidArgs
	}
	for _, sc := range scores {
		if !validScore(sc) {
			return 0, ErrInvalidScore
		}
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
	if exists && v.kind != kindZSet {
		return 0, ErrWrongType
	}
	if !exists {
		v = value{kind: kindZSet, zset: newZSet()}
	} else if v.zset == nil {
		v.zset = newZSet()
	}

	z := v.zset
	added := 0
	for i, m := range members {
		if z.add(string(m), scores[i]) {
			added++
		}
	}

	s.data[mapKey] = v
	return added, nil
}

// ZRem deletes members. Returns the count actually removed. If the zset
// becomes empty, the key is removed. Missing key returns (0, nil).
func (s *Store) ZRem(key []byte, members [][]byte) (int, error) {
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
	if v.kind != kindZSet {
		return 0, ErrWrongType
	}
	if v.zset == nil {
		delete(s.data, mapKey)
		return 0, nil
	}
	if len(members) == 0 {
		return 0, nil
	}

	removed := 0
	for _, m := range members {
		if v.zset.remove(string(m)) {
			removed++
		}
	}
	if v.zset.length() == 0 {
		delete(s.data, mapKey)
	} else {
		s.data[mapKey] = v
	}
	return removed, nil
}

// ZScore returns the score for member.
//
//	(score, true,  nil)         on hit
//	(0,     false, nil)         on missing key OR missing member
//	(0,     false, ErrWrongType) on type mismatch
func (s *Store) ZScore(key []byte, member []byte) (float64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mapKey := string(key)
	v, ok := s.data[mapKey]
	if !ok {
		return 0, false, nil
	}
	if v.expired(time.Now()) {
		delete(s.data, mapKey)
		return 0, false, nil
	}
	if v.kind != kindZSet {
		return 0, false, ErrWrongType
	}
	if v.zset == nil {
		return 0, false, nil
	}
	score, ok := v.zset.scores[string(member)]
	if !ok {
		return 0, false, nil
	}
	return score, true, nil
}

// ZCard returns the cardinality. 0 for missing key.
func (s *Store) ZCard(key []byte) (int, error) {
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
	if v.kind != kindZSet {
		return 0, ErrWrongType
	}
	if v.zset == nil {
		return 0, nil
	}
	return v.zset.length(), nil
}

// ZIncrBy adds delta to the score of member, creating the zset/member as
// needed. Returns the new score. NaN delta is rejected. If the resulting
// score is non-finite, returns (0, ErrInvalidScore) AND the prior state is
// untouched. Preserves TTL on existing keys.
func (s *Store) ZIncrBy(key []byte, delta float64, member []byte) (float64, error) {
	if math.IsNaN(delta) {
		return 0, ErrInvalidScore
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
	if exists && v.kind != kindZSet {
		return 0, ErrWrongType
	}
	if !exists {
		v = value{kind: kindZSet, zset: newZSet()}
	} else if v.zset == nil {
		v.zset = newZSet()
	}

	mk := string(member)
	oldScore, hadMember := v.zset.scores[mk]
	var newScore float64
	if hadMember {
		newScore = oldScore + delta
	} else {
		newScore = delta
	}
	if !validScore(newScore) {
		// Defensive: do not commit any state change. v.zset.add was NOT
		// called, so neither scores nor the skiplist were touched. If
		// exists==false we constructed a fresh empty v but never wrote
		// it back to s.data — it is naturally garbage-collected.
		return 0, ErrInvalidScore
	}

	v.zset.add(mk, newScore)
	s.data[mapKey] = v
	return newScore, nil
}

// clipIndex normalizes a possibly-negative index against length and clips to
// [0, length-1]. Result indices may satisfy stop < start, in which case the
// caller should return an empty slice.
func clipIndex(start, stop, length int) (int, int) {
	if start < 0 {
		start += length
	}
	if stop < 0 {
		stop += length
	}
	if start < 0 {
		start = 0
	}
	if stop >= length {
		stop = length - 1
	}
	return start, stop
}

func scoreFactor(withScores bool) int {
	if withScores {
		return 2
	}
	return 1
}

// ZRange returns members in [start, stop] index order. WithScores interleaves
// member,score-bytes (formatted via FormatScore).
func (s *Store) ZRange(key []byte, start, stop int, withScores bool) ([][]byte, error) {
	return s.zrangeImpl(key, start, stop, withScores, false)
}

// ZRevRange returns members in reversed index order.
func (s *Store) ZRevRange(key []byte, start, stop int, withScores bool) ([][]byte, error) {
	return s.zrangeImpl(key, start, stop, withScores, true)
}

func (s *Store) zrangeImpl(key []byte, start, stop int, withScores, reverse bool) ([][]byte, error) {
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
	if v.kind != kindZSet {
		return nil, ErrWrongType
	}
	if v.zset == nil {
		return [][]byte{}, nil
	}
	length := v.zset.length()
	s2, e2 := clipIndex(start, stop, length)
	if s2 > e2 || length == 0 {
		return [][]byte{}, nil
	}

	out := make([][]byte, 0, (e2-s2+1)*scoreFactor(withScores))
	if !reverse {
		n := v.zset.sl.AtRank(s2)
		for i := s2; i <= e2 && n != nil; i++ {
			out = append(out, []byte(n.member))
			if withScores {
				out = append(out, FormatScore(v.zset.scores[n.member]))
			}
			n = n.forward[0].next
		}
		return out, nil
	}
	// Reverse traversal: ZREVRANGE indices count from the largest score.
	// start=0 means the largest element.
	n := v.zset.sl.AtRank(length - 1 - s2)
	for i := s2; i <= e2 && n != nil; i++ {
		out = append(out, []byte(n.member))
		if withScores {
			out = append(out, FormatScore(v.zset.scores[n.member]))
		}
		n = n.backward
	}
	return out, nil
}

// ZRank returns the 0-based rank of member.
//
//	(rank, true,  nil)         on hit
//	(0,    false, nil)         on missing key OR missing member
//	(0,    false, ErrWrongType) on type mismatch
func (s *Store) ZRank(key []byte, member []byte) (int, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mapKey := string(key)
	v, ok := s.data[mapKey]
	if !ok {
		return 0, false, nil
	}
	if v.expired(time.Now()) {
		delete(s.data, mapKey)
		return 0, false, nil
	}
	if v.kind != kindZSet {
		return 0, false, ErrWrongType
	}
	if v.zset == nil {
		return 0, false, nil
	}
	if _, ok := v.zset.scores[string(member)]; !ok {
		return 0, false, nil
	}
	return v.zset.sl.RankOf(string(member)), true, nil
}

// ScoreBound represents a parsed min/max bound for ZRangeByScore.
type ScoreBound struct {
	Value     float64
	Exclusive bool
}

// ZRangeByScore returns members whose score is in [min, max] (or open as
// indicated). Empty key returns empty slice; wrong-type returns ErrWrongType.
func (s *Store) ZRangeByScore(key []byte, min, max ScoreBound, withScores bool) ([][]byte, error) {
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
	if v.kind != kindZSet {
		return nil, ErrWrongType
	}
	if v.zset == nil {
		return [][]byte{}, nil
	}

	n := v.zset.sl.FirstInScoreRange(min.Value, min.Exclusive)
	out := make([][]byte, 0)
	for n != nil {
		if !v.zset.sl.nodeWithinMax(n, max.Value, max.Exclusive) {
			break
		}
		out = append(out, []byte(n.member))
		if withScores {
			out = append(out, FormatScore(v.zset.scores[n.member]))
		}
		n = n.forward[0].next
	}
	return out, nil
}

// ZPopMin removes and returns up to `count` smallest (member, score) pairs.
// count <= 0 returns (nil, nil) without modifying the keyspace.
func (s *Store) ZPopMin(key []byte, count int) ([][]byte, error) {
	return s.zpopImpl(key, count, false)
}

// ZPopMax is ZPopMin from the largest end.
func (s *Store) ZPopMax(key []byte, count int) ([][]byte, error) {
	return s.zpopImpl(key, count, true)
}

func (s *Store) zpopImpl(key []byte, count int, fromMax bool) ([][]byte, error) {
	if count <= 0 {
		return nil, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensureData()

	mapKey := string(key)
	v, ok := s.data[mapKey]
	if !ok {
		return nil, nil
	}
	if v.expired(time.Now()) {
		delete(s.data, mapKey)
		return nil, nil
	}
	if v.kind != kindZSet {
		return nil, ErrWrongType
	}
	if v.zset == nil || v.zset.length() == 0 {
		delete(s.data, mapKey)
		return nil, nil
	}

	pop := count
	if pop > v.zset.length() {
		pop = v.zset.length()
	}
	out := make([][]byte, 0, pop*2)
	for i := 0; i < pop; i++ {
		var n *skipNode
		if fromMax {
			n = v.zset.sl.Last()
		} else {
			n = v.zset.sl.First()
		}
		if n == nil {
			break
		}
		member := n.member
		score := v.zset.scores[member]
		out = append(out, []byte(member), FormatScore(score))
		// remove() sequences Delete-then-delete-from-scores so the skiplist's
		// scoreOf still returns `score` during Delete's positional comparison.
		v.zset.remove(member)
	}
	if v.zset.length() == 0 {
		delete(s.data, mapKey)
	} else {
		s.data[mapKey] = v
	}
	return out, nil
}
