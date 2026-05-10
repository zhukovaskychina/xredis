package store

import (
	"math/rand"
	"time"
)

const (
	skipListMaxLevel  = 32
	skipListBranching = 0.25
)

// nodeLink is one level of forward pointer + span (number of nodes skipped
// to the next at this level). Span is required for O(log N) ZRANK.
type nodeLink struct {
	next *skipNode
	span uint32
}

// skipNode stores ONLY the member identity. Per spec §"Internal data
// structure", scores live solely in zset.scores; comparisons fetch them
// via skipList.scoreOf(member).
type skipNode struct {
	member   string
	backward *skipNode
	forward  []nodeLink
}

// skipList is a Pugh skiplist ordered by (score asc, member-bytes-lex asc),
// where score is resolved per-comparison through scoreOf. The header node's
// member is "" and is excluded from comparisons (callers always step PAST
// the header before reading).
type skipList struct {
	header  *skipNode
	tail    *skipNode
	length  uint32
	level   int
	rng     *rand.Rand
	scoreOf func(member string) float64
}

func newSkipList(scoreOf func(string) float64) *skipList {
	return newSkipListWithRand(scoreOf, rand.New(rand.NewSource(time.Now().UnixNano())))
}

// newSkipListWithRand is package-private and accepts a caller-owned *rand.Rand.
// Production callers go through newSkipList; the seeded test constructor lives
// exclusively in skiplist_test.go (per spec line 99: "test-only ...
// gated to _test.go and is NOT exported").
func newSkipListWithRand(scoreOf func(string) float64, rng *rand.Rand) *skipList {
	return &skipList{
		header:  &skipNode{forward: make([]nodeLink, skipListMaxLevel)},
		level:   1,
		rng:     rng,
		scoreOf: scoreOf,
	}
}

func (sl *skipList) randomLevel() int {
	lvl := 1
	for sl.rng.Float64() < skipListBranching && lvl < skipListMaxLevel {
		lvl++
	}
	return lvl
}

// lessAgainstNew positions a new (member, score) pair relative to an
// already-inserted node `other`. The new pair's score is supplied directly;
// the existing node's score is fetched via scoreOf.
func (sl *skipList) lessAgainstNew(otherMember string, newScore float64, newMember string) bool {
	so := sl.scoreOf(otherMember)
	if so != newScore {
		return so < newScore
	}
	return otherMember < newMember
}

// Insert places (member, score) into the skiplist. PRECONDITION: member is
// NOT already present in the skiplist. Caller (zset) MUST call Delete first
// when updating an existing member.
func (sl *skipList) Insert(member string, score float64) {
	update := make([]*skipNode, skipListMaxLevel)
	rank := make([]uint32, skipListMaxLevel)

	x := sl.header
	for i := sl.level - 1; i >= 0; i-- {
		if i == sl.level-1 {
			rank[i] = 0
		} else {
			rank[i] = rank[i+1]
		}
		for x.forward[i].next != nil &&
			sl.lessAgainstNew(x.forward[i].next.member, score, member) {
			rank[i] += x.forward[i].span
			x = x.forward[i].next
		}
		update[i] = x
	}

	lvl := sl.randomLevel()
	if lvl > sl.level {
		for i := sl.level; i < lvl; i++ {
			rank[i] = 0
			update[i] = sl.header
			update[i].forward[i].span = sl.length
		}
		sl.level = lvl
	}

	n := &skipNode{
		member:  member,
		forward: make([]nodeLink, lvl),
	}
	for i := 0; i < lvl; i++ {
		// Order matters: save old next, repoint update, then derive new
		// node's span from the still-current update.span before overwriting
		// it. The .next and .span fields are independent so this is
		// well-defined under serial mutation.
		n.forward[i].next = update[i].forward[i].next
		update[i].forward[i].next = n
		n.forward[i].span = update[i].forward[i].span - (rank[0] - rank[i])
		update[i].forward[i].span = (rank[0] - rank[i]) + 1
	}
	// Levels untouched by the new node still have one more element below
	// them; bump their span by 1.
	for i := lvl; i < sl.level; i++ {
		update[i].forward[i].span++
	}

	if update[0] == sl.header {
		n.backward = nil
	} else {
		n.backward = update[0]
	}
	if n.forward[0].next != nil {
		n.forward[0].next.backward = n
	} else {
		sl.tail = n
	}
	sl.length++
}

// Delete removes the node identified by (member, score). The score MUST be
// the score that was active when the node was inserted (i.e. scoreOf(member)
// AT CALL TIME — caller must Delete BEFORE rewriting scores[member]).
// Returns true if a node was removed, false if not found.
func (sl *skipList) Delete(member string, score float64) bool {
	update := make([]*skipNode, skipListMaxLevel)
	x := sl.header
	for i := sl.level - 1; i >= 0; i-- {
		for x.forward[i].next != nil &&
			sl.lessAgainstNew(x.forward[i].next.member, score, member) {
			x = x.forward[i].next
		}
		update[i] = x
	}
	target := x.forward[0].next
	if target == nil || target.member != member {
		return false
	}
	sl.deleteNode(target, update)
	return true
}

func (sl *skipList) deleteNode(n *skipNode, update []*skipNode) {
	for i := 0; i < sl.level; i++ {
		if i < len(n.forward) && update[i].forward[i].next == n {
			update[i].forward[i].span += n.forward[i].span - 1
			update[i].forward[i].next = n.forward[i].next
		} else {
			update[i].forward[i].span--
		}
	}
	if n.forward[0].next != nil {
		n.forward[0].next.backward = n.backward
	} else {
		sl.tail = n.backward
	}
	for sl.level > 1 && sl.header.forward[sl.level-1].next == nil {
		sl.level--
	}
	sl.length--
}

// RankOf returns the 0-based rank of `member`, or -1 if not present. The
// member's score is read via scoreOf.
func (sl *skipList) RankOf(member string) int {
	score := sl.scoreOf(member)
	rank := uint32(0)
	x := sl.header
	for i := sl.level - 1; i >= 0; i-- {
		for x.forward[i].next != nil {
			cmpMember := x.forward[i].next.member
			if sl.lessAgainstNew(cmpMember, score, member) {
				rank += x.forward[i].span
				x = x.forward[i].next
			} else if cmpMember == member {
				rank += x.forward[i].span
				return int(rank - 1)
			} else {
				break
			}
		}
	}
	return -1
}

// First returns the node at rank 0, or nil if empty.
func (sl *skipList) First() *skipNode {
	return sl.header.forward[0].next
}

// Last returns the node at rank length-1, or nil if empty.
func (sl *skipList) Last() *skipNode {
	return sl.tail
}

// AtRank returns the node at the given 0-based rank, or nil if out of range.
func (sl *skipList) AtRank(rank int) *skipNode {
	if rank < 0 || uint32(rank) >= sl.length {
		return nil
	}
	target := uint32(rank) + 1 // 1-based aligns with span semantics
	traversed := uint32(0)
	x := sl.header
	for i := sl.level - 1; i >= 0; i-- {
		for x.forward[i].next != nil && traversed+x.forward[i].span <= target {
			traversed += x.forward[i].span
			x = x.forward[i].next
		}
		if traversed == target {
			return x
		}
	}
	return nil
}

// FirstInScoreRange returns the first node n satisfying score(n) > min (if
// minExclusive) or score(n) >= min, or nil if none. Per-node scores read
// via scoreOf.
func (sl *skipList) FirstInScoreRange(min float64, minExclusive bool) *skipNode {
	x := sl.header
	for i := sl.level - 1; i >= 0; i-- {
		for x.forward[i].next != nil {
			n := x.forward[i].next
			ns := sl.scoreOf(n.member)
			if minExclusive {
				if ns <= min {
					x = n
					continue
				}
			} else {
				if ns < min {
					x = n
					continue
				}
			}
			break
		}
	}
	return x.forward[0].next
}

// nodeWithinMax reports whether the node satisfies the upper bound. Score
// is resolved via scoreOf.
func (sl *skipList) nodeWithinMax(n *skipNode, max float64, maxExclusive bool) bool {
	s := sl.scoreOf(n.member)
	if maxExclusive {
		return s < max
	}
	return s <= max
}
