package store

import "time"

// SAdd inserts members into the set keyed by `key`. Returns the count of
// newly-added members (members not already present). Creates a new set when
// the key is missing or expired. Preserves TTL on existing set keys.
// Returns ErrWrongType if the key exists with a non-set kind.
// Defensive contract: SAdd(key, nil) returns (0, nil) without modifying state.
func (s *Store) SAdd(key []byte, members [][]byte) (int, error) {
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
	if exists && v.kind != kindSet {
		return 0, ErrWrongType
	}
	if len(members) == 0 {
		return 0, nil
	}
	if !exists {
		v = value{kind: kindSet, set: make(map[string]struct{})}
	} else if v.set == nil {
		v.set = make(map[string]struct{})
	}

	added := 0
	for _, m := range members {
		mk := string(m)
		if _, ok := v.set[mk]; ok {
			continue
		}
		v.set[mk] = struct{}{}
		added++
	}

	s.data[mapKey] = v
	return added, nil
}

// SRem removes members from the set keyed by `key`. Returns the count of
// members actually removed. Missing key returns (0, nil); wrong-kind returns
// (0, ErrWrongType). When the resulting set is empty, the key is removed
// from the keyspace (matches Redis semantics; preserves AOF determinism since
// the same SREM during replay reaches the same state).
// Defensive contract: SRem(key, nil) on an existing set returns (0, nil).
func (s *Store) SRem(key []byte, members [][]byte) (int, error) {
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
	if v.kind != kindSet {
		return 0, ErrWrongType
	}
	if v.set == nil {
		// Defensive: a kindSet entry with a nil set map should never arise
		// via the public API (SAdd always allocates the map). If somehow
		// present (corrupt state), treat as an empty container and reclaim.
		delete(s.data, mapKey)
		return 0, nil
	}
	if len(members) == 0 {
		return 0, nil
	}

	removed := 0
	for _, m := range members {
		mk := string(m)
		if _, present := v.set[mk]; present {
			delete(v.set, mk)
			removed++
		}
	}

	if len(v.set) == 0 {
		delete(s.data, mapKey)
		return removed, nil
	}
	s.data[mapKey] = v
	return removed, nil
}

// SMembers returns all members of the set as freshly-allocated []byte slices
// (callers may mutate without affecting internal state). Missing key returns
// ([][]byte{}, nil); wrong-kind returns (nil, ErrWrongType). Element order
// is unspecified (Go map iteration is randomized).
func (s *Store) SMembers(key []byte) ([][]byte, error) {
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
	if v.kind != kindSet {
		return nil, ErrWrongType
	}
	if v.set == nil {
		return [][]byte{}, nil
	}
	out := make([][]byte, 0, len(v.set))
	for k := range v.set {
		out = append(out, []byte(k))
	}
	return out, nil
}

// SIsMember reports whether `member` is in the set keyed by `key`.
// Missing key returns (false, nil). Wrong-kind returns (false, ErrWrongType).
func (s *Store) SIsMember(key, member []byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mapKey := string(key)
	v, ok := s.data[mapKey]
	if !ok {
		return false, nil
	}
	if v.expired(time.Now()) {
		delete(s.data, mapKey)
		return false, nil
	}
	if v.kind != kindSet {
		return false, ErrWrongType
	}
	if v.set == nil {
		return false, nil
	}
	_, present := v.set[string(member)]
	return present, nil
}

// SCard returns the cardinality of the set keyed by `key`. Missing key
// returns (0, nil); wrong-kind returns (0, ErrWrongType).
func (s *Store) SCard(key []byte) (int, error) {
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
	if v.kind != kindSet {
		return 0, ErrWrongType
	}
	if v.set == nil {
		return 0, nil
	}
	return len(v.set), nil
}

// scanSetUnderLock is a helper invoked under s.mu (write lock). It runs lazy
// expiration on key, then enforces the kind contract. Returns:
//
//	ref        : the underlying map (read-only borrow under the held lock); nil for missing
//	wrongType  : true iff the live key is non-set kind
//
// Caller MUST hold s.mu.
func (s *Store) scanSetUnderLock(key []byte, now time.Time) (ref map[string]struct{}, wrongType bool) {
	mapKey := string(key)
	v, ok := s.data[mapKey]
	if !ok {
		return nil, false
	}
	if v.expired(now) {
		delete(s.data, mapKey)
		return nil, false
	}
	if v.kind != kindSet {
		return nil, true
	}
	return v.set, false
}

// SUnion returns the union of the sets named by `keys`. Missing keys are
// treated as empty sets. Wrong-kind on ANY key returns (nil, ErrWrongType);
// keys are scanned in slice-index order (matching Redis argument order).
// `len(keys) == 0` returns ([][]byte{}, nil) as a defensive contract — the
// dispatcher's arity check prevents this from arriving via the wire.
// Result element order is unspecified.
func (s *Store) SUnion(keys [][]byte) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(keys) == 0 {
		return [][]byte{}, nil
	}

	// Two-pass design symmetric with SInter / SDiff: pass 1 sweeps every key
	// to enforce "wrong-type on ANY participating key returns ErrWrongType"
	// BEFORE allocating any output structures. This avoids materializing a
	// partial union when the wrong-type key is at a later index.
	refs := make([]map[string]struct{}, len(keys))
	now := time.Now()
	for i, k := range keys {
		ref, wrong := s.scanSetUnderLock(k, now)
		if wrong {
			return nil, ErrWrongType
		}
		refs[i] = ref
	}

	out := make(map[string]struct{})
	for _, ref := range refs {
		for m := range ref {
			out[m] = struct{}{}
		}
	}

	res := make([][]byte, 0, len(out))
	for m := range out {
		res = append(res, []byte(m))
	}
	return res, nil
}

// SInter returns the intersection of the sets named by `keys`. Missing or
// empty key on any input → empty result. Wrong-kind on ANY key returns
// (nil, ErrWrongType); keys are scanned in slice-index order. `len(keys) == 0`
// returns ([][]byte{}, nil). Result element order is unspecified.
func (s *Store) SInter(keys [][]byte) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(keys) == 0 {
		return [][]byte{}, nil
	}

	// Two-pass design: pass 1 sweeps EVERY key in slice-index order to
	// enforce "wrong-type on ANY participating key returns ErrWrongType".
	// Short-circuiting on missing keys is forbidden during pass 1, otherwise
	// a wrong-type at a later index would be silently masked. Lazy expiration
	// of expired keys still runs as part of scanSetUnderLock.
	refs := make([]map[string]struct{}, len(keys))
	anyMissing := false
	now := time.Now()
	for i, k := range keys {
		ref, wrong := s.scanSetUnderLock(k, now)
		if wrong {
			return nil, ErrWrongType
		}
		refs[i] = ref
		if ref == nil {
			anyMissing = true
		}
	}
	if anyMissing {
		// Intersection with an empty set is empty; pass 1 already ruled out
		// wrong-type on every participant.
		return [][]byte{}, nil
	}

	// Choose the smallest set as the iteration base for efficiency.
	smallest := 0
	for i := 1; i < len(refs); i++ {
		if len(refs[i]) < len(refs[smallest]) {
			smallest = i
		}
	}

	out := make([][]byte, 0)
ITER:
	for m := range refs[smallest] {
		for i, ref := range refs {
			if i == smallest {
				continue
			}
			if _, ok := ref[m]; !ok {
				continue ITER
			}
		}
		out = append(out, []byte(m))
	}
	return out, nil
}

// SDiff returns the first set minus all subsequent sets. Missing first key
// returns an empty result; missing subsequent keys are treated as empty and
// have no effect on the difference. Wrong-kind on ANY key returns
// (nil, ErrWrongType); keys are scanned in slice-index order. `len(keys) == 0`
// returns ([][]byte{}, nil). Result element order is unspecified.
func (s *Store) SDiff(keys [][]byte) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(keys) == 0 {
		return [][]byte{}, nil
	}

	now := time.Now()
	first, wrong := s.scanSetUnderLock(keys[0], now)
	if wrong {
		return nil, ErrWrongType
	}
	if first == nil {
		// Still iterate the rest to enforce wrong-type sweep ordering.
		for i := 1; i < len(keys); i++ {
			_, wrong := s.scanSetUnderLock(keys[i], now)
			if wrong {
				return nil, ErrWrongType
			}
		}
		return [][]byte{}, nil
	}

	rest := make([]map[string]struct{}, 0, len(keys)-1)
	for i := 1; i < len(keys); i++ {
		ref, wrong := s.scanSetUnderLock(keys[i], now)
		if wrong {
			return nil, ErrWrongType
		}
		if ref != nil {
			rest = append(rest, ref)
		}
	}

	out := make([][]byte, 0)
ITER:
	for m := range first {
		for _, ref := range rest {
			if _, ok := ref[m]; ok {
				continue ITER
			}
		}
		out = append(out, []byte(m))
	}
	return out, nil
}
