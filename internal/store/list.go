package store

import (
	"bytes"
	"container/list"
	"time"
)

// LPush prepends values in argument order. After LPush k a b c on an empty list,
// the list is [c, b, a]. Returns the new list length. Creates a fresh list when
// the key is missing or expired. Preserves TTL on existing list keys.
// Returns ErrWrongType if the key exists with a non-list kind.
func (s *Store) LPush(key []byte, values [][]byte) (int, error) {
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
	if exists && v.kind != kindList {
		return 0, ErrWrongType
	}
	if !exists {
		v = value{kind: kindList, list: list.New()}
	} else if v.list == nil {
		v.list = list.New()
	}

	for _, val := range values {
		v.list.PushFront(cloneBytes(val))
	}

	s.data[mapKey] = v
	return v.list.Len(), nil
}

// RPush appends values in argument order to the tail. Symmetric to LPush.
func (s *Store) RPush(key []byte, values [][]byte) (int, error) {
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
	if exists && v.kind != kindList {
		return 0, ErrWrongType
	}
	if !exists {
		v = value{kind: kindList, list: list.New()}
	} else if v.list == nil {
		v.list = list.New()
	}

	for _, val := range values {
		v.list.PushBack(cloneBytes(val))
	}

	s.data[mapKey] = v
	return v.list.Len(), nil
}

// LPop removes and returns the head element. Removes the key if the list becomes empty.
// (value, true, nil) on success; (nil, false, nil) on missing or empty list;
// (nil, false, ErrWrongType) on type mismatch.
func (s *Store) LPop(key []byte) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mapKey := string(key)
	v, ok := s.data[mapKey]
	if !ok {
		return nil, false, nil
	}
	if v.expired(time.Now()) {
		delete(s.data, mapKey)
		return nil, false, nil
	}
	if v.kind != kindList {
		return nil, false, ErrWrongType
	}
	if v.list == nil || v.list.Len() == 0 {
		delete(s.data, mapKey)
		return nil, false, nil
	}

	front := v.list.Front()
	raw, _ := front.Value.([]byte)
	out := cloneBytes(raw)
	v.list.Remove(front)

	if v.list.Len() == 0 {
		delete(s.data, mapKey)
		return out, true, nil
	}
	s.data[mapKey] = v
	return out, true, nil
}

// RPop removes and returns the tail element. Removes the key if the list becomes empty.
func (s *Store) RPop(key []byte) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mapKey := string(key)
	v, ok := s.data[mapKey]
	if !ok {
		return nil, false, nil
	}
	if v.expired(time.Now()) {
		delete(s.data, mapKey)
		return nil, false, nil
	}
	if v.kind != kindList {
		return nil, false, ErrWrongType
	}
	if v.list == nil || v.list.Len() == 0 {
		delete(s.data, mapKey)
		return nil, false, nil
	}

	back := v.list.Back()
	raw, _ := back.Value.([]byte)
	out := cloneBytes(raw)
	v.list.Remove(back)

	if v.list.Len() == 0 {
		delete(s.data, mapKey)
		return out, true, nil
	}
	s.data[mapKey] = v
	return out, true, nil
}

// LLen returns the number of elements in the list. Returns 0 for a missing key.
func (s *Store) LLen(key []byte) (int, error) {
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
	if v.kind != kindList {
		return 0, ErrWrongType
	}
	if v.list == nil {
		return 0, nil
	}
	return v.list.Len(), nil
}

// LRange returns elements in the closed interval [start, stop] with Redis-style
// negative indices. Returns an empty non-nil slice for a missing key, empty range,
// or no matches. Returned element slices are clones. ErrWrongType on kind mismatch.
func (s *Store) LRange(key []byte, start, stop int) ([][]byte, error) {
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
	if v.kind != kindList {
		return nil, ErrWrongType
	}
	if v.list == nil {
		return [][]byte{}, nil
	}
	n := v.list.Len()
	if start < 0 {
		start += n
		if start < 0 {
			start = 0
		}
	}
	if stop < 0 {
		stop += n
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n {
		return [][]byte{}, nil
	}

	out := make([][]byte, 0, stop-start+1)
	e := v.list.Front()
	for i := 0; i < start; i++ {
		e = e.Next()
	}
	for i := start; i <= stop; i++ {
		raw, _ := e.Value.([]byte)
		out = append(out, cloneBytes(raw))
		e = e.Next()
	}
	return out, nil
}

// LIndex returns the element at index (negative indices from the tail).
// (value, true, nil) on hit; (nil, false, nil) when missing or out of range;
// (nil, false, ErrWrongType) on type mismatch.
func (s *Store) LIndex(key []byte, index int) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mapKey := string(key)
	v, ok := s.data[mapKey]
	if !ok {
		return nil, false, nil
	}
	if v.expired(time.Now()) {
		delete(s.data, mapKey)
		return nil, false, nil
	}
	if v.kind != kindList {
		return nil, false, ErrWrongType
	}
	if v.list == nil {
		return nil, false, nil
	}
	n := v.list.Len()
	if index < 0 {
		index += n
	}
	if index < 0 || index >= n {
		return nil, false, nil
	}
	e := v.list.Front()
	for i := 0; i < index; i++ {
		e = e.Next()
	}
	raw, _ := e.Value.([]byte)
	return cloneBytes(raw), true, nil
}

// LSetResult disambiguates LSet outcomes. When err != nil, ignore the result value.
type LSetResult int

const (
	LSetOK LSetResult = iota
	LSetMissingKey
	LSetIndexOutOfRange
)

// LSet writes the element at index. Supports negative indices. Preserves TTL on success.
// When err != nil, the returned LSetResult MUST be ignored.
func (s *Store) LSet(key []byte, index int, val []byte) (LSetResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.ensureData()

	mapKey := string(key)
	v, ok := s.data[mapKey]
	if !ok {
		return LSetMissingKey, nil
	}
	if v.expired(time.Now()) {
		delete(s.data, mapKey)
		return LSetMissingKey, nil
	}
	if v.kind != kindList {
		var zero LSetResult
		return zero, ErrWrongType
	}
	if v.list == nil {
		return LSetMissingKey, nil
	}
	n := v.list.Len()
	if index < 0 {
		index += n
	}
	if index < 0 || index >= n {
		return LSetIndexOutOfRange, nil
	}
	e := v.list.Front()
	for i := 0; i < index; i++ {
		e = e.Next()
	}
	e.Value = cloneBytes(val)
	s.data[mapKey] = v
	return LSetOK, nil
}

// LRem removes elements equal to val using a signed count: count > 0 scans
// head→tail and stops once `removed == count`; count < 0 scans tail→head and
// stops once `count + removed == 0`; count == 0 removes all matches head→tail.
// Implementation never computes -count, which would overflow on math.MinInt64.
func (s *Store) LRem(key []byte, count int64, val []byte) (int, error) {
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
	if v.kind != kindList {
		return 0, ErrWrongType
	}
	if v.list == nil {
		return 0, nil
	}

	var removed int64

	matches := func(e *list.Element) bool {
		raw, _ := e.Value.([]byte)
		return bytes.Equal(raw, val)
	}

	if count >= 0 {
		e := v.list.Front()
		for e != nil {
			next := e.Next()
			if matches(e) {
				v.list.Remove(e)
				removed++
				if count > 0 && removed == count {
					break
				}
			}
			e = next
		}
	} else {
		e := v.list.Back()
		for e != nil {
			prev := e.Prev()
			if matches(e) {
				v.list.Remove(e)
				removed++
				if count+removed == 0 {
					break
				}
			}
			e = prev
		}
	}

	if v.list.Len() == 0 {
		delete(s.data, mapKey)
		return int(removed), nil
	}
	s.data[mapKey] = v
	return int(removed), nil
}
