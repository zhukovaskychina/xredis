package store

import "time"

// HSet inserts or updates fields. Returns the count of newly created fields.
// Returns ErrInvalidArgs if len(fields) != len(values).
// Returns ErrWrongType if the key exists with a non-hash kind.
// Preserves existing TTL when updating; new keys are created with no TTL.
// Values are cloned before insertion.
func (s *Store) HSet(key []byte, fields [][]byte, values [][]byte) (int, error) {
	if len(fields) != len(values) {
		return 0, ErrInvalidArgs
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
	if exists && v.kind != kindHash {
		return 0, ErrWrongType
	}

	if !exists {
		v = value{kind: kindHash, hash: make(map[string][]byte, len(fields))}
	} else if v.hash == nil {
		v.hash = make(map[string][]byte, len(fields))
	}

	newCount := 0
	for i, field := range fields {
		fk := string(field)
		if _, present := v.hash[fk]; !present {
			newCount++
		}
		v.hash[fk] = cloneBytes(values[i])
	}

	s.data[mapKey] = v
	return newCount, nil
}

// HGet returns the value for a single field. The returned slice is a clone.
func (s *Store) HGet(key []byte, field []byte) ([]byte, bool, error) {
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
	if v.kind != kindHash {
		return nil, false, ErrWrongType
	}
	raw, present := v.hash[string(field)]
	if !present {
		return nil, false, nil
	}
	return cloneBytes(raw), true, nil
}

// HDel deletes named fields. Returns count actually deleted.
// If after deletion the hash is empty, the key is removed from the keyspace.
func (s *Store) HDel(key []byte, fields [][]byte) (int, error) {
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
	if v.kind != kindHash {
		return 0, ErrWrongType
	}

	deleted := 0
	for _, field := range fields {
		fk := string(field)
		if _, present := v.hash[fk]; present {
			delete(v.hash, fk)
			deleted++
		}
	}

	if len(v.hash) == 0 {
		delete(s.data, mapKey)
		return deleted, nil
	}

	s.data[mapKey] = v
	return deleted, nil
}

func (s *Store) HExists(key []byte, field []byte) (bool, error) {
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
	if v.kind != kindHash {
		return false, ErrWrongType
	}
	_, present := v.hash[string(field)]
	return present, nil
}

func (s *Store) HLen(key []byte) (int, error) {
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
	if v.kind != kindHash {
		return 0, ErrWrongType
	}
	return len(v.hash), nil
}

func (s *Store) HKeys(key []byte) ([][]byte, error) {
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
	if v.kind != kindHash {
		return nil, ErrWrongType
	}
	keys := make([][]byte, 0, len(v.hash))
	for k := range v.hash {
		keys = append(keys, []byte(k))
	}
	return keys, nil
}

func (s *Store) HVals(key []byte) ([][]byte, error) {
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
	if v.kind != kindHash {
		return nil, ErrWrongType
	}
	vals := make([][]byte, 0, len(v.hash))
	for _, b := range v.hash {
		vals = append(vals, cloneBytes(b))
	}
	return vals, nil
}

func (s *Store) HGetAll(key []byte) ([][]byte, [][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mapKey := string(key)
	v, ok := s.data[mapKey]
	if !ok {
		return [][]byte{}, [][]byte{}, nil
	}
	if v.expired(time.Now()) {
		delete(s.data, mapKey)
		return [][]byte{}, [][]byte{}, nil
	}
	if v.kind != kindHash {
		return nil, nil, ErrWrongType
	}
	fields := make([][]byte, 0, len(v.hash))
	values := make([][]byte, 0, len(v.hash))
	for k, b := range v.hash {
		fields = append(fields, []byte(k))
		values = append(values, cloneBytes(b))
	}
	return fields, values, nil
}

func (s *Store) HMGet(key []byte, fields [][]byte) ([][]byte, []bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	values := make([][]byte, len(fields))
	found := make([]bool, len(fields))

	mapKey := string(key)
	v, ok := s.data[mapKey]
	if !ok {
		return values, found, nil
	}
	if v.expired(time.Now()) {
		delete(s.data, mapKey)
		return values, found, nil
	}
	if v.kind != kindHash {
		return nil, nil, ErrWrongType
	}
	for i, f := range fields {
		if raw, present := v.hash[string(f)]; present {
			values[i] = cloneBytes(raw)
			found[i] = true
		}
	}
	return values, found, nil
}
