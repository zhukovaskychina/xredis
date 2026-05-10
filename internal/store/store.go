package store

import (
	"errors"
	"sync"
	"time"
)

var (
	// ErrWrongType is returned by typed-command store methods when the key
	// exists with a different kind.
	ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

	// ErrInvalidArgs is returned by store-level methods when callers pass
	// internally malformed arguments.
	ErrInvalidArgs = errors.New("store: invalid arguments")

	// ErrInvalidScore is returned by ZSet methods when a supplied or computed
	// score is non-finite (NaN or ±Inf).
	ErrInvalidScore = errors.New("store: invalid score (NaN or ±Inf)")
)

type Store struct {
	mu   sync.RWMutex
	data map[string]value
}

func New() *Store {
	return &Store{
		data: make(map[string]value),
	}
}

func (s *Store) Set(key, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.ensureData()
	s.data[string(key)] = value{kind: kindString, str: cloneBytes(data)}
}

func (s *Store) Get(key []byte) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mapKey := string(key)
	value, ok := s.data[mapKey]
	if !ok {
		return nil, false, nil
	}
	if value.expired(time.Now()) {
		delete(s.data, mapKey)
		return nil, false, nil
	}
	if value.kind != kindString {
		return nil, false, ErrWrongType
	}

	return cloneBytes(value.str), true, nil
}

func (s *Store) Del(keys ...[]byte) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	deleted := 0
	now := time.Now()
	for _, key := range keys {
		mapKey := string(key)
		value, ok := s.data[mapKey]
		if !ok {
			continue
		}
		if value.expired(now) {
			delete(s.data, mapKey)
			continue
		}

		delete(s.data, mapKey)
		deleted++
	}

	return deleted
}

func (s *Store) Exists(keys ...[]byte) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	exists := 0
	now := time.Now()
	for _, key := range keys {
		mapKey := string(key)
		value, ok := s.data[mapKey]
		if !ok {
			continue
		}
		if value.expired(now) {
			delete(s.data, mapKey)
			continue
		}
		exists++
	}

	return exists
}

func (s *Store) Expire(key []byte, ttl time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	mapKey := string(key)
	value, ok := s.data[mapKey]
	if !ok {
		return false
	}

	now := time.Now()
	if value.expired(now) {
		delete(s.data, mapKey)
		return false
	}
	if ttl <= 0 {
		delete(s.data, mapKey)
		return true
	}

	value.expiresAt = now.Add(ttl)
	s.data[mapKey] = value
	return true
}

func (s *Store) SetExpireAt(key []byte, deadline time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	mapKey := string(key)
	value, ok := s.data[mapKey]
	if !ok {
		return false
	}

	now := time.Now()
	if value.expired(now) {
		delete(s.data, mapKey)
		return false
	}
	if !deadline.After(now) {
		delete(s.data, mapKey)
		return true
	}

	value.expiresAt = deadline
	s.data[mapKey] = value
	return true
}

func (s *Store) TTL(key []byte) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	mapKey := string(key)
	value, ok := s.data[mapKey]
	if !ok {
		return -2
	}

	now := time.Now()
	if value.expired(now) {
		delete(s.data, mapKey)
		return -2
	}
	if !value.hasExpiration() {
		return -1
	}

	return int64(value.expiresAt.Sub(now) / time.Second)
}

func (s *Store) DeleteExpired() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	deleted := 0
	now := time.Now()
	for key, value := range s.data {
		if value.expired(now) {
			delete(s.data, key)
			deleted++
		}
	}

	return deleted
}

func (s *Store) StartCleanup(interval time.Duration) func() {
	if interval <= 0 {
		interval = time.Second
	}

	stop := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once

	go func() {
		defer close(done)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				s.DeleteExpired()
			case <-stop:
				return
			}
		}
	}()

	return func() {
		once.Do(func() {
			close(stop)
			<-done
		})
	}
}

func (s *Store) ensureData() {
	if s.data == nil {
		s.data = make(map[string]value)
	}
}

func cloneBytes(data []byte) []byte {
	cloned := make([]byte, len(data))
	copy(cloned, data)
	return cloned
}
