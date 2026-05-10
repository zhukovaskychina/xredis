package store_test

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"

	"xredis/internal/store"
)

func TestStoreSetGetDelExists(t *testing.T) {
	s := store.New()

	s.Set([]byte("hello"), []byte("world"))

	got, ok, err := s.Get([]byte("hello"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatal("expected key to exist")
	}
	if !bytes.Equal(got, []byte("world")) {
		t.Fatalf("expected world, got %q", got)
	}

	if n := s.Exists([]byte("hello"), []byte("missing")); n != 1 {
		t.Fatalf("expected 1 existing key, got %d", n)
	}
	if n := s.Del([]byte("hello"), []byte("missing")); n != 1 {
		t.Fatalf("expected 1 deleted key, got %d", n)
	}
	if _, ok, err := s.Get([]byte("hello")); err != nil || ok {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Fatal("expected key to be deleted")
	}

	key := []byte{'b', 0, 'i', 'n'}
	value := []byte{'a', 0, 'b'}
	s.Set(key, value)
	value[0] = 'z'

	got, ok, err = s.Get(key)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatal("expected binary key to exist")
	}
	if !bytes.Equal(got, []byte{'a', 0, 'b'}) {
		t.Fatalf("expected stored value copy, got %q", got)
	}

	got[0] = 'z'
	got, ok, err = s.Get(key)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatal("expected binary key to still exist")
	}
	if !bytes.Equal(got, []byte{'a', 0, 'b'}) {
		t.Fatalf("expected get result copy, got %q", got)
	}
}

func TestGetThreeReturnValuesPreservesStringRoundTrip(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))

	got, ok, err := s.Get([]byte("k"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatal("expected ok=true for set key")
	}
	if string(got) != "v" {
		t.Fatalf("got %q, want %q", got, "v")
	}
}

func TestGetMissingKeyReturnsFalseNoError(t *testing.T) {
	s := store.New()

	got, ok, err := s.Get([]byte("missing"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Fatal("expected ok=false")
	}
	if got != nil {
		t.Fatalf("expected nil, got %q", got)
	}
}

func TestStoreSentinelErrorsAreExported(t *testing.T) {
	if store.ErrWrongType == nil {
		t.Fatal("ErrWrongType must be a non-nil sentinel")
	}
	if store.ErrInvalidArgs == nil {
		t.Fatal("ErrInvalidArgs must be a non-nil sentinel")
	}
}

func TestStoreZeroValueSetGetDelExists(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("zero-value Store should not panic: %v", r)
		}
	}()

	var s store.Store

	s.Set([]byte("zero"), []byte("value"))

	got, ok, err := s.Get([]byte("zero"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatal("expected key to exist")
	}
	if !bytes.Equal(got, []byte("value")) {
		t.Fatalf("expected value, got %q", got)
	}

	if n := s.Exists([]byte("zero"), []byte("missing")); n != 1 {
		t.Fatalf("expected 1 existing key, got %d", n)
	}
	if n := s.Del([]byte("zero"), []byte("missing")); n != 1 {
		t.Fatalf("expected 1 deleted key, got %d", n)
	}
	if _, ok, err := s.Get([]byte("zero")); err != nil || ok {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Fatal("expected key to be deleted")
	}
}

func TestStoreConcurrentAccess(t *testing.T) {
	s := store.New()

	var wg sync.WaitGroup
	for worker := 0; worker < 16; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()

			for i := 0; i < 100; i++ {
				key := []byte(fmt.Sprintf("worker:%d:key:%d", worker, i%8))
				value := []byte(fmt.Sprintf("value:%d:%d", worker, i))

				s.Set(key, value)
				got, ok, err := s.Get(key)
				if err != nil {
					t.Errorf("unexpected get error: %v", err)
					continue
				}
				if ok && len(got) > 0 {
					got[0] = 'x'
				}
				_ = s.Exists(key, []byte("missing"))
				if i%3 == 0 {
					_ = s.Del(key)
				}
			}
		}()
	}
	wg.Wait()

	s.Set([]byte("final"), []byte("value"))
	if got, ok, err := s.Get([]byte("final")); err != nil || !ok || !bytes.Equal(got, []byte("value")) {
		t.Fatalf("expected store to remain usable, got %q, %v, err=%v", got, ok, err)
	}
}

func TestStoreExpireMissingKeyAndTTL(t *testing.T) {
	s := store.New()

	if ok := s.Expire([]byte("missing"), time.Second); ok {
		t.Fatal("expected expire to return false for missing key")
	}
	if ttl := s.TTL([]byte("missing")); ttl != -2 {
		t.Fatalf("expected missing key ttl -2, got %d", ttl)
	}
}

func TestStoreTTLWithoutExpiration(t *testing.T) {
	s := store.New()
	s.Set([]byte("key"), []byte("value"))

	if ttl := s.TTL([]byte("key")); ttl != -1 {
		t.Fatalf("expected key without expiration ttl -1, got %d", ttl)
	}
}

func TestSetClearsTTLOnOverwrite(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v1"))
	if !s.Expire([]byte("k"), time.Hour) {
		t.Fatal("Expire returned false")
	}

	s.Set([]byte("k"), []byte("v2"))
	if got := s.TTL([]byte("k")); got != -1 {
		t.Fatalf("expected TTL == -1 (no expiry) after Set overwrite, got %d", got)
	}
}

func TestStoreExpirePositiveTTL(t *testing.T) {
	s := store.New()
	s.Set([]byte("key"), []byte("value"))

	if ok := s.Expire([]byte("key"), time.Second); !ok {
		t.Fatal("expected expire to return true for existing key")
	}
	if ttl := s.TTL([]byte("key")); ttl != 0 && ttl != 1 {
		t.Fatalf("expected positive expiration ttl to be 0 or 1, got %d", ttl)
	}
}

func TestStoreExpireNonPositiveDeletesExistingKey(t *testing.T) {
	tests := []struct {
		name string
		ttl  time.Duration
	}{
		{name: "zero", ttl: 0},
		{name: "negative", ttl: -time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := store.New()
			s.Set([]byte("key"), []byte("value"))

			if ok := s.Expire([]byte("key"), tt.ttl); !ok {
				t.Fatal("expected expire to return true for existing key")
			}
			if _, ok, err := s.Get([]byte("key")); err != nil || ok {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				t.Fatal("expected non-positive expiration to delete key")
			}
		})
	}
}

func TestStoreSetExpireAtMissingKey(t *testing.T) {
	s := store.New()

	if ok := s.SetExpireAt([]byte("missing"), time.Now().Add(time.Hour)); ok {
		t.Fatal("expected setexpireat to return false for missing key")
	}
	if _, ok, err := s.Get([]byte("missing")); err != nil || ok {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Fatal("expected missing key to remain missing")
	}
}

func TestStoreSetExpireAtFutureDeadline(t *testing.T) {
	s := store.New()
	key := []byte("key")
	s.Set(key, []byte("value"))

	if ok := s.SetExpireAt(key, time.Now().Add(time.Hour)); !ok {
		t.Fatal("expected setexpireat to return true for existing key")
	}
	if ttl := s.TTL(key); ttl <= 0 {
		t.Fatalf("expected ttl > 0 after future deadline, got %d", ttl)
	}
}

func TestStoreSetExpireAtPastDeadlineDeletesExistingKey(t *testing.T) {
	s := store.New()
	key := []byte("key")
	s.Set(key, []byte("value"))

	if ok := s.SetExpireAt(key, time.Now().Add(-time.Second)); !ok {
		t.Fatal("expected setexpireat to return true for existing key")
	}
	if _, ok, err := s.Get(key); err != nil || ok {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Fatal("expected key to be deleted for past deadline")
	}
	if n := s.Exists(key); n != 0 {
		t.Fatalf("expected key to not exist after deletion, got %d", n)
	}
}

func TestStoreSetExpireAtPastDeadlineByNanosecondDeletesExistingKey(t *testing.T) {
	s := store.New()
	key := []byte("key")
	s.Set(key, []byte("value"))

	if ok := s.SetExpireAt(key, time.Now().Add(-time.Nanosecond)); !ok {
		t.Fatal("expected setexpireat to return true for existing key")
	}
	if _, ok, err := s.Get(key); err != nil || ok {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Fatal("expected key to be deleted when deadline is now or past")
	}
}

func TestStoreSetExpireAtMissingKeyWithPastDeadline(t *testing.T) {
	s := store.New()

	if ok := s.SetExpireAt([]byte("missing"), time.Now().Add(-time.Second)); ok {
		t.Fatal("expected setexpireat to return false for missing key with past deadline")
	}
	if _, ok, err := s.Get([]byte("missing")); err != nil || ok {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Fatal("expected missing key to remain missing")
	}
}

func TestStoreSetExpireAtAlreadyExpiredKeyTreatedMissing(t *testing.T) {
	s := store.New()
	key := []byte("key")
	s.Set(key, []byte("value"))
	if ok := s.Expire(key, time.Nanosecond); !ok {
		t.Fatal("expected expire to return true for existing key")
	}
	eventually(t, 2*time.Second, 5*time.Millisecond, func() bool {
		return s.TTL(key) == -2
	}, "expected key to become expired before setexpireat")

	if ok := s.SetExpireAt(key, time.Now().Add(time.Hour)); ok {
		t.Fatal("expected setexpireat to treat expired key as missing")
	}
	if _, ok, err := s.Get(key); err != nil || ok {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Fatal("expected key to be missing")
	}
}

func TestStoreExpiredKeysBehaveAsMissing(t *testing.T) {
	tests := []struct {
		name  string
		check func(t *testing.T, s *store.Store, key []byte)
	}{
		{
			name: "get",
			check: func(t *testing.T, s *store.Store, key []byte) {
				t.Helper()
				if _, ok, err := s.Get(key); err != nil || ok {
					if err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
					t.Fatal("expected expired key get to be missing")
				}
			},
		},
		{
			name: "del",
			check: func(t *testing.T, s *store.Store, key []byte) {
				t.Helper()
				if n := s.Del(key); n != 0 {
					t.Fatalf("expected expired key del count 0, got %d", n)
				}
			},
		},
		{
			name: "exists",
			check: func(t *testing.T, s *store.Store, key []byte) {
				t.Helper()
				if n := s.Exists(key); n != 0 {
					t.Fatalf("expected expired key exists count 0, got %d", n)
				}
			},
		},
		{
			name: "expire",
			check: func(t *testing.T, s *store.Store, key []byte) {
				t.Helper()
				if ok := s.Expire(key, time.Second); ok {
					t.Fatal("expected expired key expire to return false")
				}
			},
		},
		{
			name: "ttl",
			check: func(t *testing.T, s *store.Store, key []byte) {
				t.Helper()
				if ttl := s.TTL(key); ttl != -2 {
					t.Fatalf("expected expired key ttl -2, got %d", ttl)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := store.New()
			key := []byte("key")
			s.Set(key, []byte("value"))
			if ok := s.SetExpireAt(key, time.Unix(1, 0)); !ok {
				t.Fatal("expected SetExpireAt to return true for existing key")
			}

			tt.check(t, s, key)
		})
	}
}

func TestStoreDeleteExpired(t *testing.T) {
	s := store.New()
	s.Set([]byte("expired-1"), []byte("value"))
	s.Set([]byte("expired-2"), []byte("value"))
	s.Set([]byte("alive"), []byte("value"))

	if ok := s.Expire([]byte("expired-1"), 20*time.Millisecond); !ok {
		t.Fatal("expected expire to return true for expired-1")
	}
	if ok := s.Expire([]byte("expired-2"), 20*time.Millisecond); !ok {
		t.Fatal("expected expire to return true for expired-2")
	}
	deleted := 0
	eventually(t, 2*time.Second, 2*time.Millisecond, func() bool {
		deleted += s.DeleteExpired()
		return deleted >= 2
	}, "expected 2 expired keys deleted")
	if deleted != 2 {
		t.Fatalf("expected 2 expired keys deleted, got %d", deleted)
	}
	if n := s.Exists([]byte("expired-1"), []byte("expired-2"), []byte("alive")); n != 1 {
		t.Fatalf("expected only alive key to remain, got %d", n)
	}
}

func TestStoreStartCleanup(t *testing.T) {
	s := store.New()
	stop := s.StartCleanup(5 * time.Millisecond)
	defer stop()

	s.Set([]byte("expired"), []byte("value"))
	if ok := s.Expire([]byte("expired"), 10*time.Millisecond); !ok {
		t.Fatal("expected expire to return true for existing key")
	}

	eventually(t, 2*time.Second, 5*time.Millisecond, func() bool {
		return s.Exists([]byte("expired")) == 0 && s.DeleteExpired() == 0
	}, "expected background cleanup to delete expired key")

	stop()
	stop()
}

func eventually(t *testing.T, timeout, interval time.Duration, condition func() bool, msg string) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("eventually: %s (timeout %v)", msg, timeout)
		}
		time.Sleep(interval)
	}
}
