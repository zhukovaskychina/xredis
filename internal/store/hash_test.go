package store_test

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"xredis/internal/store"
)

func TestHSetSingleField(t *testing.T) {
	s := store.New()
	n, err := s.HSet([]byte("h"), [][]byte{[]byte("f1")}, [][]byte{[]byte("v1")})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 new field, got %d", n)
	}
	if got := s.Exists([]byte("h")); got != 1 {
		t.Fatalf("expected key h to exist, got count %d", got)
	}
}

func TestHSetMultipleFieldsCountsOnlyNew(t *testing.T) {
	s := store.New()
	fields := [][]byte{[]byte("f1"), []byte("f2"), []byte("f3")}
	values := [][]byte{[]byte("v1"), []byte("v2"), []byte("v3")}
	if n, err := s.HSet([]byte("h"), fields, values); err != nil || n != 3 {
		t.Fatalf("first HSet: n=%d err=%v want n=3 err=nil", n, err)
	}
	fields2 := [][]byte{[]byte("f1"), []byte("f4")}
	values2 := [][]byte{[]byte("v1-new"), []byte("v4")}
	n, err := s.HSet([]byte("h"), fields2, values2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 newly created (f4 only), got %d", n)
	}
}

func TestHSetWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	n, err := s.HSet([]byte("k"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")})
	if !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("expected ErrWrongType, got n=%d err=%v", n, err)
	}
	got, ok, gerr := s.Get([]byte("k"))
	if gerr != nil || !ok || string(got) != "v" {
		t.Fatalf("string key mutated: ok=%v err=%v got=%q", ok, gerr, got)
	}
}

func TestHSetPreservesTTL(t *testing.T) {
	s := store.New()
	if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
		t.Fatalf("setup HSet failed: %v", err)
	}
	if !s.Expire([]byte("h"), time.Hour) {
		t.Fatal("Expire returned false")
	}
	if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f2")}, [][]byte{[]byte("v2")}); err != nil {
		t.Fatalf("second HSet failed: %v", err)
	}
	if ttl := s.TTL([]byte("h")); ttl < 1 || ttl > 3600 {
		t.Fatalf("expected TTL in (0, 3600], got %d", ttl)
	}
}

func TestHSetUnbalancedReturnsErrInvalidArgs(t *testing.T) {
	s := store.New()
	n, err := s.HSet([]byte("h"), [][]byte{[]byte("f1"), []byte("f2")}, [][]byte{[]byte("v1")})
	if !errors.Is(err, store.ErrInvalidArgs) {
		t.Fatalf("expected ErrInvalidArgs, got n=%d err=%v", n, err)
	}
	if got := s.Exists([]byte("h")); got != 0 {
		t.Fatalf("expected key not created on invalid args, got Exists=%d", got)
	}
}

func TestHSetReplacesExpiredKey(t *testing.T) {
	s := store.New()
	s.Set([]byte("h"), []byte("string-value"))
	if !s.SetExpireAt([]byte("h"), time.Unix(1, 0)) {
		t.Fatal("SetExpireAt deletion failed")
	}
	if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
		t.Fatalf("HSet on previously-expired key: %v", err)
	}
	if ttl := s.TTL([]byte("h")); ttl != -1 {
		t.Fatalf("expected TTL == -1 (no expiry) on freshly-created hash, got %d", ttl)
	}
}

func TestHGetExistingField(t *testing.T) {
	s := store.New()
	if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.HGet([]byte("h"), []byte("f"))
	if err != nil || !ok || string(got) != "v" {
		t.Fatalf("got=%q ok=%v err=%v want=v ok=true err=nil", got, ok, err)
	}
}

func TestHGetMissingField(t *testing.T) {
	s := store.New()
	if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.HGet([]byte("h"), []byte("missing"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Fatalf("expected ok=false, got=%q ok=true", got)
	}
	if got != nil {
		t.Fatalf("expected nil, got %q", got)
	}
}

func TestHGetMissingKey(t *testing.T) {
	s := store.New()
	got, ok, err := s.HGet([]byte("missing"), []byte("f"))
	if err != nil || ok || got != nil {
		t.Fatalf("got=%q ok=%v err=%v want=nil false nil", got, ok, err)
	}
}

func TestHGetWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	_, _, err := s.HGet([]byte("k"), []byte("f"))
	if !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("expected ErrWrongType, got %v", err)
	}
}

func TestHGetReturnsClonedSlice(t *testing.T) {
	s := store.New()
	if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
		t.Fatal(err)
	}
	got1, _, _ := s.HGet([]byte("h"), []byte("f"))
	got1[0] = 'X'
	got2, _, _ := s.HGet([]byte("h"), []byte("f"))
	if string(got2) != "v" {
		t.Fatalf("HGet returned shared backing array: got %q", got2)
	}
}

func TestHDelOneField(t *testing.T) {
	s := store.New()
	_, _ = s.HSet([]byte("h"), [][]byte{[]byte("f1"), []byte("f2")}, [][]byte{[]byte("v1"), []byte("v2")})
	n, err := s.HDel([]byte("h"), [][]byte{[]byte("f1")})
	if err != nil || n != 1 {
		t.Fatalf("got n=%d err=%v want n=1 err=nil", n, err)
	}
}

func TestHDelMissingFieldsCountedZero(t *testing.T) {
	s := store.New()
	_, _ = s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")})
	n, err := s.HDel([]byte("h"), [][]byte{[]byte("missing")})
	if err != nil || n != 0 {
		t.Fatalf("got n=%d err=%v want n=0 err=nil", n, err)
	}
}

func TestHDelMissingKey(t *testing.T) {
	s := store.New()
	n, err := s.HDel([]byte("h"), [][]byte{[]byte("f")})
	if err != nil || n != 0 {
		t.Fatalf("got n=%d err=%v want n=0 err=nil", n, err)
	}
}

func TestHDelWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	_, err := s.HDel([]byte("k"), [][]byte{[]byte("f")})
	if !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("expected ErrWrongType, got %v", err)
	}
}

func TestHDelToEmptyRemovesKey(t *testing.T) {
	s := store.New()
	_, _ = s.HSet([]byte("h"), [][]byte{[]byte("f1"), []byte("f2")}, [][]byte{[]byte("v1"), []byte("v2")})
	if n, err := s.HDel([]byte("h"), [][]byte{[]byte("f1"), []byte("f2")}); err != nil || n != 2 {
		t.Fatalf("HDel both fields: n=%d err=%v", n, err)
	}
	if got := s.Exists([]byte("h")); got != 0 {
		t.Fatalf("expected key removed after deleting last field, Exists=%d", got)
	}
	if _, err := s.HSet([]byte("h"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
		t.Fatal(err)
	}
	if ttl := s.TTL([]byte("h")); ttl != -1 {
		t.Fatalf("re-created hash should have no TTL, got %d", ttl)
	}
}

func TestHExistsAndHLen(t *testing.T) {
	s := store.New()
	if exists, err := s.HExists([]byte("h"), []byte("f")); err != nil || exists {
		t.Fatalf("missing key HExists: exists=%v err=%v", exists, err)
	}
	if n, err := s.HLen([]byte("h")); err != nil || n != 0 {
		t.Fatalf("missing key HLen: n=%d err=%v", n, err)
	}
	_, _ = s.HSet([]byte("h"), [][]byte{[]byte("f1"), []byte("f2")}, [][]byte{[]byte("v1"), []byte("v2")})
	if exists, err := s.HExists([]byte("h"), []byte("f1")); err != nil || !exists {
		t.Fatalf("present field HExists: exists=%v err=%v", exists, err)
	}
	if exists, err := s.HExists([]byte("h"), []byte("missing")); err != nil || exists {
		t.Fatalf("missing field HExists: exists=%v err=%v", exists, err)
	}
	if n, err := s.HLen([]byte("h")); err != nil || n != 2 {
		t.Fatalf("populated HLen: n=%d err=%v", n, err)
	}
	s.Set([]byte("k"), []byte("v"))
	if _, err := s.HExists([]byte("k"), []byte("f")); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("HExists wrong type: %v", err)
	}
	if _, err := s.HLen([]byte("k")); !errors.Is(err, store.ErrWrongType) {
		t.Fatalf("HLen wrong type: %v", err)
	}
}

func TestHKeysHValsHGetAllOnEmptyAndPopulated(t *testing.T) {
	s := store.New()
	if k, err := s.HKeys([]byte("h")); err != nil || len(k) != 0 {
		t.Fatalf("missing HKeys: %v %v", k, err)
	}
	if v, err := s.HVals([]byte("h")); err != nil || len(v) != 0 {
		t.Fatalf("missing HVals: %v %v", v, err)
	}
	if f, v, err := s.HGetAll([]byte("h")); err != nil || len(f) != 0 || len(v) != 0 {
		t.Fatalf("missing HGetAll: %v %v %v", f, v, err)
	}
	_, _ = s.HSet([]byte("h"), [][]byte{[]byte("a"), []byte("b")}, [][]byte{[]byte("1"), []byte("2")})
	keys, _ := s.HKeys([]byte("h"))
	vals, _ := s.HVals([]byte("h"))
	if len(keys) != 2 || len(vals) != 2 {
		t.Fatalf("HKeys=%v HVals=%v", keys, vals)
	}
	f, v, err := s.HGetAll([]byte("h"))
	if err != nil || len(f) != 2 || len(v) != 2 {
		t.Fatalf("HGetAll lens: f=%d v=%d err=%v", len(f), len(v), err)
	}
}

func TestHMGet(t *testing.T) {
	s := store.New()
	_, _ = s.HSet([]byte("h"), [][]byte{[]byte("a"), []byte("b")}, [][]byte{[]byte("1"), []byte("2")})
	vals, found, err := s.HMGet([]byte("h"), [][]byte{[]byte("a"), []byte("missing"), []byte("b")})
	if err != nil {
		t.Fatal(err)
	}
	if len(vals) != 3 || len(found) != 3 {
		t.Fatalf("expected len 3, got vals=%d found=%d", len(vals), len(found))
	}
	if !found[0] || string(vals[0]) != "1" {
		t.Fatalf("vals[0]=%q found[0]=%v", vals[0], found[0])
	}
	if found[1] || vals[1] != nil {
		t.Fatalf("vals[1]=%q found[1]=%v", vals[1], found[1])
	}
	if !found[2] || string(vals[2]) != "2" {
		t.Fatalf("vals[2]=%q found[2]=%v", vals[2], found[2])
	}
}

func TestHMGetMissingKey(t *testing.T) {
	s := store.New()
	vals, found, err := s.HMGet([]byte("missing"), [][]byte{[]byte("a"), []byte("b")})
	if err != nil {
		t.Fatal(err)
	}
	if len(vals) != 2 || len(found) != 2 {
		t.Fatalf("lens: %d %d", len(vals), len(found))
	}
	for i := range found {
		if found[i] {
			t.Fatalf("found[%d]=true on missing key", i)
		}
	}
}

func TestHashReadCommandsWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	if _, err := s.HKeys([]byte("k")); !errors.Is(err, store.ErrWrongType) {
		t.Fatal("HKeys")
	}
	if _, err := s.HVals([]byte("k")); !errors.Is(err, store.ErrWrongType) {
		t.Fatal("HVals")
	}
	if _, _, err := s.HGetAll([]byte("k")); !errors.Is(err, store.ErrWrongType) {
		t.Fatal("HGetAll")
	}
	if _, _, err := s.HMGet([]byte("k"), [][]byte{[]byte("f")}); !errors.Is(err, store.ErrWrongType) {
		t.Fatal("HMGet")
	}
}

func TestHashLinearizationInvariant(t *testing.T) {
	seedList := []int64{1, 2, 3}
	const goroutines = 8
	const opsPerGoroutine = 200

	for _, seed := range seedList {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			s := store.New()
			if _, err := s.HSet([]byte("k"), [][]byte{[]byte("seed")}, [][]byte{[]byte("v")}); err != nil {
				t.Fatal(err)
			}

			rng := rand.New(rand.NewSource(seed))
			seeds := make([]int64, goroutines)
			for i := range seeds {
				seeds[i] = rng.Int63()
			}

			var wg sync.WaitGroup
			var errCount atomic.Int64
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func(gseed int64) {
					defer wg.Done()
					grng := rand.New(rand.NewSource(gseed))
					for i := 0; i < opsPerGoroutine; i++ {
						field := fmt.Sprintf("f%d", grng.Intn(16))
						switch grng.Intn(6) {
						case 0, 1:
							_, err := s.HSet([]byte("k"), [][]byte{[]byte(field)}, [][]byte{[]byte("v")})
							if err != nil {
								errCount.Add(1)
								return
							}
						case 2:
							n, err := s.HDel([]byte("k"), [][]byte{[]byte(field)})
							if err != nil {
								errCount.Add(1)
								return
							}
							_ = n
						case 3:
							if _, _, err := s.HGet([]byte("k"), []byte(field)); err != nil {
								errCount.Add(1)
								return
							}
						case 4:
							if _, err := s.HExists([]byte("k"), []byte(field)); err != nil {
								errCount.Add(1)
								return
							}
						case 5:
							if _, err := s.HKeys([]byte("k")); err != nil {
								errCount.Add(1)
								return
							}
						}
					}
				}(seeds[g])
			}
			wg.Wait()

			if errCount.Load() != 0 {
				t.Fatalf("unexpected hash op errors: %d", errCount.Load())
			}

			n, err := s.HLen([]byte("k"))
			if err != nil {
				t.Fatalf("HLen: %v", err)
			}
			keys, err := s.HKeys([]byte("k"))
			if err != nil {
				t.Fatalf("HKeys: %v", err)
			}
			vals, err := s.HVals([]byte("k"))
			if err != nil {
				t.Fatalf("HVals: %v", err)
			}
			f, v, err := s.HGetAll([]byte("k"))
			if err != nil {
				t.Fatalf("HGetAll: %v", err)
			}
			if !(n == len(keys) && len(keys) == len(vals) && len(f) == len(v) && n == len(f)) {
				t.Fatalf("size invariant violated: HLen=%d HKeys=%d HVals=%d HGetAll fields=%d values=%d",
					n, len(keys), len(vals), len(f), len(v))
			}
			for _, kb := range keys {
				exists, err := s.HExists([]byte("k"), kb)
				if err != nil {
					t.Fatalf("HExists(%q) error: %v", kb, err)
				}
				if !exists {
					t.Fatalf("HKeys returned %q but HExists==false", kb)
				}
				_, ok, err := s.HGet([]byte("k"), kb)
				if err != nil {
					t.Fatalf("HGet(%q) error: %v", kb, err)
				}
				if !ok {
					t.Fatalf("HKeys returned %q but HGet returned not-found", kb)
				}
			}
		})
	}
}

func TestHDelExpireConcurrentInvariant(t *testing.T) {
	s := store.New()
	if _, err := s.HSet([]byte("k"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
		t.Fatal(err)
	}
	const iterations = 500

	var hdelErrCount atomic.Int64
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			if _, err := s.HSet([]byte("k"), [][]byte{[]byte("f")}, [][]byte{[]byte("v")}); err != nil {
				hdelErrCount.Add(1)
				return
			}
			if _, err := s.HDel([]byte("k"), [][]byte{[]byte("f")}); err != nil {
				hdelErrCount.Add(1)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			_ = s.Expire([]byte("k"), 60*time.Second)
		}
	}()
	wg.Wait()

	if got := hdelErrCount.Load(); got != 0 {
		t.Fatalf("HSet/HDel goroutine encountered %d unexpected errors", got)
	}

	n := s.Exists([]byte("k"))
	switch n {
	case 0:
		if hl, err := s.HLen([]byte("k")); err != nil || hl != 0 {
			t.Fatalf("Exists=0 but HLen=%d err=%v", hl, err)
		}
		if ttl := s.TTL([]byte("k")); ttl != -2 {
			t.Fatalf("Exists=0 but TTL=%d (want -2)", ttl)
		}
	case 1:
		hl, err := s.HLen([]byte("k"))
		if err != nil || hl != 1 {
			t.Fatalf("Exists=1 but HLen=%d err=%v", hl, err)
		}
		ex, _ := s.HExists([]byte("k"), []byte("f"))
		if !ex {
			t.Fatal("Exists=1, HLen=1 but HExists(f)=false (torn state)")
		}
		ttl := s.TTL([]byte("k"))
		if !(ttl == -1 || (ttl >= 0 && ttl <= 60)) {
			t.Fatalf("Exists=1 TTL outside expected range: %d", ttl)
		}
	default:
		t.Fatalf("unexpected Exists value: %d", n)
	}
}
