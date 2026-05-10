package command_test

import (
	"strings"
	"testing"

	"xredis/internal/command"
	"xredis/internal/store"
)

// ---------- arity & wrong-type ----------

func TestDispatchZSetWrongArity(t *testing.T) {
	rec := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(rec))

	cases := [][][]byte{
		byteArgs("ZADD"),
		byteArgs("ZADD", "k"),
		byteArgs("ZADD", "k", "1"),               // odd args after key
		byteArgs("ZADD", "k", "1", "m", "extra"), // 1 + 3 = 4 args after ZADD ⇒ pairs not even
		byteArgs("ZREM"),
		byteArgs("ZREM", "k"),
		byteArgs("ZSCORE", "k"),
		byteArgs("ZSCORE"),
		byteArgs("ZINCRBY", "k", "1"),
		byteArgs("ZCARD"),
		byteArgs("ZRANGE", "k", "0"),
		byteArgs("ZREVRANGE", "k", "0"),
		byteArgs("ZRANGEBYSCORE", "k", "1"),
		byteArgs("ZRANK", "k"),
		byteArgs("ZPOPMIN"),
		byteArgs("ZPOPMAX"),
		byteArgs("ZPOPMIN", "k", "1", "extra"),
	}
	for _, args := range cases {
		assertDispatchErrorContains(t, dispatcher, []string{"ERR wrong number of arguments"}, args...)
	}
	if len(rec.frames) != 0 {
		t.Fatalf("wrong-arity must not append to AOF, got %d frames", len(rec.frames))
	}
}

func TestDispatchZSetWrongType(t *testing.T) {
	s := store.New()
	rec := &recordingAppender{}
	dispatcher := command.NewDispatcher(s, command.WithAppender(rec))
	s.Set([]byte("k"), []byte("hello"))

	for _, args := range [][][]byte{
		byteArgs("ZADD", "k", "1", "m"),
		byteArgs("ZREM", "k", "m"),
		byteArgs("ZSCORE", "k", "m"),
		byteArgs("ZINCRBY", "k", "1", "m"),
		byteArgs("ZCARD", "k"),
		byteArgs("ZRANGE", "k", "0", "-1"),
		byteArgs("ZREVRANGE", "k", "0", "-1"),
		byteArgs("ZRANGEBYSCORE", "k", "1", "10"),
		byteArgs("ZRANK", "k", "m"),
		byteArgs("ZPOPMIN", "k"),
		byteArgs("ZPOPMAX", "k"),
	} {
		assertDispatchErrorContains(t, dispatcher, []string{"WRONGTYPE"}, args...)
	}
	if len(rec.frames) != 0 {
		t.Fatalf("WRONGTYPE must not append to AOF, got %d frames", len(rec.frames))
	}
}

// ---------- score parsing ----------

func TestDispatchZAddInvalidFloat(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	for _, badScore := range []string{"abc", "", "nan", "NaN", "1.0a", " 1"} {
		assertDispatchErrorContains(t, d, []string{"ERR value is not a valid float"},
			byteArgs("ZADD", "k", badScore, "m")...)
	}
	if len(rec.frames) != 0 {
		t.Fatalf("invalid float must not append, got %d", len(rec.frames))
	}
}

func TestDispatchZAddRejectsInf(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))
	assertDispatchErrorContains(t, d, []string{"ERR value is not a valid float"},
		byteArgs("ZADD", "k", "inf", "m")...)
	assertDispatchErrorContains(t, d, []string{"ERR value is not a valid float"},
		byteArgs("ZADD", "k", "-inf", "m")...)
	assertDispatchErrorContains(t, d, []string{"ERR value is not a valid float"},
		byteArgs("ZADD", "k", "+inf", "m")...)
	if len(rec.frames) != 0 {
		t.Fatalf("inf rejection must not append, got %d", len(rec.frames))
	}
}

func TestDispatchZIncrByRejectsNaNDelta(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))
	assertDispatchErrorContains(t, d, []string{"ERR value is not a valid float"},
		byteArgs("ZINCRBY", "k", "nan", "m")...)
	if len(rec.frames) != 0 {
		t.Fatalf("nan delta must not append, got %d", len(rec.frames))
	}
}

func TestDispatchZRangeByScoreInvalidBound(t *testing.T) {
	d := command.NewDispatcher(store.New())
	for _, args := range [][][]byte{
		byteArgs("ZRANGEBYSCORE", "k", "abc", "1"),
		byteArgs("ZRANGEBYSCORE", "k", "1", "abc"),
		byteArgs("ZRANGEBYSCORE", "k", "(", "1"),
		byteArgs("ZRANGEBYSCORE", "k", "1", "("),
		byteArgs("ZRANGEBYSCORE", "k", "1.0 ", "10"),
	} {
		assertDispatchErrorContains(t, d, []string{"ERR min or max is not a float"}, args...)
	}
}

// ---------- AOF append rules ----------

func TestDispatchZSetAOFAppendRules(t *testing.T) {
	type frame struct {
		cmd  string
		expN int
	}
	cases := []struct {
		name      string
		ops       []frame
		expFrames [][]string
	}{
		{
			name: "ZADD new member appends, pure update does not",
			ops: []frame{
				{"ZADD k 1 m", 1},
				{"ZADD k 2 m", 0}, // pure update: NO append
			},
			expFrames: [][]string{
				{"ZADD", "k", "1", "m"},
			},
		},
		{
			name: "ZADD mixed new+update appends",
			ops: []frame{
				{"ZADD k 1 a", 1},
				{"ZADD k 2 a 3 b", 1}, // a: update, b: new ⇒ count=1, appends
			},
			expFrames: [][]string{
				{"ZADD", "k", "1", "a"},
				{"ZADD", "k", "2", "a", "3", "b"},
			},
		},
		{
			name: "ZREM hit appends, miss does not",
			ops: []frame{
				{"ZADD k 1 m", 1},
				{"ZREM k missing", 0},
				{"ZREM k m", 1},
			},
			expFrames: [][]string{
				{"ZADD", "k", "1", "m"},
				{"ZREM", "k", "m"},
			},
		},
		{
			name: "ZINCRBY always appends on success including delta=0",
			ops: []frame{
				{"ZADD k 1 m", 1},
				{"ZINCRBY k 0 m", 0},
				{"ZINCRBY k 2 m", 0},
			},
			expFrames: [][]string{
				{"ZADD", "k", "1", "m"},
				{"ZINCRBY", "k", "0", "m"},
				{"ZINCRBY", "k", "2", "m"},
			},
		},
		{
			name: "ZPOPMIN non-empty appends, empty does not",
			ops: []frame{
				{"ZADD k 1 a 2 b", 2},
				{"ZPOPMIN k", 0},     // pops a, appends "ZPOPMIN k"
				{"ZPOPMIN k 100", 0}, // pops b, appends "ZPOPMIN k 100"
				{"ZPOPMIN k", 0},     // empty, NO append
			},
			expFrames: [][]string{
				{"ZADD", "k", "1", "a", "2", "b"},
				{"ZPOPMIN", "k"},
				{"ZPOPMIN", "k", "100"},
			},
		},
		{
			name: "Read commands never append",
			ops: []frame{
				{"ZADD k 1 m", 1},
				{"ZSCORE k m", 0},
				{"ZCARD k", 0},
				{"ZRANGE k 0 -1", 0},
				{"ZREVRANGE k 0 -1", 0},
				{"ZRANGEBYSCORE k 0 10", 0},
				{"ZRANK k m", 0},
			},
			expFrames: [][]string{
				{"ZADD", "k", "1", "m"},
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := store.New()
			rec := &recordingAppender{}
			d := command.NewDispatcher(s, command.WithAppender(rec))
			for _, op := range c.ops {
				args := byteArgs(strings.Fields(op.cmd)...)
				_ = d.Dispatch(args)
			}
			assertFrames(t, rec.frames, c.expFrames...)
		})
	}
}

func TestDispatchZRemKeyUnchanged(t *testing.T) {
	s := store.New()
	rec := &recordingAppender{}
	d := command.NewDispatcher(s, command.WithAppender(rec))

	d.Dispatch(byteArgs("ZADD", "k", "1", "m"))
	rec.reset()
	d.Dispatch(byteArgs("ZREM", "k", "missing"))
	if len(rec.frames) != 0 {
		t.Fatalf("ZREM miss appended %d frames, want 0", len(rec.frames))
	}
	// Defensive assertion: m must still be present with score 1.
	if card, _ := s.ZCard([]byte("k")); card != 1 {
		t.Fatalf("post-miss ZCard=%d want 1", card)
	}
	score, ok, _ := s.ZScore([]byte("k"), []byte("m"))
	if !ok || score != 1.0 {
		t.Fatalf("post-miss ZScore(m)=(%v,%v) want (1,true)", score, ok)
	}
}

// TestDispatchZSetMissingKeyNoAOF covers the lazy-expire fall-through path:
// once the store deletes the entry on its own (via cleanup goroutine or via
// SetExpireAt with a non-future deadline), every subsequent ZSet command
// behaves as "missing key" and MUST NOT append to AOF. This test exercises
// the same dispatcher branches as a true lazy-expire would (the store-level
// expire-and-fall-through path is itself tested in store package tests).
func TestDispatchZSetMissingKeyNoAOF(t *testing.T) {
	s := store.New()
	rec := &recordingAppender{}
	d := command.NewDispatcher(s, command.WithAppender(rec))

	for _, args := range [][][]byte{
		byteArgs("ZSCORE", "missing", "m"),
		byteArgs("ZCARD", "missing"),
		byteArgs("ZRANGE", "missing", "0", "-1"),
		byteArgs("ZREVRANGE", "missing", "0", "-1"),
		byteArgs("ZRANGEBYSCORE", "missing", "0", "10"),
		byteArgs("ZRANK", "missing", "m"),
		byteArgs("ZREM", "missing", "m"),
		byteArgs("ZPOPMIN", "missing"),
		byteArgs("ZPOPMAX", "missing"),
	} {
		_ = d.Dispatch(args)
	}
	if len(rec.frames) != 0 {
		t.Fatalf("missing-key/lazy-expire reads must NOT append, got %d frames", len(rec.frames))
	}
}

// TestDispatchZRangeIndexOverflow guards the int64→int narrowing path.
// On every architecture, an input that overflows int64 itself must be
// rejected with `errInvalidInteger`. On 32-bit architectures the explicit
// MaxInt guard inside parseRangeIndex also rejects values in
// (MaxInt32, MaxInt64]; we don't assert that here because it would only
// hold on 32-bit, but the guard exists so a 32-bit build doesn't silently
// wrap a literal like "2147483648" to a negative index.
func TestDispatchZRangeIndexOverflow(t *testing.T) {
	d := command.NewDispatcher(store.New())
	const beyondInt64 = "99999999999999999999"
	for _, args := range [][][]byte{
		byteArgs("ZRANGE", "k", beyondInt64, "0"),
		byteArgs("ZRANGE", "k", "0", beyondInt64),
		byteArgs("ZREVRANGE", "k", "-"+beyondInt64, "0"),
		byteArgs("ZPOPMIN", "k", beyondInt64),
	} {
		assertDispatchErrorContains(t, d,
			[]string{"ERR value is not an integer or out of range"}, args...)
	}
}

// ---------- Cross-command score-format consistency ----------

func TestZSetScoreFormatCrossCommandConsistency(t *testing.T) {
	d := command.NewDispatcher(store.New())
	cases := []struct {
		score float64
		want  string
	}{
		{0, "0"},
		{42, "42"},
		{-1, "-1"},
		{3.14, "3.14"},
	}
	for _, c := range cases {
		// Seed via ZADD using the canonical FormatScore representation.
		_ = d.Dispatch(byteArgs("ZADD", "k", c.want, "m"))

		zscoreOut := d.Dispatch(byteArgs("ZSCORE", "k", "m"))
		if got := bulkPayload(t, zscoreOut); string(got) != c.want {
			t.Fatalf("ZSCORE = %q want %q", got, c.want)
		}
		zincrOut := d.Dispatch(byteArgs("ZINCRBY", "k", "0", "m"))
		if got := bulkPayload(t, zincrOut); string(got) != c.want {
			t.Fatalf("ZINCRBY 0 = %q want %q", got, c.want)
		}
		rangeOut := d.Dispatch(byteArgs("ZRANGE", "k", "0", "-1", "WITHSCORES"))
		scoreElement := arrayElementPayload(t, rangeOut, 1)
		if got := bulkPayload(t, scoreElement); string(got) != c.want {
			t.Fatalf("ZRANGE WITHSCORES score = %q want %q", got, c.want)
		}
		popOut := d.Dispatch(byteArgs("ZPOPMIN", "k"))
		popScore := arrayElementPayload(t, popOut, 1)
		if got := bulkPayload(t, popScore); string(got) != c.want {
			t.Fatalf("ZPOPMIN score = %q want %q", got, c.want)
		}
	}
}
