package command_test

import (
	"bytes"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"xredis/internal/command"
	"xredis/internal/resp"
	"xredis/internal/store"
)

const wrongTypeMsg = "WRONGTYPE Operation against a key holding the wrong kind of value"

func TestDispatchPing(t *testing.T) {
	dispatcher := command.NewDispatcher(store.New())

	assertDispatch(t, dispatcher, "+PONG\r\n", []byte("PING"))
	assertDispatch(t, dispatcher, "$5\r\nhello\r\n", []byte("PING"), []byte("hello"))
	assertDispatch(t, dispatcher, "+PONG\r\n", []byte("ping"))
}

func TestDispatchSetAndGet(t *testing.T) {
	dispatcher := command.NewDispatcher(store.New())

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("key"), []byte("value"))
	assertDispatch(t, dispatcher, "$5\r\nvalue\r\n", []byte("GET"), []byte("key"))
	assertDispatch(t, dispatcher, "-ERR wrong number of arguments\r\n", []byte("SET"), []byte("key"), []byte("value"), []byte("EX"), []byte("1"))
}

func TestDispatchGetMissingReturnsNullBulkString(t *testing.T) {
	dispatcher := command.NewDispatcher(store.New())

	assertDispatch(t, dispatcher, "$-1\r\n", []byte("GET"), []byte("missing"))
}

func TestDispatchDelReturnsDeletedCount(t *testing.T) {
	s := store.New()
	dispatcher := command.NewDispatcher(s)

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("key"), []byte("value"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("DEL"), []byte("key"), []byte("missing"))

	s.Set([]byte("expired"), []byte("value"))
	s.SetExpireAt([]byte("expired"), time.Unix(1, 0))

	assertDispatch(t, dispatcher, ":0\r\n", []byte("DEL"), []byte("expired"))
}

func TestDispatchExistsReturnsExistingCount(t *testing.T) {
	s := store.New()
	dispatcher := command.NewDispatcher(s)

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("key"), []byte("value"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("EXISTS"), []byte("key"), []byte("missing"))

	s.Set([]byte("expired"), []byte("value"))
	s.SetExpireAt([]byte("expired"), time.Unix(1, 0))

	assertDispatch(t, dispatcher, ":0\r\n", []byte("EXISTS"), []byte("expired"))
}

func TestDispatchExpire(t *testing.T) {
	s := store.New()
	dispatcher := command.NewDispatcher(s)

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("key"), []byte("value"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("EXPIRE"), []byte("key"), []byte("1"))
	assertDispatch(t, dispatcher, ":0\r\n", []byte("EXPIRE"), []byte("missing"), []byte("1"))

	s.Set([]byte("expired"), []byte("value"))
	s.SetExpireAt([]byte("expired"), time.Unix(1, 0))

	assertDispatch(t, dispatcher, ":0\r\n", []byte("EXPIRE"), []byte("expired"), []byte("1"))
	assertDispatch(t, dispatcher, "-ERR value is not an integer or out of range\r\n", []byte("EXPIRE"), []byte("key"), []byte("abc"))
	assertDispatch(t, dispatcher, "-ERR value is not an integer or out of range\r\n", []byte("EXPIRE"), []byte("key"), []byte("9223372036854775807"))
}

func TestDispatchExpireAllowsZeroAndNegativeSeconds(t *testing.T) {
	dispatcher := command.NewDispatcher(store.New())

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("zero"), []byte("value"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("EXPIRE"), []byte("zero"), []byte("0"))
	assertDispatch(t, dispatcher, "$-1\r\n", []byte("GET"), []byte("zero"))

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("negative"), []byte("value"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("EXPIRE"), []byte("negative"), []byte("-1"))
	assertDispatch(t, dispatcher, "$-1\r\n", []byte("GET"), []byte("negative"))

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("minint"), []byte("value"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("EXPIRE"), []byte("minint"), []byte("-9223372036854775808"))
	assertDispatch(t, dispatcher, "$-1\r\n", []byte("GET"), []byte("minint"))
}

func TestDispatchExpirePositiveDurationOverflow(t *testing.T) {
	dispatcher := command.NewDispatcher(store.New())

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("max"), []byte("value"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("EXPIRE"), []byte("max"), []byte("9223372036"))

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("overflow"), []byte("value"))
	assertDispatch(t, dispatcher, "-ERR value is not an integer or out of range\r\n", []byte("EXPIRE"), []byte("overflow"), []byte("9223372037"))
}

func TestDispatchTTL(t *testing.T) {
	dispatcher := command.NewDispatcher(store.New())

	assertDispatch(t, dispatcher, ":-2\r\n", []byte("TTL"), []byte("missing"))
	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("persisted"), []byte("value"))
	assertDispatch(t, dispatcher, ":-1\r\n", []byte("TTL"), []byte("persisted"))
	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("temporary"), []byte("value"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("EXPIRE"), []byte("temporary"), []byte("1"))

	ttl := dispatchInteger(t, dispatcher, []byte("TTL"), []byte("temporary"))
	if ttl != 0 && ttl != 1 {
		t.Fatalf("expected key with expiration TTL to be 0 or 1, got %d", ttl)
	}
}

func TestDispatchUnknownCommand(t *testing.T) {
	dispatcher := command.NewDispatcher(store.New())

	assertDispatch(t, dispatcher, "-ERR unknown command\r\n", []byte("NOPE"))
}

func TestDispatchWrongArity(t *testing.T) {
	dispatcher := command.NewDispatcher(store.New())

	tests := []struct {
		name string
		args [][]byte
	}{
		{name: "empty request", args: nil},
		{name: "PING too many args", args: byteArgs("PING", "one", "two")},
		{name: "SET missing value", args: byteArgs("SET", "key")},
		{name: "GET missing key", args: byteArgs("GET")},
		{name: "GET too many args", args: byteArgs("GET", "key", "extra")},
		{name: "DEL missing key", args: byteArgs("DEL")},
		{name: "EXISTS missing key", args: byteArgs("EXISTS")},
		{name: "EXPIRE missing seconds", args: byteArgs("EXPIRE", "key")},
		{name: "EXPIRE too many args", args: byteArgs("EXPIRE", "key", "1", "extra")},
		{name: "TTL missing key", args: byteArgs("TTL")},
		{name: "TTL too many args", args: byteArgs("TTL", "key", "extra")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertDispatch(t, dispatcher, "-ERR wrong number of arguments\r\n", tt.args...)
		})
	}
}

func TestDispatchPreservesBinarySafeKeysAndValues(t *testing.T) {
	dispatcher := command.NewDispatcher(store.New())
	key := []byte{'K', 0, 'y'}
	value := []byte{'v', 0, 'a', '\r', '\n'}

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("set"), key, value)
	assertDispatch(t, dispatcher, "$5\r\nv\x00a\r\n\r\n", []byte("GET"), key)
	assertDispatch(t, dispatcher, "$-1\r\n", []byte("GET"), []byte("k\x00y"))
}

func TestDispatchSetAppendsVerbatim(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("k"), []byte("v"))
	assertFrames(t, appender.frames, []string{"SET", "k", "v"})
}

func TestDispatchDelAppendsOnlyWhenDeleted(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("k"), []byte("v"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("DEL"), []byte("k"))
	assertDispatch(t, dispatcher, ":0\r\n", []byte("DEL"), []byte("missing"))
	assertFrames(t, appender.frames,
		[]string{"SET", "k", "v"},
		[]string{"DEL", "k"},
	)
}

func TestDispatchExpireWithPositiveSecondsRewritesAsExpireat(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(
		store.New(),
		command.WithAppender(appender),
		command.WithClock(func() time.Time { return time.Unix(1_000_000_000, 0) }),
	)

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("k"), []byte("v"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("EXPIRE"), []byte("k"), []byte("60"))
	assertFrames(t, appender.frames,
		[]string{"SET", "k", "v"},
		[]string{"EXPIREAT", "k", "1000000060"},
	)
}

func TestDispatchExpireWithZeroSecondsRewritesAsDel(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("k"), []byte("v"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("EXPIRE"), []byte("k"), []byte("0"))
	assertFrames(t, appender.frames,
		[]string{"SET", "k", "v"},
		[]string{"DEL", "k"},
	)
}

func TestDispatchExpireWithNegativeSecondsRewritesAsDel(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("k"), []byte("v"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("EXPIRE"), []byte("k"), []byte("-5"))
	assertFrames(t, appender.frames,
		[]string{"SET", "k", "v"},
		[]string{"DEL", "k"},
	)
}

func TestDispatchExpireMissingKeyDoesNotAppend(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, ":0\r\n", []byte("EXPIRE"), []byte("missing"), []byte("60"))
	if len(appender.frames) != 0 {
		t.Fatalf("expected no appended frames, got %d", len(appender.frames))
	}
}

func TestDispatchExpireInvalidIntegerDoesNotAppend(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("k"), []byte("v"))
	assertDispatch(t, dispatcher, "-ERR value is not an integer or out of range\r\n", []byte("EXPIRE"), []byte("k"), []byte("invalid"))
	assertFrames(t, appender.frames, []string{"SET", "k", "v"})
}

func TestDispatchExpireatSuccessAppendsVerbatim(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("k"), []byte("v"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("EXPIREAT"), []byte("k"), []byte("1893456000"))
	assertFrames(t, appender.frames,
		[]string{"SET", "k", "v"},
		[]string{"EXPIREAT", "k", "1893456000"},
	)
}

func TestDispatchExpireatPastTimeAppendsVerbatim(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("k"), []byte("v"))
	assertDispatch(t, dispatcher, ":1\r\n", []byte("EXPIREAT"), []byte("k"), []byte("1"))
	assertFrames(t, appender.frames,
		[]string{"SET", "k", "v"},
		[]string{"EXPIREAT", "k", "1"},
	)
}

func TestDispatchExpireatMissingKeyDoesNotAppend(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, ":0\r\n", []byte("EXPIREAT"), []byte("missing"), []byte("1893456000"))
	if len(appender.frames) != 0 {
		t.Fatalf("expected no appended frames, got %d", len(appender.frames))
	}
}

func TestDispatchExpireatInvalidIntegerDoesNotAppend(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("k"), []byte("v"))
	assertDispatch(t, dispatcher, "-ERR value is not an integer or out of range\r\n", []byte("EXPIREAT"), []byte("k"), []byte("invalid"))
	assertFrames(t, appender.frames, []string{"SET", "k", "v"})
}

func TestDispatchExpireatWrongArityDoesNotAppend(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "-ERR wrong number of arguments\r\n", []byte("EXPIREAT"), []byte("k"))
	if len(appender.frames) != 0 {
		t.Fatalf("expected no appended frames, got %d", len(appender.frames))
	}
}

func TestDispatchPingDoesNotAppend(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "+PONG\r\n", []byte("PING"))
	if len(appender.frames) != 0 {
		t.Fatalf("expected no appended frames, got %d", len(appender.frames))
	}
}

func TestDispatchGetDoesNotAppend(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "$-1\r\n", []byte("GET"), []byte("missing"))
	if len(appender.frames) != 0 {
		t.Fatalf("expected no appended frames, got %d", len(appender.frames))
	}
}

func TestDispatchExistsDoesNotAppend(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, ":0\r\n", []byte("EXISTS"), []byte("missing"))
	if len(appender.frames) != 0 {
		t.Fatalf("expected no appended frames, got %d", len(appender.frames))
	}
}

func TestDispatchTtlDoesNotAppend(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, ":-2\r\n", []byte("TTL"), []byte("missing"))
	if len(appender.frames) != 0 {
		t.Fatalf("expected no appended frames, got %d", len(appender.frames))
	}
}

func TestDispatchUnknownCommandDoesNotAppend(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "-ERR unknown command\r\n", []byte("NOPE"))
	if len(appender.frames) != 0 {
		t.Fatalf("expected no appended frames, got %d", len(appender.frames))
	}
}

func TestDispatchSetWrongArityDoesNotAppend(t *testing.T) {
	appender := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "-ERR wrong number of arguments\r\n", []byte("SET"), []byte("k"))
	if len(appender.frames) != 0 {
		t.Fatalf("expected no appended frames, got %d", len(appender.frames))
	}
}

func TestDispatchAppendFailureNonStrictReturnsSuccess(t *testing.T) {
	appender := &recordingAppender{
		appendErr: errors.New("disk full"),
	}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("k"), []byte("v"))
	assertDispatch(t, dispatcher, "+OK\r\n", []byte("SET"), []byte("k2"), []byte("v2"))
}

func TestDispatchAppendFailureStrictReturnsError(t *testing.T) {
	appender := &recordingAppender{
		appendErr: errors.New("disk full"),
		strict:    true,
	}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(appender))

	assertDispatchErrorContains(t, dispatcher, []string{"ERR aof:", "disk full"}, []byte("SET"), []byte("k"), []byte("v"))
	assertDispatch(t, dispatcher, "$1\r\nv\r\n", []byte("GET"), []byte("k"))
}

func TestDispatchHSet(t *testing.T) {
	dispatcher := command.NewDispatcher(store.New())

	out := dispatcher.Dispatch([][]byte{[]byte("HSET"), []byte("h"), []byte("f"), []byte("v")})
	if out.IsError() {
		t.Fatalf("unexpected error: %s", out.ErrorMessage())
	}
	if !out.IsInteger() || out.IntegerValue() != 1 {
		t.Fatalf("expected :1, got integer=%d", out.IntegerValue())
	}
}

func TestDispatchHSetWrongArity(t *testing.T) {
	dispatcher := command.NewDispatcher(store.New())
	cases := [][][]byte{
		{[]byte("HSET")},
		{[]byte("HSET"), []byte("h")},
		{[]byte("HSET"), []byte("h"), []byte("f")},
		{[]byte("HSET"), []byte("h"), []byte("f1"), []byte("v1"), []byte("f2")},
	}

	for _, args := range cases {
		out := dispatcher.Dispatch(args)
		if !out.IsError() {
			t.Fatalf("expected error for %q", args)
		}
		if !strings.Contains(out.ErrorMessage(), "wrong number of arguments") {
			t.Fatalf("expected wrong-arity, got %q", out.ErrorMessage())
		}
	}
}

func TestDispatchHSetDuplicateFieldCountsOnce(t *testing.T) {
	dispatcher := command.NewDispatcher(store.New())

	out := dispatcher.Dispatch([][]byte{
		[]byte("HSET"), []byte("h"),
		[]byte("f"), []byte("v1"),
		[]byte("f"), []byte("v2"),
	})
	if out.IsError() {
		t.Fatalf("unexpected error: %s", out.ErrorMessage())
	}
	if !out.IsInteger() || out.IntegerValue() != 1 {
		t.Fatalf("expected :1 (newly created), got %v", out.IntegerValue())
	}

	assertDispatch(t, dispatcher, "$2\r\nv2\r\n", []byte("HGET"), []byte("h"), []byte("f"))
}

func TestDispatchHashCommandsWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	dispatcher := command.NewDispatcher(s)
	cases := [][][]byte{
		{[]byte("HSET"), []byte("k"), []byte("f"), []byte("v")},
		{[]byte("HGET"), []byte("k"), []byte("f")},
		{[]byte("HDEL"), []byte("k"), []byte("f")},
		{[]byte("HEXISTS"), []byte("k"), []byte("f")},
		{[]byte("HLEN"), []byte("k")},
		{[]byte("HKEYS"), []byte("k")},
		{[]byte("HVALS"), []byte("k")},
		{[]byte("HGETALL"), []byte("k")},
		{[]byte("HMGET"), []byte("k"), []byte("f")},
	}

	for _, args := range cases {
		out := dispatcher.Dispatch(args)
		if !out.IsError() {
			t.Fatalf("expected -WRONGTYPE for %q, got non-error", args[0])
		}
		if out.ErrorMessage() != wrongTypeMsg {
			t.Fatalf("got %q want %q for %q", out.ErrorMessage(), wrongTypeMsg, args[0])
		}
	}
}

func TestDispatchHSetAppendsVerbatim(t *testing.T) {
	rec := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(rec))

	dispatcher.Dispatch([][]byte{[]byte("HSET"), []byte("h"), []byte("f"), []byte("v")})
	assertFrames(t, rec.frames, []string{"HSET", "h", "f", "v"})
}

func TestDispatchHDelAppendsOnlyWhenDeleted(t *testing.T) {
	rec := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(rec))

	dispatcher.Dispatch([][]byte{[]byte("HSET"), []byte("h"), []byte("f"), []byte("v")})
	rec.frames = nil

	out := dispatcher.Dispatch([][]byte{[]byte("HDEL"), []byte("h"), []byte("missing")})
	if out.IsError() {
		t.Fatalf("unexpected error: %s", out.ErrorMessage())
	}
	if len(rec.frames) != 0 {
		t.Fatalf("expected no append on missing field, got %d", len(rec.frames))
	}

	dispatcher.Dispatch([][]byte{[]byte("HDEL"), []byte("h"), []byte("f")})
	assertFrames(t, rec.frames, []string{"HDEL", "h", "f"})
}

func TestDispatchHashReadsNeverAppend(t *testing.T) {
	rec := &recordingAppender{}
	dispatcher := command.NewDispatcher(store.New(), command.WithAppender(rec))

	dispatcher.Dispatch([][]byte{[]byte("HSET"), []byte("h"), []byte("f"), []byte("v")})
	rec.frames = nil

	reads := [][][]byte{
		{[]byte("HGET"), []byte("h"), []byte("f")},
		{[]byte("HEXISTS"), []byte("h"), []byte("f")},
		{[]byte("HLEN"), []byte("h")},
		{[]byte("HKEYS"), []byte("h")},
		{[]byte("HVALS"), []byte("h")},
		{[]byte("HGETALL"), []byte("h")},
		{[]byte("HMGET"), []byte("h"), []byte("f")},
	}

	for _, args := range reads {
		dispatcher.Dispatch(args)
	}
	if len(rec.frames) != 0 {
		t.Fatalf("read commands appended %d frames", len(rec.frames))
	}
}

func TestDispatchGetReturnsWrongTypeForHash(t *testing.T) {
	s := store.New()
	dispatcher := command.NewDispatcher(s)
	dispatcher.Dispatch([][]byte{[]byte("HSET"), []byte("h"), []byte("f"), []byte("v")})

	out := dispatcher.Dispatch([][]byte{[]byte("GET"), []byte("h")})
	if !out.IsError() {
		t.Fatal("expected error")
	}
	if out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %q want %q", out.ErrorMessage(), wrongTypeMsg)
	}
}

func TestDispatchLPushHappyAppends(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, ":2\r\n", []byte("LPUSH"), []byte("k"), []byte("a"), []byte("b"))
	assertFrames(t, rec.frames, []string{"LPUSH", "k", "a", "b"})
}

func TestDispatchLPushWrongArity(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, "-ERR wrong number of arguments\r\n", []byte("LPUSH"), []byte("k"))
	if len(rec.frames) != 0 {
		t.Fatalf("expected no append, got %d frames", len(rec.frames))
	}
}

func TestDispatchLPushWrongType(t *testing.T) {
	rec := &recordingAppender{}
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s, command.WithAppender(rec))

	out := d.Dispatch([][]byte{[]byte("LPUSH"), []byte("k"), []byte("x")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
	if len(rec.frames) != 0 {
		t.Fatal("expected no append on wrong type")
	}
}

func TestDispatchRPushHappyAppends(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, ":2\r\n", []byte("RPUSH"), []byte("k"), []byte("a"), []byte("b"))
	assertFrames(t, rec.frames, []string{"RPUSH", "k", "a", "b"})
}

func TestDispatchRPushWrongArity(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, "-ERR wrong number of arguments\r\n", []byte("RPUSH"), []byte("k"))
	if len(rec.frames) != 0 {
		t.Fatalf("expected no append, got %d frames", len(rec.frames))
	}
}

func TestDispatchRPushWrongType(t *testing.T) {
	rec := &recordingAppender{}
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s, command.WithAppender(rec))

	out := d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("x")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
	if len(rec.frames) != 0 {
		t.Fatal("expected no append on wrong type")
	}
}

func TestDispatchLPopHappyAppends(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("a"), []byte("b")})
	rec.frames = nil

	assertDispatch(t, d, "$1\r\na\r\n", []byte("LPOP"), []byte("k"))
	assertFrames(t, rec.frames, []string{"LPOP", "k"})
}

func TestDispatchLPopWrongArity(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, "-ERR wrong number of arguments\r\n", []byte("LPOP"))
	if len(rec.frames) != 0 {
		t.Fatalf("expected no append, got %d frames", len(rec.frames))
	}
}

func TestDispatchLPopWrongType(t *testing.T) {
	rec := &recordingAppender{}
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s, command.WithAppender(rec))

	out := d.Dispatch([][]byte{[]byte("LPOP"), []byte("k")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
	if len(rec.frames) != 0 {
		t.Fatal("expected no append on wrong type")
	}
}

func TestDispatchLPopEmptyDoesNotAppend(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, "$-1\r\n", []byte("LPOP"), []byte("missingkey"))
	if len(rec.frames) != 0 {
		t.Fatalf("expected no append, got %d frames", len(rec.frames))
	}
}

func TestDispatchRPopEmptyDoesNotAppend(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, "$-1\r\n", []byte("RPOP"), []byte("missingkey"))
	if len(rec.frames) != 0 {
		t.Fatalf("expected no append, got %d frames", len(rec.frames))
	}
}

func TestDispatchRPopHappyAppends(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("a"), []byte("b")})
	rec.frames = nil

	assertDispatch(t, d, "$1\r\nb\r\n", []byte("RPOP"), []byte("k"))
	assertFrames(t, rec.frames, []string{"RPOP", "k"})
}

func TestDispatchRPopWrongArity(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, "-ERR wrong number of arguments\r\n", []byte("RPOP"), []byte("k"), []byte("extra"))
	if len(rec.frames) != 0 {
		t.Fatalf("expected no append, got %d frames", len(rec.frames))
	}
}

func TestDispatchRPopWrongType(t *testing.T) {
	rec := &recordingAppender{}
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s, command.WithAppender(rec))

	out := d.Dispatch([][]byte{[]byte("RPOP"), []byte("k")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
	if len(rec.frames) != 0 {
		t.Fatal("expected no append on wrong type")
	}
}

func TestDispatchLLenHappy(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("a"), []byte("b")})
	rec.frames = nil

	assertDispatch(t, d, ":2\r\n", []byte("LLEN"), []byte("k"))
	if len(rec.frames) != 0 {
		t.Fatalf("LLEN must not append, got %d frames", len(rec.frames))
	}
}

func TestDispatchLLenWrongArity(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, "-ERR wrong number of arguments\r\n", []byte("LLEN"))
	if len(rec.frames) != 0 {
		t.Fatalf("expected no append, got %d frames", len(rec.frames))
	}
}

func TestDispatchLLenWrongType(t *testing.T) {
	rec := &recordingAppender{}
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s, command.WithAppender(rec))

	out := d.Dispatch([][]byte{[]byte("LLEN"), []byte("k")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
	if len(rec.frames) != 0 {
		t.Fatal("expected no append on wrong type")
	}
}

func TestDispatchListReadsNeverAppend(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("x")})
	rec.frames = nil

	d.Dispatch([][]byte{[]byte("LLEN"), []byte("k")})
	d.Dispatch([][]byte{[]byte("LRANGE"), []byte("k"), []byte("0"), []byte("-1")})
	d.Dispatch([][]byte{[]byte("LINDEX"), []byte("k"), []byte("0")})
	if len(rec.frames) != 0 {
		t.Fatalf("read commands must not append, got %d frames", len(rec.frames))
	}
}

func TestDispatchLRangeHappy(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("1"), []byte("2"), []byte("3")})
	rec.frames = nil

	assertDispatch(t, d, "*3\r\n$1\r\n1\r\n$1\r\n2\r\n$1\r\n3\r\n", []byte("LRANGE"), []byte("k"), []byte("0"), []byte("-1"))
	if len(rec.frames) != 0 {
		t.Fatalf("LRANGE must not append, got %d frames", len(rec.frames))
	}
}

func TestDispatchLRangeWrongArity(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, "-ERR wrong number of arguments\r\n", []byte("LRANGE"), []byte("k"), []byte("0"))
	if len(rec.frames) != 0 {
		t.Fatalf("expected no append, got %d frames", len(rec.frames))
	}
}

func TestDispatchLRangeWrongType(t *testing.T) {
	rec := &recordingAppender{}
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s, command.WithAppender(rec))

	out := d.Dispatch([][]byte{[]byte("LRANGE"), []byte("k"), []byte("0"), []byte("-1")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
	if len(rec.frames) != 0 {
		t.Fatal("expected no append on wrong type")
	}
}

func TestDispatchLRangeInvalidIntegerStart(t *testing.T) {
	d := command.NewDispatcher(store.New())
	assertDispatch(t, d, "-ERR value is not an integer or out of range\r\n",
		[]byte("LRANGE"), []byte("k"), []byte("abc"), []byte("0"))
}

func TestDispatchLRangeInvalidIntegerStop(t *testing.T) {
	d := command.NewDispatcher(store.New())
	assertDispatch(t, d, "-ERR value is not an integer or out of range\r\n",
		[]byte("LRANGE"), []byte("k"), []byte("0"), []byte("abc"))
}

func TestDispatchLIndexHappy(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("z")})
	rec.frames = nil

	assertDispatch(t, d, "$1\r\nz\r\n", []byte("LINDEX"), []byte("k"), []byte("0"))
	if len(rec.frames) != 0 {
		t.Fatalf("LINDEX must not append, got %d frames", len(rec.frames))
	}
}

func TestDispatchLIndexNull(t *testing.T) {
	d := command.NewDispatcher(store.New())
	assertDispatch(t, d, "$-1\r\n", []byte("LINDEX"), []byte("k"), []byte("99"))
}

func TestDispatchLIndexWrongArity(t *testing.T) {
	d := command.NewDispatcher(store.New())
	assertDispatch(t, d, "-ERR wrong number of arguments\r\n", []byte("LINDEX"), []byte("k"))
}

func TestDispatchLIndexWrongType(t *testing.T) {
	rec := &recordingAppender{}
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s, command.WithAppender(rec))

	out := d.Dispatch([][]byte{[]byte("LINDEX"), []byte("k"), []byte("0")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
	if len(rec.frames) != 0 {
		t.Fatal("expected no append on wrong type")
	}
}

func TestDispatchLIndexInvalidInteger(t *testing.T) {
	d := command.NewDispatcher(store.New())
	assertDispatch(t, d, "-ERR value is not an integer or out of range\r\n",
		[]byte("LINDEX"), []byte("k"), []byte("notint"))
}

func TestDispatchLSetHappyAppends(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("a")})
	rec.frames = nil

	assertDispatch(t, d, "+OK\r\n", []byte("LSET"), []byte("k"), []byte("0"), []byte("z"))
	assertFrames(t, rec.frames, []string{"LSET", "k", "0", "z"})
}

func TestDispatchLSetWrongArity(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, "-ERR wrong number of arguments\r\n", []byte("LSET"), []byte("k"), []byte("0"))
	if len(rec.frames) != 0 {
		t.Fatalf("expected no append, got %d frames", len(rec.frames))
	}
}

func TestDispatchLSetWrongType(t *testing.T) {
	rec := &recordingAppender{}
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s, command.WithAppender(rec))

	out := d.Dispatch([][]byte{[]byte("LSET"), []byte("k"), []byte("0"), []byte("z")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
	if len(rec.frames) != 0 {
		t.Fatal("expected no append on wrong type")
	}
}

func TestDispatchLSetWrongTypeExactMatch(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s)

	out := d.Dispatch([][]byte{[]byte("LSET"), []byte("k"), []byte("0"), []byte("z")})
	if !out.IsError() {
		t.Fatal("expected error")
	}
	if out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %q want %q", out.ErrorMessage(), wrongTypeMsg)
	}
}

func TestDispatchLSetMissingKey(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	out := d.Dispatch([][]byte{[]byte("LSET"), []byte("absent"), []byte("0"), []byte("v")})
	if !out.IsError() || out.ErrorMessage() != "ERR no such key" {
		t.Fatalf("got %q want %q", out.ErrorMessage(), "ERR no such key")
	}
	if len(rec.frames) != 0 {
		t.Fatal("expected no append")
	}
}

func TestDispatchLSetOutOfRange(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("only")})
	rec.frames = nil

	out := d.Dispatch([][]byte{[]byte("LSET"), []byte("k"), []byte("9"), []byte("v")})
	if !out.IsError() || out.ErrorMessage() != "ERR index out of range" {
		t.Fatalf("got %q want %q", out.ErrorMessage(), "ERR index out of range")
	}
	if len(rec.frames) != 0 {
		t.Fatal("expected no append")
	}
}

func TestDispatchLSetInvalidIndex(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("a")})
	rec.frames = nil

	assertDispatch(t, d, "-ERR value is not an integer or out of range\r\n",
		[]byte("LSET"), []byte("k"), []byte("nope"), []byte("v"))
	if len(rec.frames) != 0 {
		t.Fatal("expected no append")
	}
}

func TestDispatchLSetNoOpStillAppends(t *testing.T) {
	appender := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(appender))

	_ = d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("v")})
	appender.frames = nil

	out := d.Dispatch([][]byte{[]byte("LSET"), []byte("k"), []byte("0"), []byte("v")})

	var buf bytes.Buffer
	if err := resp.Encode(&buf, out); err != nil {
		t.Fatalf("encode: %v", err)
	}
	if got, want := buf.String(), "+OK\r\n"; got != want {
		t.Fatalf("expected %q got %q", want, got)
	}

	assertFrames(t, appender.frames, []string{"LSET", "k", "0", "v"})
}

func TestDispatchLRemHappyAppends(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("x"), []byte("x"), []byte("y")})
	rec.frames = nil

	assertDispatch(t, d, ":2\r\n", []byte("LREM"), []byte("k"), []byte("2"), []byte("x"))
	assertFrames(t, rec.frames, []string{"LREM", "k", "2", "x"})
}

func TestDispatchLRemWrongArity(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, "-ERR wrong number of arguments\r\n", []byte("LREM"), []byte("k"), []byte("1"))
	if len(rec.frames) != 0 {
		t.Fatalf("expected no append, got %d frames", len(rec.frames))
	}
}

func TestDispatchLRemWrongType(t *testing.T) {
	rec := &recordingAppender{}
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s, command.WithAppender(rec))

	out := d.Dispatch([][]byte{[]byte("LREM"), []byte("k"), []byte("1"), []byte("x")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
	if len(rec.frames) != 0 {
		t.Fatal("expected no append on wrong type")
	}
}

func TestDispatchLRemZeroDoesNotAppend(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, ":0\r\n", []byte("LREM"), []byte("k"), []byte("1"), []byte("x"))
	if len(rec.frames) != 0 {
		t.Fatalf("expected no append, got %d", len(rec.frames))
	}
}

func TestDispatchLRemInvalidCount(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("a")})
	rec.frames = nil

	assertDispatch(t, d, "-ERR value is not an integer or out of range\r\n",
		[]byte("LREM"), []byte("k"), []byte("bad"), []byte("x"))
	if len(rec.frames) != 0 {
		t.Fatal("expected no append")
	}
}

func TestDispatchLRemSignedCountThrough(t *testing.T) {
	d := command.NewDispatcher(store.New())

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("x"), []byte("A"), []byte("x")})

	assertDispatch(t, d, ":1\r\n", []byte("LREM"), []byte("k"), []byte("-1"), []byte("x"))
	assertDispatch(t, d, "*2\r\n$1\r\nx\r\n$1\r\nA\r\n", []byte("LRANGE"), []byte("k"), []byte("0"), []byte("-1"))

	d = command.NewDispatcher(store.New())
	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k2"), []byte("x"), []byte("x")})
	assertDispatch(t, d, ":2\r\n", []byte("LREM"), []byte("k2"), []byte("0"), []byte("x"))
	assertDispatch(t, d, ":0\r\n", []byte("LLEN"), []byte("k2"))

	d = command.NewDispatcher(store.New())
	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k3"), []byte("a"), []byte("b"), []byte("c")})
	assertDispatch(t, d, ":0\r\n", []byte("LREM"), []byte("k3"), []byte("5"), []byte("missing"))
}

func TestDispatchLRemCountZeroAppendsWhenRemoved(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k"), []byte("x"), []byte("x")})
	rec.frames = nil

	assertDispatch(t, d, ":2\r\n", []byte("LREM"), []byte("k"), []byte("0"), []byte("x"))
	assertFrames(t, rec.frames, []string{"LREM", "k", "0", "x"})

	d = command.NewDispatcher(store.New())
	d.Dispatch([][]byte{[]byte("RPUSH"), []byte("k4"), []byte("x"), []byte("A"), []byte("x"), []byte("B")})
	assertDispatch(t, d, ":2\r\n", []byte("LREM"), []byte("k4"), []byte("5"), []byte("x"))
	assertDispatch(t, d, "*2\r\n$1\r\nA\r\n$1\r\nB\r\n", []byte("LRANGE"), []byte("k4"), []byte("0"), []byte("-1"))
}

func TestDispatchSAddHappy(t *testing.T) {
	d := command.NewDispatcher(store.New())

	assertDispatch(t, d, ":3\r\n", []byte("SADD"), []byte("k"), []byte("a"), []byte("b"), []byte("c"))
	assertDispatch(t, d, ":1\r\n", []byte("SADD"), []byte("k"), []byte("a"), []byte("b"), []byte("d"))
	assertDispatch(t, d, ":4\r\n", []byte("SCARD"), []byte("k"))
}

func TestDispatchSetCommandsWrongArity(t *testing.T) {
	d := command.NewDispatcher(store.New())
	wantErr := "-ERR wrong number of arguments\r\n"

	tests := []struct {
		name string
		args [][]byte
	}{
		{"SADD", byteArgs("SADD", "k")},
		{"SREM", byteArgs("SREM", "k")},
		{"SMEMBERS", byteArgs("SMEMBERS")},
		{"SISMEMBER", byteArgs("SISMEMBER", "k")},
		{"SCARD", byteArgs("SCARD")},
		{"SUNION", byteArgs("SUNION")},
		{"SINTER", byteArgs("SINTER")},
		{"SDIFF", byteArgs("SDIFF")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertDispatch(t, d, wantErr, tt.args...)
		})
	}

	d2 := command.NewDispatcher(store.New())
	assertDispatch(t, d2, ":1\r\n", []byte("SADD"), []byte("k"), []byte("m"))
	assertDispatch(t, d2, ":0\r\n", []byte("SREM"), []byte("k"), []byte("x"))
	assertDispatch(t, d2, "*1\r\n$1\r\nm\r\n", []byte("SMEMBERS"), []byte("k"))
	assertDispatch(t, d2, ":1\r\n", []byte("SISMEMBER"), []byte("k"), []byte("m"))
	assertDispatch(t, d2, ":1\r\n", []byte("SCARD"), []byte("k"))
	assertDispatch(t, d2, "*0\r\n", []byte("SUNION"), []byte("missing_only"))
	assertDispatch(t, d2, "*0\r\n", []byte("SINTER"), []byte("missing_only"))
	assertDispatch(t, d2, "*0\r\n", []byte("SDIFF"), []byte("missing_only"))
}

func TestDispatchSAddOnStringWrongType(t *testing.T) {
	d := command.NewDispatcher(store.New())

	assertDispatch(t, d, "+OK\r\n", []byte("SET"), []byte("k"), []byte("v"))
	out := encodeValue(t, d.Dispatch([][]byte{[]byte("SADD"), []byte("k"), []byte("m")}))
	if want := "-" + wrongTypeMsg + "\r\n"; out != want {
		t.Fatalf("expected %q, got %q", want, out)
	}
}

func TestDispatchSetCommandsWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s)

	cases := [][][]byte{
		{[]byte("SADD"), []byte("k"), []byte("m")},
		{[]byte("SREM"), []byte("k"), []byte("m")},
		{[]byte("SMEMBERS"), []byte("k")},
		{[]byte("SISMEMBER"), []byte("k"), []byte("m")},
		{[]byte("SCARD"), []byte("k")},
		{[]byte("SUNION"), []byte("k")},
		{[]byte("SINTER"), []byte("k")},
		{[]byte("SDIFF"), []byte("k")},
	}

	for _, args := range cases {
		out := d.Dispatch(args)
		if !out.IsError() {
			t.Fatalf("expected error for %q", args[0])
		}
		if out.ErrorMessage() != wrongTypeMsg {
			t.Fatalf("got %q want %q for %q", out.ErrorMessage(), wrongTypeMsg, args[0])
		}
	}
}

func TestDispatchSAddNoChangeDoesNotAppend(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, ":2\r\n", []byte("SADD"), []byte("k"), []byte("a"), []byte("b"))
	assertDispatch(t, d, ":0\r\n", []byte("SADD"), []byte("k"), []byte("a"), []byte("b"))

	assertFrames(t, rec.frames, []string{"SADD", "k", "a", "b"})
}

func TestDispatchSAddVerbatimAppendIncludesNoOpMembers(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, ":1\r\n", []byte("SADD"), []byte("k"), []byte("a"))
	assertDispatch(t, d, ":2\r\n", []byte("SADD"), []byte("k"), []byte("a"), []byte("b"), []byte("c"))

	assertFrames(t, rec.frames,
		[]string{"SADD", "k", "a"},
		[]string{"SADD", "k", "a", "b", "c"},
	)
}

func TestDispatchSRemHappy(t *testing.T) {
	d := command.NewDispatcher(store.New())

	assertDispatch(t, d, ":3\r\n", []byte("SADD"), []byte("k"), []byte("a"), []byte("b"), []byte("c"))
	assertDispatch(t, d, ":1\r\n", []byte("SREM"), []byte("k"), []byte("b"))
}

func TestDispatchSRemMissingMembers(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, ":1\r\n", []byte("SADD"), []byte("k"), []byte("a"))
	rec.frames = nil

	assertDispatch(t, d, ":0\r\n", []byte("SREM"), []byte("k"), []byte("b"), []byte("c"))
	if len(rec.frames) != 0 {
		t.Fatalf("expected no frames for no-op SREM, got %d", len(rec.frames))
	}
}

func TestDispatchSRemEmptiesDeletesKey(t *testing.T) {
	rec := &recordingAppender{}
	d := command.NewDispatcher(store.New(), command.WithAppender(rec))

	assertDispatch(t, d, ":1\r\n", []byte("SADD"), []byte("k"), []byte("a"))
	assertDispatch(t, d, ":1\r\n", []byte("SREM"), []byte("k"), []byte("a"))
	assertDispatch(t, d, ":0\r\n", []byte("EXISTS"), []byte("k"))

	assertFrames(t, rec.frames,
		[]string{"SADD", "k", "a"},
		[]string{"SREM", "k", "a"},
	)
}

func TestDispatchSRemWrongType(t *testing.T) {
	rec := &recordingAppender{}
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s, command.WithAppender(rec))

	out := d.Dispatch([][]byte{[]byte("SREM"), []byte("k"), []byte("m")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
	if len(rec.frames) != 0 {
		t.Fatalf("expected no frames, got %d", len(rec.frames))
	}
}

func TestDispatchSMembersHappy(t *testing.T) {
	d := command.NewDispatcher(store.New())

	assertDispatch(t, d, ":3\r\n", []byte("SADD"), []byte("k"), []byte("a"), []byte("b"), []byte("c"))

	want := map[string]struct{}{"a": {}, "b": {}, "c": {}}
	assertSetReplyEquals(t, d, want, []byte("SMEMBERS"), []byte("k"))
}

func TestDispatchSMembersMissing(t *testing.T) {
	d := command.NewDispatcher(store.New())

	assertDispatch(t, d, "*0\r\n", []byte("SMEMBERS"), []byte("missing"))
}

func TestDispatchSMembersWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s)

	out := d.Dispatch([][]byte{[]byte("SMEMBERS"), []byte("k")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
}

func TestDispatchSIsMemberHit(t *testing.T) {
	d := command.NewDispatcher(store.New())

	assertDispatch(t, d, ":1\r\n", []byte("SADD"), []byte("k"), []byte("m"))
	assertDispatch(t, d, ":1\r\n", []byte("SISMEMBER"), []byte("k"), []byte("m"))
}

func TestDispatchSIsMemberMiss(t *testing.T) {
	d := command.NewDispatcher(store.New())

	assertDispatch(t, d, ":1\r\n", []byte("SADD"), []byte("k"), []byte("m"))
	assertDispatch(t, d, ":0\r\n", []byte("SISMEMBER"), []byte("k"), []byte("x"))
}

func TestDispatchSIsMemberMissingKey(t *testing.T) {
	d := command.NewDispatcher(store.New())

	assertDispatch(t, d, ":0\r\n", []byte("SISMEMBER"), []byte("missing"), []byte("m"))
}

func TestDispatchSIsMemberWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s)

	out := d.Dispatch([][]byte{[]byte("SISMEMBER"), []byte("k"), []byte("m")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
}

func TestDispatchSCardHappy(t *testing.T) {
	d := command.NewDispatcher(store.New())

	assertDispatch(t, d, ":2\r\n", []byte("SADD"), []byte("k"), []byte("a"), []byte("b"))
	assertDispatch(t, d, ":2\r\n", []byte("SCARD"), []byte("k"))
}

func TestDispatchSCardMissing(t *testing.T) {
	d := command.NewDispatcher(store.New())

	assertDispatch(t, d, ":0\r\n", []byte("SCARD"), []byte("missing"))
}

func TestDispatchSCardWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("k"), []byte("v"))
	d := command.NewDispatcher(s)

	out := d.Dispatch([][]byte{[]byte("SCARD"), []byte("k")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v", out.ErrorMessage())
	}
}

func TestDispatchSUnionTwoSets(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("s1"), [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("s2"), [][]byte{[]byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	d := command.NewDispatcher(s)

	want := map[string]struct{}{"a": {}, "b": {}, "c": {}}
	assertSetReplyEquals(t, d, want, []byte("SUNION"), []byte("s1"), []byte("s2"))
}

func TestDispatchSUnionWrongTypeAtFirstMiddleLast(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("set1"), [][]byte{[]byte("x")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("set2"), [][]byte{[]byte("y")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("set3"), [][]byte{[]byte("z")}); err != nil {
		t.Fatal(err)
	}
	s.Set([]byte("bad1"), []byte("v"))
	s.Set([]byte("bad2"), []byte("v"))
	s.Set([]byte("bad3"), []byte("v"))

	cases := [][][]byte{
		{[]byte("SUNION"), []byte("bad1"), []byte("set2"), []byte("set3")},
		{[]byte("SUNION"), []byte("set1"), []byte("bad2"), []byte("set3")},
		{[]byte("SUNION"), []byte("set1"), []byte("set2"), []byte("bad3")},
	}

	for _, args := range cases {
		rec := &recordingAppender{}
		d := command.NewDispatcher(s, command.WithAppender(rec))

		out := d.Dispatch(args)
		if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
			t.Fatalf("args=%v got %#v", args, out.ErrorMessage())
		}
		if len(rec.frames) != 0 {
			t.Fatalf("expected 0 frames for read cmd, got %d", len(rec.frames))
		}
	}
}

func TestDispatchSInterTwoSets(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("s1"), [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("s2"), [][]byte{[]byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	d := command.NewDispatcher(s)

	want := map[string]struct{}{"b": {}}
	assertSetReplyEquals(t, d, want, []byte("SINTER"), []byte("s1"), []byte("s2"))
}

func TestDispatchSInterWrongTypeAtFirstMiddleLast(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("set1"), [][]byte{[]byte("x")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("set2"), [][]byte{[]byte("y")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("set3"), [][]byte{[]byte("z")}); err != nil {
		t.Fatal(err)
	}
	s.Set([]byte("bad1"), []byte("v"))
	s.Set([]byte("bad2"), []byte("v"))
	s.Set([]byte("bad3"), []byte("v"))

	cases := [][][]byte{
		{[]byte("SINTER"), []byte("bad1"), []byte("set2"), []byte("set3")},
		{[]byte("SINTER"), []byte("set1"), []byte("bad2"), []byte("set3")},
		{[]byte("SINTER"), []byte("set1"), []byte("set2"), []byte("bad3")},
	}

	for _, args := range cases {
		rec := &recordingAppender{}
		d := command.NewDispatcher(s, command.WithAppender(rec))

		out := d.Dispatch(args)
		if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
			t.Fatalf("args=%v got %#v", args, out.ErrorMessage())
		}
		if len(rec.frames) != 0 {
			t.Fatalf("expected 0 frames for read cmd, got %d", len(rec.frames))
		}
	}
}

func TestDispatchSInterMissingThenWrongType(t *testing.T) {
	s := store.New()
	s.Set([]byte("string_key"), []byte("v"))
	rec := &recordingAppender{}
	d := command.NewDispatcher(s, command.WithAppender(rec))

	out := d.Dispatch([][]byte{[]byte("SINTER"), []byte("missing"), []byte("string_key")})
	if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
		t.Fatalf("got %#v want WRONGTYPE", out.ErrorMessage())
	}
	if len(rec.frames) != 0 {
		t.Fatalf("expected 0 AOF frames for SINTER read failure, got %d", len(rec.frames))
	}
}

func TestDispatchSetMultiKeySingleKeyHappy(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("k"), [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	d := command.NewDispatcher(s)

	want := map[string]struct{}{"a": {}, "b": {}}
	assertSetReplyEquals(t, d, want, []byte("SUNION"), []byte("k"))
	assertSetReplyEquals(t, d, want, []byte("SINTER"), []byte("k"))
	assertSetReplyEquals(t, d, want, []byte("SDIFF"), []byte("k"))
}

func TestDispatchSDiffTwoSets(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("s1"), [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("s2"), [][]byte{[]byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	d := command.NewDispatcher(s)

	want := map[string]struct{}{"a": {}}
	assertSetReplyEquals(t, d, want, []byte("SDIFF"), []byte("s1"), []byte("s2"))
}

func TestDispatchSDiffWrongTypeAtFirstMiddleLast(t *testing.T) {
	s := store.New()
	if _, err := s.SAdd([]byte("set1"), [][]byte{[]byte("x")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("set2"), [][]byte{[]byte("y")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SAdd([]byte("set3"), [][]byte{[]byte("z")}); err != nil {
		t.Fatal(err)
	}
	s.Set([]byte("bad1"), []byte("v"))
	s.Set([]byte("bad2"), []byte("v"))
	s.Set([]byte("bad3"), []byte("v"))

	cases := [][][]byte{
		{[]byte("SDIFF"), []byte("bad1"), []byte("set2"), []byte("set3")},
		{[]byte("SDIFF"), []byte("set1"), []byte("bad2"), []byte("set3")},
		{[]byte("SDIFF"), []byte("set1"), []byte("set2"), []byte("bad3")},
	}

	for _, args := range cases {
		rec := &recordingAppender{}
		d := command.NewDispatcher(s, command.WithAppender(rec))

		out := d.Dispatch(args)
		if !out.IsError() || out.ErrorMessage() != wrongTypeMsg {
			t.Fatalf("args=%v got %#v", args, out.ErrorMessage())
		}
		if len(rec.frames) != 0 {
			t.Fatalf("expected 0 frames for read cmd, got %d", len(rec.frames))
		}
	}
}

// parseFlatBulkArrayToStringSet decodes an encoded RESP flat-bulk array into a
// string set for order-insensitive equality assertions. Also returns the array
// element count from the RESP header (detects accidental duplicate elements).
func parseFlatBulkArrayToStringSet(t *testing.T, encoded string) (map[string]struct{}, int) {
	t.Helper()
	if len(encoded) < 4 || encoded[0] != '*' {
		t.Fatalf("expected RESP array, got %q", encoded)
	}
	numEndRel := strings.Index(encoded[1:], "\r\n")
	if numEndRel < 0 {
		t.Fatalf("malformed array header in %q", encoded)
	}
	numEnd := 1 + numEndRel
	n, err := strconv.Atoi(encoded[1:numEnd])
	if err != nil {
		t.Fatalf("parse array length: %v", err)
	}
	pos := numEnd + 2

	set := make(map[string]struct{}, n)
	for i := 0; i < n; i++ {
		if pos >= len(encoded) || encoded[pos] != '$' {
			t.Fatalf("expected bulk string at pos %d in %q", pos, encoded)
		}
		pos++
		lenEnd := strings.Index(encoded[pos:], "\r\n")
		if lenEnd < 0 {
			t.Fatalf("bulk length CRLF missing")
		}
		lenEnd += pos
		blen, err := strconv.Atoi(encoded[pos:lenEnd])
		if err != nil {
			t.Fatalf("parse bulk length: %v", err)
		}
		if blen < 0 {
			t.Fatalf("unexpected null bulk in array reply")
		}
		pos = lenEnd + 2
		endBody := pos + blen
		if endBody+2 > len(encoded) || encoded[endBody] != '\r' || encoded[endBody+1] != '\n' {
			t.Fatalf("bulk body/trailer malformed at element %d", i)
		}
		body := encoded[pos:endBody]
		set[body] = struct{}{}
		pos = endBody + 2
	}
	return set, n
}

func assertSetReplyEquals(t *testing.T, dispatcher *command.Dispatcher, want map[string]struct{}, args ...[]byte) {
	t.Helper()
	encoded := encodeValue(t, dispatcher.Dispatch(args))
	got, count := parseFlatBulkArrayToStringSet(t, encoded)
	if count != len(want) {
		t.Fatalf("RESP array length %d != len(want) %d (encoded=%q)", count, len(want), encoded)
	}
	if len(got) != len(want) {
		t.Fatalf("parsed set size %d != len(want) %d (possible duplicate bulk strings)", len(got), len(want))
	}
	for k := range want {
		if _, ok := got[k]; !ok {
			t.Fatalf("missing member %q in reply %q", k, encoded)
		}
	}
}

type recordingAppender struct {
	mu        sync.Mutex
	frames    [][][]byte
	appendErr error
	strict    bool
}

func (r *recordingAppender) Lock() {
	r.mu.Lock()
}

func (r *recordingAppender) Unlock() {
	r.mu.Unlock()
}

func (r *recordingAppender) Append(args [][]byte) error {
	if r.appendErr != nil {
		return r.appendErr
	}
	cp := make([][]byte, len(args))
	for i, arg := range args {
		cp[i] = append([]byte(nil), arg...)
	}
	r.frames = append(r.frames, cp)
	return nil
}

func (r *recordingAppender) Strict() bool {
	return r.strict
}

// reset clears the captured frames; intended for tests that use a single
// recorder across multiple sub-cases and need to assert that one operation
// produced exactly N frames after the previous setup phase.
func (r *recordingAppender) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.frames = nil
}

// bulkPayload extracts the bulk-string bytes from a RESP value or fails the
// test. Used by ZSet dispatcher and AOF tests to assert exact byte payloads
// (e.g. "1" vs "1.0" via FormatScore canonicalization).
func bulkPayload(t *testing.T, v resp.Value) []byte {
	t.Helper()
	got, ok := v.BulkBytes()
	if !ok {
		t.Fatalf("expected bulk-string value, got %T-shaped value", v)
	}
	return got
}

// arrayElementPayload extracts element[i] from a RESP array value or fails
// the test. Returns the element as a Value so callers can chain bulkPayload
// or other accessors.
func arrayElementPayload(t *testing.T, v resp.Value, i int) resp.Value {
	t.Helper()
	elements, ok := v.ArrayElements()
	if !ok {
		t.Fatalf("expected array value, got non-array")
	}
	if i < 0 || i >= len(elements) {
		t.Fatalf("array index %d out of range (len=%d)", i, len(elements))
	}
	return elements[i]
}

func assertFrames(t *testing.T, got [][][]byte, want ...[]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("expected %d frames, got %d", len(want), len(got))
	}

	for i := range want {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("frame %d: expected %d args, got %d", i, len(want[i]), len(got[i]))
		}
		for j := range want[i] {
			if string(got[i][j]) != want[i][j] {
				t.Fatalf("frame %d arg %d: expected %q, got %q", i, j, want[i][j], string(got[i][j]))
			}
		}
	}
}

func assertDispatch(t *testing.T, dispatcher *command.Dispatcher, want string, args ...[]byte) {
	t.Helper()

	got := encodeValue(t, dispatcher.Dispatch(args))
	if got != want {
		t.Fatalf("expected %q, got %q", want, got)
	}
}

func assertDispatchErrorContains(t *testing.T, dispatcher *command.Dispatcher, substrings []string, args ...[]byte) {
	t.Helper()

	got := encodeValue(t, dispatcher.Dispatch(args))
	if !strings.HasPrefix(got, "-") {
		t.Fatalf("expected error response, got %q", got)
	}
	for _, sub := range substrings {
		if !strings.Contains(got, sub) {
			t.Fatalf("expected error response %q to contain %q", got, sub)
		}
	}
}

func dispatchInteger(t *testing.T, dispatcher *command.Dispatcher, args ...[]byte) int64 {
	t.Helper()

	encoded := encodeValue(t, dispatcher.Dispatch(args))
	if !strings.HasPrefix(encoded, ":") || !strings.HasSuffix(encoded, "\r\n") {
		t.Fatalf("expected integer response, got %q", encoded)
	}

	value, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(encoded, ":"), "\r\n"), 10, 64)
	if err != nil {
		t.Fatalf("expected parseable integer response %q: %v", encoded, err)
	}
	return value
}

func encodeValue(t *testing.T, value resp.Value) string {
	t.Helper()

	var encoded bytes.Buffer
	if err := resp.Encode(&encoded, value); err != nil {
		t.Fatalf("Encode returned error: %v", err)
	}
	return encoded.String()
}

func byteArgs(args ...string) [][]byte {
	encoded := make([][]byte, len(args))
	for i, arg := range args {
		encoded[i] = []byte(arg)
	}
	return encoded
}
