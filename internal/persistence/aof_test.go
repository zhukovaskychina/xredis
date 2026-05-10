package persistence

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"xredis/internal/command"
	"xredis/internal/resp"
	"xredis/internal/store"
)

type countingFsyncer struct {
	n int64
}

func (c *countingFsyncer) fsync() error {
	atomic.AddInt64(&c.n, 1)
	return nil
}

func (c *countingFsyncer) count() int64 {
	return atomic.LoadInt64(&c.n)
}

type failOnceFsyncer struct {
	mu     sync.Mutex
	failed bool
	err    error
}

func (f *failOnceFsyncer) fsync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.failed {
		f.failed = true
		return f.err
	}
	return nil
}

func mustEncodeRequest(t *testing.T, args [][]byte) []byte {
	t.Helper()
	vals := make([]resp.Value, 0, len(args))
	for _, a := range args {
		vals = append(vals, resp.BulkString(a))
	}
	var b bytes.Buffer
	if err := resp.Encode(&b, resp.Array(vals...)); err != nil {
		t.Fatalf("encode failed: %v", err)
	}
	return b.Bytes()
}

func waitUntil(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v", timeout)
}

func TestAppendReplayRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	a, err := Open(path, "no", false)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	first := [][]byte{[]byte("SET"), []byte("k"), []byte("v\r\nbin")}
	second := [][]byte{[]byte("DEL"), []byte("k")}

	a.Lock()
	if err := a.Append(first); err != nil {
		t.Fatalf("append 1 failed: %v", err)
	}
	if err := a.Append(second); err != nil {
		t.Fatalf("append 2 failed: %v", err)
	}
	a.Unlock()

	if err := a.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	var got [][][]byte
	truncated, err := Replay(path, func(args [][]byte) resp.Value {
		cp := make([][]byte, len(args))
		for i := range args {
			cp[i] = append([]byte(nil), args[i]...)
		}
		got = append(got, cp)
		return resp.SimpleString("OK")
	})
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if truncated {
		t.Fatalf("unexpected truncation")
	}
	want := [][][]byte{first, second}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("replayed args mismatch\ngot=%q\nwant=%q", got, want)
	}
}

func TestFsyncAlways(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	counter := &countingFsyncer{}
	a, err := newAOFWithInterval(path, "always", false, time.Second, counter)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	for i := 0; i < 3; i++ {
		a.Lock()
		if err := a.Append([][]byte{[]byte("SET"), []byte("k"), []byte("v")}); err != nil {
			t.Fatalf("append failed: %v", err)
		}
		a.Unlock()
	}
	if got := counter.count(); got != 3 {
		t.Fatalf("fsync count mismatch: got=%d want=3", got)
	}
	_ = a.Close()
}

func TestFsyncNever(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	counter := &countingFsyncer{}
	a, err := newAOFWithInterval(path, "no", false, 10*time.Millisecond, counter)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	for i := 0; i < 3; i++ {
		a.Lock()
		if err := a.Append([][]byte{[]byte("SET"), []byte("k"), []byte("v")}); err != nil {
			t.Fatalf("append failed: %v", err)
		}
		a.Unlock()
	}
	if err := a.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}
	if got := counter.count(); got != 0 {
		t.Fatalf("fsync count mismatch: got=%d want=0", got)
	}
}

func TestFsyncEverysecBackgroundFires(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	counter := &countingFsyncer{}
	a, err := newAOFWithInterval(path, "everysec", false, 10*time.Millisecond, counter)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	a.Lock()
	if err := a.Append([][]byte{[]byte("SET"), []byte("k"), []byte("v")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	a.Unlock()

	waitUntil(t, time.Second, func() bool { return counter.count() > 0 })

	if err := a.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}
}

func TestFsyncEverysecCloseStopsGoroutine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	counter := &countingFsyncer{}
	a, err := newAOFWithInterval(path, "everysec", false, 10*time.Millisecond, counter)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	waitUntil(t, time.Second, func() bool { return counter.count() > 0 })
	done := make(chan struct{})
	go func() {
		_ = a.Close()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("close did not complete promptly")
	}
}

func TestAppendAfterCloseReturnsError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	a, err := Open(path, "no", false)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	a.Lock()
	err = a.Append([][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	a.Unlock()
	if err == nil {
		t.Fatalf("expected append error after close")
	}

	info, statErr := os.Stat(path)
	if statErr != nil {
		t.Fatalf("stat failed: %v", statErr)
	}
	if info.Size() != 0 {
		t.Fatalf("append after close should not write, size=%d", info.Size())
	}
}

func TestAppendBrokenIsSticky(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	wantErr := errors.New("sync fail")
	a, err := newAOFWithInterval(path, "always", false, time.Second, &failOnceFsyncer{err: wantErr})
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	a.Lock()
	firstErr := a.Append([][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	secondErr := a.Append([][]byte{[]byte("SET"), []byte("k2"), []byte("v2")})
	a.Unlock()

	if firstErr == nil || secondErr == nil {
		t.Fatalf("expected both appends to fail")
	}
	if firstErr != secondErr {
		t.Fatalf("expected sticky cached error")
	}
	if a.Broken() != firstErr {
		t.Fatalf("broken error mismatch")
	}
	_ = a.Close()
}

func TestCloseIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	a, err := Open(path, "no", false)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("first close failed: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("second close failed: %v", err)
	}
}

func TestCloseReturnsCachedError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	wantErr := errors.New("sync fail")
	a, err := newAOFWithInterval(path, "always", false, time.Second, &failOnceFsyncer{err: wantErr})
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	a.Lock()
	appendErr := a.Append([][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	a.Unlock()
	if appendErr == nil {
		t.Fatalf("expected append error")
	}

	err1 := a.Close()
	err2 := a.Close()
	if err1 == nil || err2 == nil {
		t.Fatalf("expected close to return cached error")
	}
	if err1 != appendErr || err2 != appendErr {
		t.Fatalf("close should return cached append error")
	}
}

func TestCloseConcurrent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	wantErr := errors.New("sync fail")
	a, err := newAOFWithInterval(path, "always", false, time.Second, &failOnceFsyncer{err: wantErr})
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	a.Lock()
	appendErr := a.Append([][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	a.Unlock()
	if appendErr == nil {
		t.Fatalf("expected append error")
	}

	const callers = 8
	results := make(chan error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		go func() {
			defer wg.Done()
			results <- a.Close()
		}()
	}
	wg.Wait()
	close(results)

	for got := range results {
		if got != appendErr {
			t.Fatalf("close returned inconsistent error: got=%v want=%v", got, appendErr)
		}
	}
}

func TestReplayEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	truncated, err := Replay(path, func(args [][]byte) resp.Value { return resp.SimpleString("OK") })
	if err != nil || truncated {
		t.Fatalf("replay empty unexpected result truncated=%v err=%v", truncated, err)
	}
}

func TestReplaySingleCompleteFrame(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	frame := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	if err := os.WriteFile(path, frame, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	var got [][][]byte
	truncated, err := Replay(path, func(args [][]byte) resp.Value {
		got = append(got, args)
		return resp.SimpleString("OK")
	})
	if err != nil || truncated {
		t.Fatalf("unexpected result truncated=%v err=%v", truncated, err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 frame got %d", len(got))
	}
}

func TestReplayMultipleCompleteFrames(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	f1 := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	f2 := mustEncodeRequest(t, [][]byte{[]byte("DEL"), []byte("k")})
	if err := os.WriteFile(path, append(f1, f2...), 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	count := 0
	truncated, err := Replay(path, func(args [][]byte) resp.Value {
		count++
		return resp.SimpleString("OK")
	})
	if err != nil || truncated {
		t.Fatalf("unexpected result truncated=%v err=%v", truncated, err)
	}
	if count != 2 {
		t.Fatalf("expected 2 frames got %d", count)
	}
}

func TestReplayEofAtCleanBoundary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	good := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	if err := os.WriteFile(path, good, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	truncated, err := Replay(path, func(args [][]byte) resp.Value { return resp.SimpleString("OK") })
	if err != nil || truncated {
		t.Fatalf("unexpected result truncated=%v err=%v", truncated, err)
	}
}

func TestReplayEofAfterArrayMarkerTruncates(t *testing.T) {
	testReplayTruncateTail(t, []byte("*"))
}

func TestReplayEofAfterArrayLengthTruncates(t *testing.T) {
	testReplayTruncateTail(t, []byte("*3\r\n"))
}

func TestReplayEofAfterBulkMarkerTruncates(t *testing.T) {
	testReplayTruncateTail(t, []byte("*1\r\n$"))
}

func TestReplayEofInsideBulkPayloadTruncates(t *testing.T) {
	testReplayTruncateTail(t, []byte("*1\r\n$3\r\nab"))
}

func TestReplayEofInsideBulkTerminatorTruncates(t *testing.T) {
	testReplayTruncateTail(t, []byte("*1\r\n$3\r\nabc\r"))
}

func testReplayTruncateTail(t *testing.T, tail []byte) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "xredis.aof")
	good := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	if err := os.WriteFile(path, append(good, tail...), 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	truncated, err := Replay(path, func(args [][]byte) resp.Value { return resp.SimpleString("OK") })
	if err != nil || !truncated {
		t.Fatalf("expected truncation, got truncated=%v err=%v", truncated, err)
	}
	info, statErr := os.Stat(path)
	if statErr != nil {
		t.Fatalf("stat failed: %v", statErr)
	}
	if info.Size() != int64(len(good)) {
		t.Fatalf("size after truncation mismatch: got=%d want=%d", info.Size(), len(good))
	}
}

func TestReplayNonArrayTopLevelIsFormatError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	if err := os.WriteFile(path, []byte("+OK\r\n"), 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	truncated, err := Replay(path, func(args [][]byte) resp.Value { return resp.SimpleString("OK") })
	if err == nil || truncated {
		t.Fatalf("expected format error, got truncated=%v err=%v", truncated, err)
	}
	if !strings.Contains(err.Error(), "aof format:") {
		t.Fatalf("unexpected error message: %v", err)
	}
}

func TestReplayNullBulkInArgsIsFormatError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	content := []byte("*2\r\n$3\r\nGET\r\n$-1\r\n")
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	truncated, err := Replay(path, func(args [][]byte) resp.Value { return resp.SimpleString("OK") })
	if err == nil || truncated {
		t.Fatalf("expected format error, got truncated=%v err=%v", truncated, err)
	}
	if !strings.Contains(err.Error(), "aof format:") {
		t.Fatalf("unexpected error message: %v", err)
	}
}

func TestReplayNestedArrayIsFormatError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	content := []byte("*1\r\n*0\r\n")
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	truncated, err := Replay(path, func(args [][]byte) resp.Value { return resp.SimpleString("OK") })
	if err == nil {
		t.Fatalf("expected format error")
	}
	if truncated {
		t.Fatalf("did not expect truncation")
	}
	if !strings.Contains(err.Error(), "aof format:") {
		t.Fatalf("unexpected error message: %v", err)
	}

	info, statErr := os.Stat(path)
	if statErr != nil {
		t.Fatalf("stat failed: %v", statErr)
	}
	if info.Size() != int64(len(content)) {
		t.Fatalf("file size changed, got=%d want=%d", info.Size(), len(content))
	}
}

func TestReplayUnknownCommandIsPolicyError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	frame := mustEncodeRequest(t, [][]byte{[]byte("FUTURECMD"), []byte("k")})
	if err := os.WriteFile(path, frame, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	truncated, err := Replay(path, func(args [][]byte) resp.Value {
		return resp.Error("ERR unknown command")
	})
	if err == nil || truncated {
		t.Fatalf("expected policy error, got truncated=%v err=%v", truncated, err)
	}
	msg := err.Error()
	if !strings.Contains(msg, "aof policy:") || !strings.Contains(msg, "unknown") {
		t.Fatalf("unexpected error message: %v", err)
	}
}

func TestReplayDispatcherSemanticErrorIsPolicyError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	frame := mustEncodeRequest(t, [][]byte{[]byte("INCR"), []byte("k")})
	if err := os.WriteFile(path, frame, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	truncated, err := Replay(path, func(args [][]byte) resp.Value {
		return resp.Error("ERR value is not an integer or out of range")
	})
	if err == nil || truncated {
		t.Fatalf("expected policy error, got truncated=%v err=%v", truncated, err)
	}
	msg := err.Error()
	if !strings.Contains(msg, "aof policy:") || !strings.Contains(msg, "semantic") {
		t.Fatalf("unexpected error message: %v", err)
	}
}

func TestReplayMissingFileIsNoOp(t *testing.T) {
	path := filepath.Join(t.TempDir(), "does-not-exist.aof")
	calls := 0
	truncated, err := Replay(path, func(args [][]byte) resp.Value {
		calls++
		return resp.SimpleString("OK")
	})
	if err != nil {
		t.Fatalf("expected nil error for missing file, got %v", err)
	}
	if truncated {
		t.Fatalf("expected truncated=false for missing file")
	}
	if calls != 0 {
		t.Fatalf("dispatch should not be called, got %d", calls)
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("replay should not create missing file, stat err=%v", statErr)
	}
}

func TestReplayNilDispatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	truncated, err := Replay(path, nil)
	if err == nil {
		t.Fatalf("expected nil-dispatch policy error")
	}
	if truncated {
		t.Fatalf("did not expect truncation")
	}
	if !strings.Contains(err.Error(), "aof policy: nil dispatch") {
		t.Fatalf("unexpected error message: %v", err)
	}
}

func TestReplayDispatcherMayReadBinarySafePayload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	frame := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("k"), []byte("x\r\ny\x00z")})
	if err := os.WriteFile(path, frame, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	var got [][]byte
	truncated, err := Replay(path, func(args [][]byte) resp.Value {
		got = args
		return resp.SimpleString("OK")
	})
	if err != nil || truncated {
		t.Fatalf("unexpected replay result: truncated=%v err=%v", truncated, err)
	}
	if !bytes.Equal(got[2], []byte("x\r\ny\x00z")) {
		t.Fatalf("binary payload mismatch: %q", got[2])
	}
}

func TestReplayTailTruncateKeepsGoodPrefix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	good1 := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("a"), []byte("1")})
	good2 := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("b"), []byte("2")})
	tail := []byte("*2\r\n$3\r\nDEL\r\n$1\r\n")
	if err := os.WriteFile(path, append(append(good1, good2...), tail...), 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	count := 0
	truncated, err := Replay(path, func(args [][]byte) resp.Value {
		count++
		return resp.SimpleString("OK")
	})
	if err != nil || !truncated {
		t.Fatalf("expected truncation got truncated=%v err=%v", truncated, err)
	}
	if count != 2 {
		t.Fatalf("expected replay count 2 got %d", count)
	}
	info, statErr := os.Stat(path)
	if statErr != nil {
		t.Fatalf("stat failed: %v", statErr)
	}
	want := int64(len(good1) + len(good2))
	if info.Size() != want {
		t.Fatalf("size mismatch: got=%d want=%d", info.Size(), want)
	}
}

func TestReplayRejectsReaderUnexpectedEOFAsTruncate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	good := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	content := append(good, []byte("*1\r\n$5\r\nhell")...)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	truncated, err := Replay(path, func(args [][]byte) resp.Value { return resp.SimpleString("OK") })
	if err != nil || !truncated {
		t.Fatalf("expected truncation got truncated=%v err=%v", truncated, err)
	}
}

func TestReplayFormatErrorNoTruncate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	good := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	bad := []byte("*1\r\n^bad\r\n")
	content := append(good, bad...)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	_, err := Replay(path, func(args [][]byte) resp.Value { return resp.SimpleString("OK") })
	if err == nil {
		t.Fatalf("expected format error")
	}
	info, statErr := os.Stat(path)
	if statErr != nil {
		t.Fatalf("stat failed: %v", statErr)
	}
	if info.Size() != int64(len(content)) {
		t.Fatalf("file should not be truncated on format error")
	}
}

func TestReplayDispatchErrorShortCircuits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	f1 := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("a"), []byte("1")})
	f2 := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("b"), []byte("2")})
	if err := os.WriteFile(path, append(f1, f2...), 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	count := 0
	_, err := Replay(path, func(args [][]byte) resp.Value {
		count++
		if count == 1 {
			return resp.Error("ERR value is not an integer or out of range")
		}
		return resp.SimpleString("OK")
	})
	if err == nil {
		t.Fatalf("expected policy error")
	}
	if count != 1 {
		t.Fatalf("expected short-circuit after first frame, got %d", count)
	}
}

func TestReplayCanHandleSimpleStringArgs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	content := []byte("*2\r\n+PING\r\n+hello\r\n")
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	var got [][]byte
	truncated, err := Replay(path, func(args [][]byte) resp.Value {
		got = args
		return resp.SimpleString("OK")
	})
	if err != nil || truncated {
		t.Fatalf("unexpected replay result truncated=%v err=%v", truncated, err)
	}
	if len(got) != 2 || string(got[0]) != "PING" || string(got[1]) != "hello" {
		t.Fatalf("unexpected args: %q", got)
	}
}

func TestReplayUnexpectedEOFAtBoundaryIsCleanEOF(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	good := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	if err := os.WriteFile(path, good, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	truncated, err := Replay(path, func(args [][]byte) resp.Value { return resp.SimpleString("OK") })
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if truncated {
		t.Fatalf("did not expect truncation")
	}
}

func TestReplayWhenDispatchReturnsNonError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	frame := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	if err := os.WriteFile(path, frame, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	calls := 0
	truncated, err := Replay(path, func(args [][]byte) resp.Value {
		calls++
		return resp.Integer(1)
	})
	if err != nil || truncated {
		t.Fatalf("unexpected replay result truncated=%v err=%v", truncated, err)
	}
	if calls != 1 {
		t.Fatalf("expected one dispatch call got %d", calls)
	}
}

func TestReplayNoDispatchOnEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	calls := 0
	truncated, err := Replay(path, func(args [][]byte) resp.Value {
		calls++
		return resp.SimpleString("OK")
	})
	if err != nil || truncated {
		t.Fatalf("unexpected result truncated=%v err=%v", truncated, err)
	}
	if calls != 0 {
		t.Fatalf("expected 0 dispatch calls got %d", calls)
	}
}

func TestReplayFileRemainsReadableAfterReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "xredis.aof")
	frame := mustEncodeRequest(t, [][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	if err := os.WriteFile(path, frame, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	_, err := Replay(path, func(args [][]byte) resp.Value { return resp.SimpleString("OK") })
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	f, openErr := os.Open(path)
	if openErr != nil {
		t.Fatalf("open failed: %v", openErr)
	}
	defer f.Close()
	buf := make([]byte, len(frame))
	n, readErr := io.ReadFull(f, buf)
	if readErr != nil {
		t.Fatalf("read failed: %v", readErr)
	}
	if n != len(frame) {
		t.Fatalf("read size mismatch")
	}
}

func TestAOFReplayHashRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "h.aof")
	a, err := Open(path, "always", false)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	a.Lock()
	if err := a.Append([][]byte{[]byte("HSET"), []byte("h"), []byte("f1"), []byte("v1")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if err := a.Append([][]byte{[]byte("HSET"), []byte("h"), []byte("f2"), []byte("v2")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if err := a.Append([][]byte{[]byte("HDEL"), []byte("h"), []byte("f1")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	a.Unlock()

	if err := a.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	var captured [][][]byte
	dispatch := func(args [][]byte) resp.Value {
		cp := make([][]byte, len(args))
		for i := range args {
			cp[i] = append([]byte(nil), args[i]...)
		}
		captured = append(captured, cp)
		return resp.SimpleString("OK")
	}

	truncated, err := Replay(path, dispatch)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if truncated {
		t.Fatalf("unexpected truncation")
	}
	if len(captured) != 3 {
		t.Fatalf("expected 3 frames, got %d", len(captured))
	}
}

func TestAOFReplayHashHdelEmptyDeletesKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "h.aof")
	a, err := Open(path, "always", false)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	a.Lock()
	if err := a.Append([][]byte{[]byte("HSET"), []byte("h"), []byte("f"), []byte("v")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if err := a.Append([][]byte{[]byte("HDEL"), []byte("h"), []byte("f")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	a.Unlock()

	if err := a.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	s := store.New()
	d := command.NewDispatcher(s)
	truncated, err := Replay(path, d.Dispatch)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if truncated {
		t.Fatalf("unexpected truncation")
	}
	if got := s.Exists([]byte("h")); got != 0 {
		t.Fatalf("expected key removed after replay, got Exists=%d", got)
	}
}

func TestAOFReplayListRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list.aof")
	a, err := Open(path, "always", false)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	a.Lock()
	if err := a.Append([][]byte{[]byte("RPUSH"), []byte("a"), []byte("x")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if err := a.Append([][]byte{[]byte("RPUSH"), []byte("a"), []byte("y")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if err := a.Append([][]byte{[]byte("LSET"), []byte("a"), []byte("0"), []byte("z")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if err := a.Append([][]byte{[]byte("LREM"), []byte("a"), []byte("0"), []byte("z")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	a.Unlock()

	if err := a.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	s := store.New()
	d := command.NewDispatcher(s)
	truncated, err := Replay(path, d.Dispatch)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if truncated {
		t.Fatalf("unexpected truncation")
	}
	got, err := s.LRange([]byte("a"), 0, -1)
	if err != nil {
		t.Fatalf("LRange: %v", err)
	}
	want := [][]byte{[]byte("y")}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("LRange got %#v want %#v", got, want)
	}
}

func TestAOFReplayListPopEmptyDeletesKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list-lpop.aof")
	a, err := Open(path, "always", false)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	a.Lock()
	if err := a.Append([][]byte{[]byte("RPUSH"), []byte("a"), []byte("x")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if err := a.Append([][]byte{[]byte("LPOP"), []byte("a")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	a.Unlock()

	if err := a.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	s := store.New()
	d := command.NewDispatcher(s)
	truncated, err := Replay(path, d.Dispatch)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if truncated {
		t.Fatalf("unexpected truncation")
	}
	if got := s.Exists([]byte("a")); got != 0 {
		t.Fatalf("expected key removed after replay, got Exists=%d", got)
	}
}

func TestAOFReplayListLremEmptyDeletesKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list-lrem.aof")
	a, err := Open(path, "always", false)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	a.Lock()
	if err := a.Append([][]byte{[]byte("RPUSH"), []byte("a"), []byte("x")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if err := a.Append([][]byte{[]byte("LREM"), []byte("a"), []byte("0"), []byte("x")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	a.Unlock()

	if err := a.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	s := store.New()
	d := command.NewDispatcher(s)
	truncated, err := Replay(path, d.Dispatch)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if truncated {
		t.Fatalf("unexpected truncation")
	}
	if got := s.Exists([]byte("a")); got != 0 {
		t.Fatalf("expected key removed after replay, got Exists=%d", got)
	}
}

func TestAOFReplayListTailTruncation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list-trunc.aof")
	good := mustEncodeRequest(t, [][]byte{[]byte("RPUSH"), []byte("a"), []byte("x")})
	partial := []byte("*4\r\n$4\r\nLREM\r\n$1\r\na\r\n")
	content := append(good, partial...)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	goodSize := int64(len(good))
	badSize := int64(len(content))
	infoBad, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat failed: %v", err)
	}
	if infoBad.Size() != badSize {
		t.Fatalf("expected file size %d before replay, got %d", badSize, infoBad.Size())
	}

	s := store.New()
	d := command.NewDispatcher(s)
	truncated, err := Replay(path, d.Dispatch)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if !truncated {
		t.Fatalf("expected truncation")
	}

	infoAfter, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat failed: %v", err)
	}
	if infoAfter.Size() != goodSize {
		t.Fatalf("size after replay: got %d want %d", infoAfter.Size(), goodSize)
	}

	got, err := s.LRange([]byte("a"), 0, -1)
	if err != nil {
		t.Fatalf("LRange: %v", err)
	}
	want := [][]byte{[]byte("x")}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("LRange got %#v want %#v", got, want)
	}
}

func sortedMembers(members [][]byte) [][]byte {
	out := make([][]byte, len(members))
	copy(out, members)
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i], out[j]) < 0
	})
	return out
}

func TestAOFReplaySetRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "set.aof")
	a, err := Open(path, "always", false)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	a.Lock()
	if err := a.Append([][]byte{[]byte("SADD"), []byte("a"), []byte("x")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if err := a.Append([][]byte{[]byte("SADD"), []byte("a"), []byte("y")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if err := a.Append([][]byte{[]byte("SREM"), []byte("a"), []byte("x")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	a.Unlock()

	if err := a.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	s := store.New()
	d := command.NewDispatcher(s)
	truncated, err := Replay(path, d.Dispatch)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if truncated {
		t.Fatalf("unexpected truncation")
	}
	got, err := s.SMembers([]byte("a"))
	if err != nil {
		t.Fatalf("SMembers: %v", err)
	}
	want := [][]byte{[]byte("y")}
	if !reflect.DeepEqual(sortedMembers(got), want) {
		t.Fatalf("SMembers got %#v want %#v", got, want)
	}
}

func TestAOFReplaySetRemEmptyDeletesKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "set-srem.aof")
	a, err := Open(path, "always", false)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}

	a.Lock()
	if err := a.Append([][]byte{[]byte("SADD"), []byte("a"), []byte("x")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if err := a.Append([][]byte{[]byte("SREM"), []byte("a"), []byte("x")}); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	a.Unlock()

	if err := a.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	s := store.New()
	d := command.NewDispatcher(s)
	truncated, err := Replay(path, d.Dispatch)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if truncated {
		t.Fatalf("unexpected truncation")
	}
	if got := s.Exists([]byte("a")); got != 0 {
		t.Fatalf("expected key removed after replay, got Exists=%d", got)
	}
}

func TestAOFReplaySetTailTruncation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "set-trunc.aof")
	good := mustEncodeRequest(t, [][]byte{[]byte("SADD"), []byte("a"), []byte("x")})
	// Partial SREM frame: array header + first element only; bulks 2 and 3 are missing.
	partial := []byte("*3\r\n$4\r\nSREM\r\n")
	content := append(good, partial...)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	goodSize := int64(len(good))
	badSize := int64(len(content))
	infoBad, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat failed: %v", err)
	}
	if infoBad.Size() != badSize {
		t.Fatalf("expected file size %d before replay, got %d", badSize, infoBad.Size())
	}

	s := store.New()
	d := command.NewDispatcher(s)
	truncated, err := Replay(path, d.Dispatch)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if !truncated {
		t.Fatalf("expected truncation")
	}

	infoAfter, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat failed: %v", err)
	}
	if infoAfter.Size() != goodSize {
		t.Fatalf("size after replay: got %d want %d", infoAfter.Size(), goodSize)
	}

	got, err := s.SMembers([]byte("a"))
	if err != nil {
		t.Fatalf("SMembers: %v", err)
	}
	want := [][]byte{[]byte("x")}
	if !reflect.DeepEqual(sortedMembers(got), want) {
		t.Fatalf("SMembers got %#v want %#v", got, want)
	}
}

// ---------- ZSet AOF replay (Phase 3.4) ----------

// compositeAppender wraps the production *AOF (which the dispatcher uses to
// persist frames during the run) AND a sidecar in-memory recorder (which the
// test inspects). Both must be Lock()-respecting so the dispatcher's
// append-window contract is preserved. The dispatcher only Lock()s ONE
// appender, so we put the production AOF on the outside and have its Append
// implementation also push into the recorder.
type compositeAppender struct {
	aof    *AOF
	frames [][][]byte
}

func (c *compositeAppender) Lock()   { c.aof.Lock() }
func (c *compositeAppender) Unlock() { c.aof.Unlock() }
func (c *compositeAppender) Append(args [][]byte) error {
	if err := c.aof.Append(args); err != nil {
		return err
	}
	cp := make([][]byte, len(args))
	for i, a := range args {
		cp[i] = append([]byte(nil), a...)
	}
	c.frames = append(c.frames, cp)
	return nil
}
func (c *compositeAppender) Strict() bool { return c.aof.Strict() }

func TestAOFReplayZSetRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "zset.aof")
	a, err := Open(path, "always", false)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	a.Lock()
	for _, frame := range [][][]byte{
		{[]byte("ZADD"), []byte("k"), []byte("1"), []byte("a")},
		{[]byte("ZADD"), []byte("k"), []byte("2"), []byte("b"), []byte("3"), []byte("c")},
		{[]byte("ZINCRBY"), []byte("k"), []byte("0.5"), []byte("a")},
		{[]byte("ZREM"), []byte("k"), []byte("c")},
	} {
		if err := a.Append(frame); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	a.Unlock()
	if err := a.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	s := store.New()
	d := command.NewDispatcher(s)
	truncated, err := Replay(path, d.Dispatch)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if truncated {
		t.Fatal("unexpected truncation")
	}
	if c, _ := s.ZCard([]byte("k")); c != 2 {
		t.Fatalf("ZCard after replay = %d want 2", c)
	}
	score, ok, _ := s.ZScore([]byte("k"), []byte("a"))
	if !ok || score != 1.5 {
		t.Fatalf("ZScore(a) = (%v,%v) want (1.5,true)", score, ok)
	}
	score, ok, _ = s.ZScore([]byte("k"), []byte("b"))
	if !ok || score != 2.0 {
		t.Fatalf("ZScore(b) = (%v,%v) want (2,true)", score, ok)
	}
	if _, ok, _ := s.ZScore([]byte("k"), []byte("c")); ok {
		t.Fatal("c should be removed by replay")
	}
}

func TestAOFReplayZPopMinDrainDeletesKey(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "zpop.aof")
	a, err := Open(path, "always", false)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	a.Lock()
	a.Append([][]byte{[]byte("ZADD"), []byte("k"), []byte("1"), []byte("a")})
	a.Append([][]byte{[]byte("ZPOPMIN"), []byte("k")})
	a.Unlock()
	a.Close()

	s := store.New()
	d := command.NewDispatcher(s)
	truncated, err := Replay(path, d.Dispatch)
	if err != nil || truncated {
		t.Fatalf("replay: truncated=%v err=%v", truncated, err)
	}
	if got := s.Exists([]byte("k")); got != 0 {
		t.Fatalf("expected key removed after drain, Exists=%d", got)
	}
}

// TestAOFReplayZAddPureUpdateNotPersisted is the WITNESS test for the
// accepted spec divergence: ZADD pure-score updates DO NOT append to AOF.
// Replay produces the EARLIER score (the one that was originally appended),
// not the post-update score. This documents the trade-off so anyone
// changing the append rule must update this test deliberately.
func TestAOFReplayZAddPureUpdateNotPersisted(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "aof")

	a, err := Open(path, "everysec", false)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	rec := &compositeAppender{aof: a}
	s := store.New()
	d := command.NewDispatcher(s, command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("1"), []byte("m")})
	d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("99"), []byte("m")}) // pure update — NO append
	if err := a.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// The recorder saw exactly one frame: the original ZADD 1 m.
	if len(rec.frames) != 1 {
		t.Fatalf("recorded %d frames, want 1 (pure-update must not append)", len(rec.frames))
	}
	if string(rec.frames[0][2]) != "1" {
		t.Fatalf("frame[0] score = %q want %q", rec.frames[0][2], "1")
	}

	// Replay reproduces score=1, NOT 99.
	s2 := store.New()
	d2 := command.NewDispatcher(s2)
	if _, err := Replay(path, d2.Dispatch); err != nil {
		t.Fatalf("replay: %v", err)
	}
	score, ok, _ := s2.ZScore([]byte("k"), []byte("m"))
	if !ok || score != 1 {
		t.Fatalf("post-replay ZScore = (%v,%v) want (1,true) — divergence witness", score, ok)
	}
}

// TestAOFReplayZAddPureUpdateCanShiftPopVictim is the second WITNESS test
// for the spec §AOF integration / §Testing canonical example. Because
// pure-update ZADD is not persisted, replay can pop a DIFFERENT victim than
// the original execution. This is the conditional determinism the spec
// explicitly accepts.
//
// Original timeline (spec canonical):
//
//	ZADD k 1 a 2 b   (appended; both new)
//	ZADD k 3 a       (NOT appended — pure update of a: 1 → 3)
//	ZPOPMIN k        (appended; original pops "b" since b@2 < a@3)
//
// Replay timeline:
//
//	ZADD k 1 a 2 b   — applied
//	ZPOPMIN k        — applied: pops "a" (a@1 < b@2) — DIFFERENT VICTIM
//
// Survivor under replay is "b@2"; survivor under original execution is "a@3".
func TestAOFReplayZAddPureUpdateCanShiftPopVictim(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "aof")

	a, err := Open(path, "everysec", false)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	rec := &compositeAppender{aof: a}
	s := store.New()
	d := command.NewDispatcher(s, command.WithAppender(rec))

	d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"),
		[]byte("1"), []byte("a"), []byte("2"), []byte("b")})
	d.Dispatch([][]byte{[]byte("ZADD"), []byte("k"), []byte("3"), []byte("a")}) // pure update: NOT appended
	popResult := d.Dispatch([][]byte{[]byte("ZPOPMIN"), []byte("k")})

	// Original execution popped "b@2" (since after the pure update a@3 > b@2).
	popped := arrayElementPayload(t, popResult, 0)
	popMember, _ := popped.BulkBytes()
	if string(popMember) != "b" {
		t.Fatalf("original pop victim = %q want %q", popMember, "b")
	}
	popScore := arrayElementPayload(t, popResult, 1)
	popScoreBytes, _ := popScore.BulkBytes()
	if string(popScoreBytes) != "2" {
		t.Fatalf("original pop score = %q want %q", popScoreBytes, "2")
	}

	// FRAME-LEVEL WITNESS: exactly two frames must have hit AOF — the
	// initial multi-pair ZADD and the ZPOPMIN — and the pure-update ZADD
	// must NOT appear. If this assertion ever fails, the AOF append rule
	// for pure-update ZADD has changed and BOTH witness tests + the spec
	// §AOF accepted divergence section must be updated together.
	if len(rec.frames) != 2 {
		t.Fatalf("recorded %d frames, want 2 (pure-update must not append; got=%v)",
			len(rec.frames), rec.frames)
	}
	want0 := []string{"ZADD", "k", "1", "a", "2", "b"}
	if len(rec.frames[0]) != len(want0) {
		t.Fatalf("frame[0] arity %d want %d", len(rec.frames[0]), len(want0))
	}
	for i, w := range want0 {
		if string(rec.frames[0][i]) != w {
			t.Fatalf("frame[0][%d] = %q want %q", i, rec.frames[0][i], w)
		}
	}
	want1 := []string{"ZPOPMIN", "k"}
	if len(rec.frames[1]) != len(want1) {
		t.Fatalf("frame[1] arity %d want %d", len(rec.frames[1]), len(want1))
	}
	for i, w := range want1 {
		if string(rec.frames[1][i]) != w {
			t.Fatalf("frame[1][%d] = %q want %q", i, rec.frames[1][i], w)
		}
	}

	if err := a.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Replay sees only the two appended frames; ZPOPMIN runs against
	// {a@1, b@2}, so it pops "a", leaving "b@2" as the survivor.
	s2 := store.New()
	d2 := command.NewDispatcher(s2)
	if _, err := Replay(path, d2.Dispatch); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if _, ok, _ := s2.ZScore([]byte("k"), []byte("a")); ok {
		t.Fatal("post-replay: 'a' still present — replay did NOT pop 'a'; " +
			"the divergence witness no longer holds. If you changed the " +
			"append rule for pure-update ZADD, update both witness tests " +
			"and the spec §AOF accepted divergence section.")
	}
	score, ok, _ := s2.ZScore([]byte("k"), []byte("b"))
	if !ok || score != 2 {
		t.Fatalf("post-replay survivor: ZScore(b)=(%v,%v) want (2,true) — "+
			"original survivor would have been a@3, but replay survivor is b@2", score, ok)
	}
}

// arrayElementPayload mirrors the dispatcher_test helper, copied here so this
// test file remains self-contained (different package).
func arrayElementPayload(t *testing.T, v resp.Value, i int) resp.Value {
	t.Helper()
	elements, ok := v.ArrayElements()
	if !ok {
		t.Fatalf("expected array, got non-array")
	}
	if i < 0 || i >= len(elements) {
		t.Fatalf("index %d out of range (len=%d)", i, len(elements))
	}
	return elements[i]
}
