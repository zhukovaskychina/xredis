package integration_test

import (
	"bufio"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"xredis/internal/config"
)

// readArrayParts reads a RESP array response and returns the bulk-string
// payloads in array order. ZSet WITHSCORES interleaves member/score pairs,
// so the caller asserts on the flat slice. Null bulk elements are returned
// as empty strings; no ZSet command should produce them.
func readArrayParts(t *testing.T, conn net.Conn, reader *bufio.Reader, request string) []string {
	t.Helper()
	if _, err := conn.Write([]byte(request)); err != nil {
		t.Fatalf("write: %v", err)
	}
	head, err := readRESPResponse(reader)
	if err != nil {
		t.Fatalf("read array head: %v", err)
	}
	if !strings.HasPrefix(head, "*") {
		t.Fatalf("expected array, got %q", head)
	}
	n, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(head, "*"), "\r\n"))
	if err != nil {
		t.Fatalf("parse array length %q: %v", head, err)
	}
	parts := make([]string, 0, n)
	for i := 0; i < n; i++ {
		part, err := readRESPResponse(reader)
		if err != nil {
			t.Fatalf("read element %d: %v", i, err)
		}
		if !strings.HasPrefix(part, "$") {
			t.Fatalf("element %d not a bulk string: %q", i, part)
		}
		newline := strings.Index(part, "\r\n")
		if newline < 0 {
			t.Fatalf("malformed bulk header %q", part)
		}
		body := part[newline+2 : len(part)-2]
		parts = append(parts, body)
	}
	return parts
}

func assertZSetArrayOrdered(t *testing.T, conn net.Conn, reader *bufio.Reader, request string, want []string) {
	t.Helper()
	got := readArrayParts(t, conn, reader, request)
	if len(got) != len(want) {
		t.Fatalf("array len %d != want %d (got=%v want=%v)", len(got), len(want), got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("element %d = %q want %q (full got=%v)", i, got[i], want[i], got)
		}
	}
}

func TestZSetEndToEndOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	// ZADD basic.
	assertResponse(t, conn, reader, respCommand("ZADD", "k", "1", "a"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("ZADD", "k", "2", "b", "3", "c"), ":2\r\n")
	assertResponse(t, conn, reader, respCommand("ZADD", "k", "5", "a"), ":0\r\n") // pure update
	assertResponse(t, conn, reader, respCommand("ZSCORE", "k", "a"), "$1\r\n5\r\n")
	assertResponse(t, conn, reader, respCommand("ZCARD", "k"), ":3\r\n")

	// ZRANGE.
	assertZSetArrayOrdered(t, conn, reader, respCommand("ZRANGE", "k", "0", "-1"),
		[]string{"b", "c", "a"})
	assertZSetArrayOrdered(t, conn, reader, respCommand("ZRANGE", "k", "0", "-1", "WITHSCORES"),
		[]string{"b", "2", "c", "3", "a", "5"})

	// ZREVRANGE.
	assertZSetArrayOrdered(t, conn, reader, respCommand("ZREVRANGE", "k", "0", "-1"),
		[]string{"a", "c", "b"})

	// ZRANGEBYSCORE.
	assertZSetArrayOrdered(t, conn, reader, respCommand("ZRANGEBYSCORE", "k", "2", "5"),
		[]string{"b", "c", "a"})
	assertZSetArrayOrdered(t, conn, reader, respCommand("ZRANGEBYSCORE", "k", "(2", "5"),
		[]string{"c", "a"})
	assertZSetArrayOrdered(t, conn, reader, respCommand("ZRANGEBYSCORE", "k", "-inf", "+inf"),
		[]string{"b", "c", "a"})

	// ZRANK.
	assertResponse(t, conn, reader, respCommand("ZRANK", "k", "b"), ":0\r\n")
	assertResponse(t, conn, reader, respCommand("ZRANK", "k", "a"), ":2\r\n")
	assertResponse(t, conn, reader, respCommand("ZRANK", "k", "missing"), "$-1\r\n")

	// ZINCRBY (5 + 0.5 = 5.5).
	assertResponse(t, conn, reader, respCommand("ZINCRBY", "k", "0.5", "a"), "$3\r\n5.5\r\n")

	// ZREM.
	assertResponse(t, conn, reader, respCommand("ZREM", "k", "missing", "a"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("ZCARD", "k"), ":2\r\n")

	// ZPOPMIN / ZPOPMAX.
	assertZSetArrayOrdered(t, conn, reader, respCommand("ZPOPMIN", "k"),
		[]string{"b", "2"})
	assertZSetArrayOrdered(t, conn, reader, respCommand("ZPOPMAX", "k"),
		[]string{"c", "3"})
	// Now empty: ZPOPMIN on missing returns empty array.
	assertZSetArrayOrdered(t, conn, reader, respCommand("ZPOPMIN", "k"), []string{})
}

func TestZSetWrongTypeAndArityOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("SET", "s", "hello"), "+OK\r\n")
	assertResponse(t, conn, reader, respCommand("ZADD", "s", "1", "m"),
		"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
	assertResponse(t, conn, reader, respCommand("ZADD"),
		"-ERR wrong number of arguments\r\n")
	assertResponse(t, conn, reader, respCommand("ZADD", "k", "abc", "m"),
		"-ERR value is not a valid float\r\n")
	assertResponse(t, conn, reader, respCommand("ZADD", "k", "nan", "m"),
		"-ERR value is not a valid float\r\n")
	assertResponse(t, conn, reader, respCommand("ZADD", "k", "inf", "m"),
		"-ERR value is not a valid float\r\n")
	assertResponse(t, conn, reader, respCommand("ZRANGEBYSCORE", "k", "abc", "1"),
		"-ERR min or max is not a float\r\n")
}

func TestZSetTieBreakOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("ZADD", "k", "5", "delta", "5", "alpha", "5", "charlie"), ":3\r\n")
	assertZSetArrayOrdered(t, conn, reader, respCommand("ZRANGE", "k", "0", "-1"),
		[]string{"alpha", "charlie", "delta"})
	assertZSetArrayOrdered(t, conn, reader, respCommand("ZPOPMIN", "k"),
		[]string{"alpha", "5"})
}

func TestZSetScoreFormattingOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	// Frozen FormatScore representations.
	cases := []struct {
		score string
		want  string
	}{
		{"42", "42"},
		{"-1", "-1"},
		{"0", "0"},
		{"3.14", "3.14"},
		{"1e20", "1e+20"},
	}
	for _, c := range cases {
		assertResponse(t, conn, reader, respCommand("ZADD", "k", c.score, "m"), ":1\r\n")
		assertResponse(t, conn, reader, respCommand("ZSCORE", "k", "m"),
			"$"+strconv.Itoa(len(c.want))+"\r\n"+c.want+"\r\n")
		assertResponse(t, conn, reader, respCommand("ZREM", "k", "m"), ":1\r\n")
	}
}

func TestZSetExpirePreservedOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("ZADD", "k", "1", "a"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("EXPIRE", "k", "60"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("ZADD", "k", "2", "b"), ":1\r\n")
	// TTL must still be in (0, 60].
	parts := readArrayParts // alias to keep linter quiet on non-array paths
	_ = parts
	if _, err := conn.Write([]byte(respCommand("TTL", "k"))); err != nil {
		t.Fatalf("write TTL: %v", err)
	}
	resp, err := readRESPResponse(reader)
	if err != nil {
		t.Fatalf("read TTL: %v", err)
	}
	if !strings.HasPrefix(resp, ":") || !strings.HasSuffix(resp, "\r\n") {
		t.Fatalf("TTL not integer: %q", resp)
	}
	v, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(resp, ":"), "\r\n"))
	if err != nil {
		t.Fatalf("parse TTL: %v", err)
	}
	if v <= 0 || v > 60 {
		t.Fatalf("TTL %d out of (0,60]", v)
	}
}

func TestZSetAOFRoundTripOverTCP(t *testing.T) {
	dir := t.TempDir()
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = true
	cfg.AOFFsync = "always"
	cfg.AOFPath = filepath.Join(dir, "x.aof")

	// Phase 1: write with AOF on.
	addr, shutdown := startAOFServer(t, cfg)
	conn := dialServer(t, addr)
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("ZADD", "k", "1", "a", "2", "b"), ":2\r\n")
	assertResponse(t, conn, reader, respCommand("ZINCRBY", "k", "0.5", "a"), "$3\r\n1.5\r\n")
	assertResponse(t, conn, reader, respCommand("ZREM", "k", "b"), ":1\r\n")
	conn.Close()
	shutdown()

	// Phase 2: restart, AOF replays.
	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)

	assertResponse(t, conn2, reader2, respCommand("ZCARD", "k"), ":1\r\n")
	assertResponse(t, conn2, reader2, respCommand("ZSCORE", "k", "a"), "$3\r\n1.5\r\n")
	assertResponse(t, conn2, reader2, respCommand("ZSCORE", "k", "b"), "$-1\r\n")
}
