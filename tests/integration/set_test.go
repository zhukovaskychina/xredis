package integration_test

import (
	"bufio"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"xredis/internal/config"
)

// readFlatBulkArrayAsStringSet sends `request` over `conn`, parses the
// returned RESP flat-bulk array, and returns BOTH the parsed string set AND
// the array length. Returning the count separately lets callers detect a
// reply that contains accidental duplicate elements (which would silently
// collapse if we only returned a `map`).
func readFlatBulkArrayAsStringSet(t *testing.T, conn net.Conn, reader *bufio.Reader, request string) (set map[string]struct{}, count int) {
	t.Helper()
	if _, err := conn.Write([]byte(request)); err != nil {
		t.Fatalf("Write returned error: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("SetReadDeadline returned error: %v", err)
	}
	head, err := readRESPResponse(reader)
	if err != nil {
		t.Fatalf("read array head: %v", err)
	}
	if !strings.HasPrefix(head, "*") {
		t.Fatalf("expected array head, got %q", head)
	}
	n, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(head, "*"), "\r\n"))
	if err != nil {
		t.Fatalf("parse array length: %v", err)
	}
	set = make(map[string]struct{}, n)
	for i := 0; i < n; i++ {
		part, err := readRESPResponse(reader)
		if err != nil {
			t.Fatalf("read array element %d: %v", i, err)
		}
		if !strings.HasPrefix(part, "$") {
			t.Fatalf("expected bulk-string element %d, got %q", i, part)
		}
		// Format: "$L\r\nbody\r\n"; strip the header and trailing CRLF.
		newline := strings.Index(part, "\r\n")
		if newline < 0 {
			t.Fatalf("malformed bulk header %q", part)
		}
		body := part[newline+2 : len(part)-2]
		set[body] = struct{}{}
	}
	return set, n
}

func assertSetEqualityResponse(t *testing.T, conn net.Conn, reader *bufio.Reader, request string, want map[string]struct{}) {
	t.Helper()
	got, count := readFlatBulkArrayAsStringSet(t, conn, reader, request)
	if count != len(want) {
		t.Fatalf("RESP array length %d != len(want) %d", count, len(want))
	}
	if len(got) != len(want) {
		t.Fatalf("parsed set size %d != len(want) %d (possible duplicate elements in reply)", len(got), len(want))
	}
	for k := range want {
		if _, ok := got[k]; !ok {
			t.Fatalf("missing member %q in reply (got %v)", k, got)
		}
	}
}

func TestSetEndToEndOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("SADD", "s", "a", "b", "c"), ":3\r\n")
	assertResponse(t, conn, reader, respCommand("SADD", "s", "a", "d"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("SCARD", "s"), ":4\r\n")
	assertResponse(t, conn, reader, respCommand("SISMEMBER", "s", "a"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("SISMEMBER", "s", "z"), ":0\r\n")
	assertResponse(t, conn, reader, respCommand("SISMEMBER", "missing", "a"), ":0\r\n")

	assertSetEqualityResponse(t, conn, reader, respCommand("SMEMBERS", "s"),
		map[string]struct{}{"a": {}, "b": {}, "c": {}, "d": {}})

	assertResponse(t, conn, reader, respCommand("SREM", "s", "b", "z"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("SCARD", "s"), ":3\r\n")
	assertSetEqualityResponse(t, conn, reader, respCommand("SMEMBERS", "s"),
		map[string]struct{}{"a": {}, "c": {}, "d": {}})

	assertResponse(t, conn, reader, respCommand("SCARD", "missing"), ":0\r\n")
	assertResponse(t, conn, reader, respCommand("SMEMBERS", "missing"), "*0\r\n")
}

func TestSetMultiKeyOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("SADD", "a", "1", "2", "3"), ":3\r\n")
	assertResponse(t, conn, reader, respCommand("SADD", "b", "2", "3", "4"), ":3\r\n")
	assertResponse(t, conn, reader, respCommand("SADD", "c", "3", "4", "5"), ":3\r\n")

	assertSetEqualityResponse(t, conn, reader, respCommand("SUNION", "a", "b"),
		map[string]struct{}{"1": {}, "2": {}, "3": {}, "4": {}})
	assertSetEqualityResponse(t, conn, reader, respCommand("SUNION", "a", "b", "c"),
		map[string]struct{}{"1": {}, "2": {}, "3": {}, "4": {}, "5": {}})

	assertSetEqualityResponse(t, conn, reader, respCommand("SINTER", "a", "b"),
		map[string]struct{}{"2": {}, "3": {}})
	assertSetEqualityResponse(t, conn, reader, respCommand("SINTER", "a", "b", "c"),
		map[string]struct{}{"3": {}})

	assertSetEqualityResponse(t, conn, reader, respCommand("SDIFF", "a", "b"),
		map[string]struct{}{"1": {}})
	assertSetEqualityResponse(t, conn, reader, respCommand("SDIFF", "a", "b", "c"),
		map[string]struct{}{"1": {}})

	// Single-key form is valid for the multi-key commands.
	assertSetEqualityResponse(t, conn, reader, respCommand("SUNION", "a"),
		map[string]struct{}{"1": {}, "2": {}, "3": {}})
	assertSetEqualityResponse(t, conn, reader, respCommand("SINTER", "a"),
		map[string]struct{}{"1": {}, "2": {}, "3": {}})
	assertSetEqualityResponse(t, conn, reader, respCommand("SDIFF", "a"),
		map[string]struct{}{"1": {}, "2": {}, "3": {}})

	// Missing keys are treated as empty sets.
	assertResponse(t, conn, reader, respCommand("SUNION", "missing1", "missing2"), "*0\r\n")
	assertResponse(t, conn, reader, respCommand("SINTER", "a", "missing"), "*0\r\n")
}

func TestSetWrongTypeOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	wrong := "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"

	assertResponse(t, conn, reader, respCommand("SET", "k", "v"), "+OK\r\n")
	assertResponse(t, conn, reader, respCommand("SADD", "k", "m"), wrong)
	assertResponse(t, conn, reader, respCommand("SREM", "k", "m"), wrong)
	assertResponse(t, conn, reader, respCommand("SMEMBERS", "k"), wrong)
	assertResponse(t, conn, reader, respCommand("SISMEMBER", "k", "m"), wrong)
	assertResponse(t, conn, reader, respCommand("SCARD", "k"), wrong)

	// Multi-key wrong-type: build a real set and test mixing it with the string key.
	assertResponse(t, conn, reader, respCommand("SADD", "s", "x"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("SUNION", "s", "k"), wrong)
	assertResponse(t, conn, reader, respCommand("SINTER", "s", "k"), wrong)
	assertResponse(t, conn, reader, respCommand("SDIFF", "s", "k"), wrong)
	assertResponse(t, conn, reader, respCommand("SUNION", "k", "s"), wrong)
}

func TestSetAOFPersistsAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "set.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = true
	cfg.AOFPath = path
	cfg.AOFFsync = "always"

	addr, shutdown := startAOFServer(t, cfg)
	conn := dialServer(t, addr)
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("SADD", "a", "1", "2", "3"), ":3\r\n")
	assertResponse(t, conn, reader, respCommand("SREM", "a", "2"), ":1\r\n")
	_ = conn.Close()
	shutdown()

	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)

	assertSetEqualityResponse(t, conn2, reader2, respCommand("SMEMBERS", "a"),
		map[string]struct{}{"1": {}, "3": {}})
}

func TestSetSRemEmptyDeletesKeyAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "set-srem.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = true
	cfg.AOFPath = path
	cfg.AOFFsync = "always"

	addr, shutdown := startAOFServer(t, cfg)
	conn := dialServer(t, addr)
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("SADD", "a", "x"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("SREM", "a", "x"), ":1\r\n")
	_ = conn.Close()
	shutdown()

	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)

	assertResponse(t, conn2, reader2, respCommand("EXISTS", "a"), ":0\r\n")
}

func TestSetExpirePersistsAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "set-ttl.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = true
	cfg.AOFPath = path
	cfg.AOFFsync = "always"

	addr1, shutdown1 := startAOFServer(t, cfg)
	conn1 := dialServer(t, addr1)
	reader1 := bufio.NewReader(conn1)

	assertResponse(t, conn1, reader1, respCommand("SADD", "k", "m"), ":1\r\n")
	assertResponse(t, conn1, reader1, respCommand("EXPIRE", "k", "60"), ":1\r\n")
	_ = conn1.Close()
	shutdown1()

	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)

	assertSetEqualityResponse(t, conn2, reader2, respCommand("SMEMBERS", "k"),
		map[string]struct{}{"m": {}})
	ttl := readIntegerResponse(t, conn2, reader2, respCommand("TTL", "k"))
	if ttl < 1 || ttl > 60 {
		t.Fatalf("expected TTL in [1,60] after replay, got %d", ttl)
	}
}

func TestSetCoexistsWithHashAndListOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("HSET", "h", "f", "v"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("RPUSH", "l", "a"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("SADD", "s", "m"), ":1\r\n")

	assertResponse(t, conn, reader, respCommand("HGET", "h", "f"), "$1\r\nv\r\n")
	assertFlatBulkArrayResponse(t, conn, reader, respCommand("LRANGE", "l", "0", "-1"), "*1\r\n$1\r\na\r\n")
	assertSetEqualityResponse(t, conn, reader, respCommand("SMEMBERS", "s"),
		map[string]struct{}{"m": {}})
}
