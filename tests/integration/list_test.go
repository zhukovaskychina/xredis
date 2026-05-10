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

func assertFlatBulkArrayResponse(t *testing.T, conn net.Conn, reader *bufio.Reader, request, want string) {
	t.Helper()
	got := sendAndReadFlatBulkArray(t, conn, reader, request)
	if got != want {
		t.Fatalf("expected response %q, got %q", want, got)
	}
}

func sendAndReadFlatBulkArray(t *testing.T, conn net.Conn, reader *bufio.Reader, request string) string {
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
	var b strings.Builder
	b.WriteString(head)
	for i := 0; i < n; i++ {
		part, err := readRESPResponse(reader)
		if err != nil {
			t.Fatalf("read array element %d: %v", i, err)
		}
		b.WriteString(part)
	}
	return b.String()
}

func TestListEndToEndOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("RPUSH", "a", "1", "2", "3"), ":3\r\n")
	assertFlatBulkArrayResponse(t, conn, reader, respCommand("LRANGE", "a", "0", "-1"), "*3\r\n$1\r\n1\r\n$1\r\n2\r\n$1\r\n3\r\n")

	assertResponse(t, conn, reader, respCommand("LPUSH", "b", "a", "b"), ":2\r\n")
	assertFlatBulkArrayResponse(t, conn, reader, respCommand("LRANGE", "b", "0", "-1"), "*2\r\n$1\r\nb\r\n$1\r\na\r\n")

	assertResponse(t, conn, reader, respCommand("LPOP", "a"), "$1\r\n1\r\n")
	assertResponse(t, conn, reader, respCommand("RPOP", "a"), "$1\r\n3\r\n")

	assertResponse(t, conn, reader, respCommand("LLEN", "a"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("LINDEX", "a", "0"), "$1\r\n2\r\n")
	assertResponse(t, conn, reader, respCommand("LINDEX", "a", "-1"), "$1\r\n2\r\n")
	assertResponse(t, conn, reader, respCommand("LINDEX", "a", "99"), "$-1\r\n")

	assertResponse(t, conn, reader, respCommand("LSET", "a", "0", "Z"), "+OK\r\n")
	assertResponse(t, conn, reader, respCommand("LINDEX", "a", "0"), "$1\r\nZ\r\n")

	assertResponse(t, conn, reader, respCommand("LSET", "missing", "0", "v"), "-ERR no such key\r\n")
	assertResponse(t, conn, reader, respCommand("LSET", "a", "99", "v"), "-ERR index out of range\r\n")

	assertResponse(t, conn, reader, respCommand("RPUSH", "c", "x", "y", "x"), ":3\r\n")
	assertResponse(t, conn, reader, respCommand("LREM", "c", "0", "x"), ":2\r\n")
	assertFlatBulkArrayResponse(t, conn, reader, respCommand("LRANGE", "c", "0", "-1"), "*1\r\n$1\r\ny\r\n")
}

func TestListWrongTypeOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("SET", "k", "v"), "+OK\r\n")
	assertResponse(t, conn, reader, respCommand("LPUSH", "k", "a"), "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
}

func TestListAOFPersistsAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = true
	cfg.AOFPath = path
	cfg.AOFFsync = "always"

	addr, shutdown := startAOFServer(t, cfg)
	conn := dialServer(t, addr)
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("RPUSH", "a", "1", "2", "3"), ":3\r\n")
	assertResponse(t, conn, reader, respCommand("LSET", "a", "1", "z"), "+OK\r\n")
	assertResponse(t, conn, reader, respCommand("LREM", "a", "0", "z"), ":1\r\n")
	_ = conn.Close()
	shutdown()

	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)

	assertFlatBulkArrayResponse(t, conn2, reader2, respCommand("LRANGE", "a", "0", "-1"), "*2\r\n$1\r\n1\r\n$1\r\n3\r\n")
}

func TestListLPopEmptyDeletesKeyAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list-lpop.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = true
	cfg.AOFPath = path
	cfg.AOFFsync = "always"

	addr, shutdown := startAOFServer(t, cfg)
	conn := dialServer(t, addr)
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("RPUSH", "a", "x"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("LPOP", "a"), "$1\r\nx\r\n")
	_ = conn.Close()
	shutdown()

	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)

	assertResponse(t, conn2, reader2, respCommand("EXISTS", "a"), ":0\r\n")
}

func TestListExpirePersistsAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list-ttl.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = true
	cfg.AOFPath = path
	cfg.AOFFsync = "always"

	addr1, shutdown1 := startAOFServer(t, cfg)
	conn1 := dialServer(t, addr1)
	reader1 := bufio.NewReader(conn1)

	assertResponse(t, conn1, reader1, respCommand("RPUSH", "k", "a"), ":1\r\n")
	assertResponse(t, conn1, reader1, respCommand("EXPIRE", "k", "60"), ":1\r\n")
	_ = conn1.Close()
	shutdown1()

	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)

	assertFlatBulkArrayResponse(t, conn2, reader2, respCommand("LRANGE", "k", "0", "-1"), "*1\r\n$1\r\na\r\n")
	ttl := readIntegerResponse(t, conn2, reader2, respCommand("TTL", "k"))
	if ttl < 1 || ttl > 60 {
		t.Fatalf("expected TTL in [1,60] after replay, got %d", ttl)
	}
}

func TestHashAndListCoexistOverTCP(t *testing.T) {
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
	assertResponse(t, conn, reader, respCommand("HGET", "h", "f"), "$1\r\nv\r\n")
	assertFlatBulkArrayResponse(t, conn, reader, respCommand("LRANGE", "l", "0", "-1"), "*1\r\n$1\r\na\r\n")
}
