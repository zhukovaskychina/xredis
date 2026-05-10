package integration_test

import (
	"bufio"
	"path/filepath"
	"testing"

	"xredis/internal/config"
)

func TestHashEndToEndOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("HSET", "h", "f1", "v1", "f2", "v2"), ":2\r\n")
	assertResponse(t, conn, reader, respCommand("HLEN", "h"), ":2\r\n")
	assertResponse(t, conn, reader, respCommand("HGET", "h", "f1"), "$2\r\nv1\r\n")
	if _, err := conn.Write([]byte(respCommand("HMGET", "h", "f1", "missing", "f2"))); err != nil {
		t.Fatalf("Write returned error: %v", err)
	}
	head, err := readRESPResponse(reader)
	if err != nil {
		t.Fatalf("read HMGET head failed: %v", err)
	}
	if head != "*3\r\n" {
		t.Fatalf("expected HMGET head %q, got %q", "*3\r\n", head)
	}
	v1, err := readRESPResponse(reader)
	if err != nil {
		t.Fatalf("read HMGET first item failed: %v", err)
	}
	if v1 != "$2\r\nv1\r\n" {
		t.Fatalf("expected HMGET first item %q, got %q", "$2\r\nv1\r\n", v1)
	}
	nilItem, err := readRESPResponse(reader)
	if err != nil {
		t.Fatalf("read HMGET second item failed: %v", err)
	}
	if nilItem != "$-1\r\n" {
		t.Fatalf("expected HMGET second item %q, got %q", "$-1\r\n", nilItem)
	}
	v2, err := readRESPResponse(reader)
	if err != nil {
		t.Fatalf("read HMGET third item failed: %v", err)
	}
	if v2 != "$2\r\nv2\r\n" {
		t.Fatalf("expected HMGET third item %q, got %q", "$2\r\nv2\r\n", v2)
	}
	assertResponse(t, conn, reader, respCommand("HEXISTS", "h", "f1"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("HDEL", "h", "f1"), ":1\r\n")
	if _, err := conn.Write([]byte(respCommand("HKEYS", "h"))); err != nil {
		t.Fatalf("Write returned error: %v", err)
	}
	keysHead, err := readRESPResponse(reader)
	if err != nil {
		t.Fatalf("read HKEYS head failed: %v", err)
	}
	if keysHead != "*1\r\n" {
		t.Fatalf("expected HKEYS head %q, got %q", "*1\r\n", keysHead)
	}
	keyItem, err := readRESPResponse(reader)
	if err != nil {
		t.Fatalf("read HKEYS first item failed: %v", err)
	}
	if keyItem != "$2\r\nf2\r\n" {
		t.Fatalf("expected HKEYS first item %q, got %q", "$2\r\nf2\r\n", keyItem)
	}
}

func TestHashWrongTypeOverTCP(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = false

	addr, shutdown := startAOFServer(t, cfg)
	defer shutdown()

	conn := dialServer(t, addr)
	defer conn.Close()
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("SET", "k", "v"), "+OK\r\n")
	assertResponse(t, conn, reader, respCommand("HGET", "k", "f"), "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
	assertResponse(t, conn, reader, respCommand("GET", "k"), "$1\r\nv\r\n")
}

func TestHashAOFPersistsAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hash.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = true
	cfg.AOFPath = path
	cfg.AOFFsync = "always"

	addr, shutdown := startAOFServer(t, cfg)
	conn := dialServer(t, addr)
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("HSET", "h", "f1", "v1", "f2", "v2"), ":2\r\n")
	assertResponse(t, conn, reader, respCommand("HDEL", "h", "f1"), ":1\r\n")
	_ = conn.Close()
	shutdown()

	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)

	assertResponse(t, conn2, reader2, respCommand("HLEN", "h"), ":1\r\n")
	assertResponse(t, conn2, reader2, respCommand("HGET", "h", "f2"), "$2\r\nv2\r\n")
	assertResponse(t, conn2, reader2, respCommand("HEXISTS", "h", "f1"), ":0\r\n")
}

func TestHashExpirePersistsAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hash-ttl.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = true
	cfg.AOFPath = path
	cfg.AOFFsync = "always"

	addr1, shutdown1 := startAOFServer(t, cfg)
	conn1 := dialServer(t, addr1)
	reader1 := bufio.NewReader(conn1)

	assertResponse(t, conn1, reader1, respCommand("HSET", "h", "f", "v"), ":1\r\n")
	assertResponse(t, conn1, reader1, respCommand("EXPIRE", "h", "3600"), ":1\r\n")
	_ = conn1.Close()
	shutdown1()

	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)

	assertResponse(t, conn2, reader2, respCommand("HGET", "h", "f"), "$1\r\nv\r\n")
	ttl := readIntegerResponse(t, conn2, reader2, respCommand("TTL", "h"))
	if ttl < 1 || ttl > 3600 {
		t.Fatalf("expected TTL in [1,3600] after replay, got %d", ttl)
	}
}

func TestHashHDelToEmptyAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hash-empty.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.AOFEnabled = true
	cfg.AOFPath = path
	cfg.AOFFsync = "always"

	addr, shutdown := startAOFServer(t, cfg)
	conn := dialServer(t, addr)
	reader := bufio.NewReader(conn)

	assertResponse(t, conn, reader, respCommand("HSET", "h", "f", "v"), ":1\r\n")
	assertResponse(t, conn, reader, respCommand("HDEL", "h", "f"), ":1\r\n")
	_ = conn.Close()
	shutdown()

	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)

	assertResponse(t, conn2, reader2, respCommand("EXISTS", "h"), ":0\r\n")
}
