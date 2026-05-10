package integration_test

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"xredis/internal/command"
	"xredis/internal/config"
	"xredis/internal/persistence"
	"xredis/internal/server"
	"xredis/internal/store"
)

func TestAOFPersistenceRoundTrip(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "xredis.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.CleanupInterval = 25 * time.Millisecond
	cfg.AOFEnabled = true
	cfg.AOFFsync = "always"
	cfg.AOFPath = aofPath

	addr1, shutdown1 := startAOFServer(t, cfg)
	conn1 := dialServer(t, addr1)
	reader1 := bufio.NewReader(conn1)
	assertResponse(t, conn1, reader1, respCommand("SET", "hello", "world"), "+OK\r\n")
	assertResponse(t, conn1, reader1, respCommand("SET", "mortal", "alive"), "+OK\r\n")
	future := strconv.FormatInt(time.Now().Add(5*time.Minute).Unix(), 10)
	assertResponse(t, conn1, reader1, respCommand("EXPIREAT", "mortal", future), ":1\r\n")
	assertResponse(t, conn1, reader1, respCommand("SET", "gone", "x"), "+OK\r\n")
	assertResponse(t, conn1, reader1, respCommand("DEL", "gone"), ":1\r\n")
	_ = conn1.Close()
	shutdown1()

	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)
	assertResponse(t, conn2, reader2, respCommand("GET", "hello"), "$5\r\nworld\r\n")
	assertResponse(t, conn2, reader2, respCommand("EXISTS", "mortal"), ":1\r\n")
}

func TestAOFPersistenceWithExpireRewriteSurvivesRestart(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "xredis.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.CleanupInterval = 25 * time.Millisecond
	cfg.AOFEnabled = true
	cfg.AOFFsync = "always"
	cfg.AOFPath = aofPath

	addr1, shutdown1 := startAOFServer(t, cfg)
	conn1 := dialServer(t, addr1)
	reader1 := bufio.NewReader(conn1)
	assertResponse(t, conn1, reader1, respCommand("SET", "key", "v"), "+OK\r\n")
	assertResponse(t, conn1, reader1, respCommand("EXPIRE", "key", "3600"), ":1\r\n")
	_ = conn1.Close()
	shutdown1()

	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)
	assertResponse(t, conn2, reader2, respCommand("GET", "key"), "$1\r\nv\r\n")
	ttl := readIntegerResponse(t, conn2, reader2, respCommand("TTL", "key"))
	if ttl < 1 || ttl > 3600 {
		t.Fatalf("expected TTL in [1,3600], got %d", ttl)
	}
}

func TestAOFPersistenceTailTruncationRecovers(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "xredis.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.CleanupInterval = 25 * time.Millisecond
	cfg.AOFEnabled = true
	cfg.AOFFsync = "always"
	cfg.AOFPath = aofPath

	addr1, shutdown1 := startAOFServer(t, cfg)
	conn1 := dialServer(t, addr1)
	reader1 := bufio.NewReader(conn1)
	assertResponse(t, conn1, reader1, respCommand("SET", "a", "1"), "+OK\r\n")
	assertResponse(t, conn1, reader1, respCommand("SET", "b", "2"), "+OK\r\n")
	_ = conn1.Close()
	shutdown1()

	infoBefore, err := os.Stat(aofPath)
	if err != nil {
		t.Fatalf("stat aof before append garbage: %v", err)
	}
	if err := appendGarbage(aofPath, []byte("*3\r\n$3\r")); err != nil {
		t.Fatalf("append garbage: %v", err)
	}

	addr2, shutdown2 := startAOFServer(t, cfg)
	defer shutdown2()
	conn2 := dialServer(t, addr2)
	defer conn2.Close()
	reader2 := bufio.NewReader(conn2)
	assertResponse(t, conn2, reader2, respCommand("GET", "a"), "$1\r\n1\r\n")
	assertResponse(t, conn2, reader2, respCommand("GET", "b"), "$1\r\n2\r\n")

	infoAfter, err := os.Stat(aofPath)
	if err != nil {
		t.Fatalf("stat aof after replay: %v", err)
	}
	if infoAfter.Size() != infoBefore.Size() {
		t.Fatalf("expected truncated size %d, got %d", infoBefore.Size(), infoAfter.Size())
	}
}

func TestAOFDisabledNoFileCreated(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "disabled.aof")
	cfg := config.Default()
	cfg.Port = 0
	cfg.CleanupInterval = 25 * time.Millisecond
	cfg.AOFEnabled = false
	cfg.AOFPath = aofPath

	addr, shutdown := startAOFServer(t, cfg)
	conn := dialServer(t, addr)
	reader := bufio.NewReader(conn)
	assertResponse(t, conn, reader, respCommand("SET", "k", "v"), "+OK\r\n")
	_ = conn.Close()
	shutdown()

	if _, err := os.Stat(aofPath); !os.IsNotExist(err) {
		t.Fatalf("expected no aof file, stat err=%v", err)
	}
}

func startAOFServer(t *testing.T, cfg config.Config) (addr string, shutdown func()) {
	t.Helper()

	if err := cfg.Validate(); err != nil {
		t.Fatalf("invalid config: %v", err)
	}

	kv := store.New()
	if cfg.AOFEnabled {
		replayDispatcher := command.NewDispatcher(kv)
		if _, err := persistence.Replay(cfg.AOFPath, replayDispatcher.Dispatch); err != nil {
			t.Fatalf("replay failed: %v", err)
		}
	}

	stopCleanup := kv.StartCleanup(cfg.CleanupInterval)

	var aof *persistence.AOF
	var dispatcher *command.Dispatcher
	if cfg.AOFEnabled {
		var err error
		aof, err = persistence.Open(cfg.AOFPath, cfg.AOFFsync, cfg.AOFStrict)
		if err != nil {
			stopCleanup()
			t.Fatalf("open aof failed: %v", err)
		}
		dispatcher = command.NewDispatcher(kv, command.WithAppender(aof))
	} else {
		dispatcher = command.NewDispatcher(kv)
	}

	srv := server.New(cfg, dispatcher)
	if err := srv.Start(); err != nil {
		stopCleanup()
		if aof != nil {
			_ = aof.Close()
		}
		t.Fatalf("start server failed: %v", err)
	}

	return srv.Addr().String(), func() {
		if err := srv.Close(); err != nil {
			t.Fatalf("close server failed: %v", err)
		}
		stopCleanup()
		if aof != nil {
			if err := aof.Close(); err != nil {
				t.Fatalf("close aof failed: %v", err)
			}
		}
	}
}

func appendGarbage(path string, garbage []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(garbage)
	return err
}
