package main

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"xredis/internal/config"
	"xredis/internal/persistence"
	"xredis/internal/resp"
)

func TestParseFlagsDefaults(t *testing.T) {
	cfg, err := parseFlags(nil)
	if err != nil {
		t.Fatalf("parseFlags returned error: %v", err)
	}

	want := config.Default()
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("parseFlags defaults mismatch: got=%+v want=%+v", cfg, want)
	}
}

func TestParseFlagsNoAOFDisablesAOF(t *testing.T) {
	cfg, err := parseFlags([]string{"-no-aof"})
	if err != nil {
		t.Fatalf("parseFlags returned error: %v", err)
	}
	if cfg.AOFEnabled {
		t.Fatal("expected AOFEnabled=false with -no-aof")
	}
}

func TestParseFlagsAOFPathOverride(t *testing.T) {
	cfg, err := parseFlags([]string{"-aof-path", "/tmp/x.aof"})
	if err != nil {
		t.Fatalf("parseFlags returned error: %v", err)
	}
	if cfg.AOFPath != "/tmp/x.aof" {
		t.Fatalf("expected AOFPath=/tmp/x.aof, got %q", cfg.AOFPath)
	}
}

func TestParseFlagsFsyncOverride(t *testing.T) {
	cfg, err := parseFlags([]string{"-aof-fsync", "always"})
	if err != nil {
		t.Fatalf("parseFlags returned error: %v", err)
	}
	if cfg.AOFFsync != "always" {
		t.Fatalf("expected AOFFsync=always, got %q", cfg.AOFFsync)
	}
}

func TestParseFlagsStrictFlag(t *testing.T) {
	cfg, err := parseFlags([]string{"-aof-strict"})
	if err != nil {
		t.Fatalf("parseFlags returned error: %v", err)
	}
	if !cfg.AOFStrict {
		t.Fatal("expected AOFStrict=true with -aof-strict")
	}
}

func TestParseFlagsBindAndPort(t *testing.T) {
	cfg, err := parseFlags([]string{"-bind", "0.0.0.0", "-port", "16379"})
	if err != nil {
		t.Fatalf("parseFlags returned error: %v", err)
	}
	if cfg.Bind != "0.0.0.0" {
		t.Fatalf("expected Bind=0.0.0.0, got %q", cfg.Bind)
	}
	if cfg.Port != 16379 {
		t.Fatalf("expected Port=16379, got %d", cfg.Port)
	}
}

func TestParseFlagsInvalidFlag(t *testing.T) {
	if _, err := parseFlags([]string{"-not-a-flag"}); err == nil {
		t.Fatal("expected parseFlags to fail on invalid flag")
	}
}

func TestRunStartsAndStopsWhenContextIsCanceled(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.CleanupInterval = 10 * time.Millisecond
	cfg.AOFPath = filepath.Join(t.TempDir(), "xredis.aof")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := run(ctx, cfg); err != nil {
		t.Fatalf("run returned error: %v", err)
	}
}

func TestRunStartsWithAOFDisabled(t *testing.T) {
	cfg := config.Default()
	cfg.Port = 0
	cfg.CleanupInterval = 10 * time.Millisecond
	cfg.AOFEnabled = false
	cfg.AOFPath = ""

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := run(ctx, cfg); err != nil {
		t.Fatalf("run returned error: %v", err)
	}
}

func TestRunReplaysExistingAOF(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "xredis.aof")
	aof, err := persistence.Open(aofPath, "always", false)
	if err != nil {
		t.Fatalf("open aof: %v", err)
	}
	if err := aof.Append([][]byte{[]byte("SET"), []byte("k"), []byte("v")}); err != nil {
		t.Fatalf("append aof: %v", err)
	}
	if err := aof.Close(); err != nil {
		t.Fatalf("close aof: %v", err)
	}

	cfg := config.Default()
	cfg.Port = 0
	cfg.CleanupInterval = 10 * time.Millisecond
	cfg.AOFPath = aofPath
	cfg.AOFFsync = "always"

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := run(ctx, cfg); err != nil {
		t.Fatalf("run returned error: %v", err)
	}

	seen := make([][][]byte, 0, 1)
	truncated, err := persistence.Replay(aofPath, func(args [][]byte) resp.Value {
		cloned := make([][]byte, len(args))
		for i := range args {
			cloned[i] = append([]byte(nil), args[i]...)
		}
		seen = append(seen, cloned)
		return resp.SimpleString("OK")
	})
	if err != nil {
		t.Fatalf("replay aof: %v", err)
	}
	if truncated {
		t.Fatal("expected replay without truncation")
	}

	want := [][][]byte{{[]byte("SET"), []byte("k"), []byte("v")}}
	if !reflect.DeepEqual(seen, want) {
		t.Fatalf("replayed frames mismatch: got=%q want=%q", seen, want)
	}
}

func TestRunFailsOnInvalidConfig(t *testing.T) {
	cfg := config.Default()
	cfg.AOFFsync = "bad-mode"
	cfg.AOFPath = filepath.Join(t.TempDir(), "xredis.aof")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := run(ctx, cfg); err == nil {
		t.Fatal("expected run to fail on invalid config")
	}
}

func TestRunFailsWhenReplayFails(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "xredis.aof")
	aof, err := persistence.Open(aofPath, "always", false)
	if err != nil {
		t.Fatalf("open aof: %v", err)
	}
	if err := aof.Append([][]byte{[]byte("BROKEN")}); err != nil {
		t.Fatalf("append aof: %v", err)
	}
	if err := aof.Close(); err != nil {
		t.Fatalf("close aof: %v", err)
	}

	cfg := config.Default()
	cfg.Port = 0
	cfg.CleanupInterval = 10 * time.Millisecond
	cfg.AOFPath = aofPath
	cfg.AOFFsync = "always"

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := run(ctx, cfg); err == nil {
		t.Fatal("expected run to fail when replay fails")
	}
}

func TestRunReplaysWhenAOFFileMissing(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "missing.aof")

	cfg := config.Default()
	cfg.Port = 0
	cfg.CleanupInterval = 10 * time.Millisecond
	cfg.AOFEnabled = true
	cfg.AOFPath = aofPath
	cfg.AOFFsync = "always"

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := run(ctx, cfg); err != nil {
		t.Fatalf("run returned error: %v", err)
	}

	info, err := os.Stat(aofPath)
	if err != nil {
		t.Fatalf("expected aof file to exist after run, stat err: %v", err)
	}
	if !info.Mode().IsRegular() {
		t.Fatalf("expected regular aof file, mode=%v", info.Mode())
	}
	if info.Size() != 0 {
		t.Fatalf("expected empty aof file, size=%d", info.Size())
	}
}
