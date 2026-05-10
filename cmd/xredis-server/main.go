package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"xredis/internal/command"
	"xredis/internal/config"
	"xredis/internal/persistence"
	"xredis/internal/server"
	"xredis/internal/store"
)

func main() {
	cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func parseFlags(args []string) (config.Config, error) {
	cfg := config.Default()
	fs := flag.NewFlagSet("xredis-server", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	fs.StringVar(&cfg.Bind, "bind", cfg.Bind, "bind address")
	fs.IntVar(&cfg.Port, "port", cfg.Port, "listen port")

	var noAOF bool
	fs.BoolVar(&noAOF, "no-aof", false, "disable AOF persistence")
	fs.StringVar(&cfg.AOFPath, "aof-path", cfg.AOFPath, "AOF file path")
	fs.StringVar(&cfg.AOFFsync, "aof-fsync", cfg.AOFFsync, "AOF fsync mode: always|everysec|no")
	fs.BoolVar(&cfg.AOFStrict, "aof-strict", cfg.AOFStrict, "strict AOF append errors")

	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	if noAOF {
		cfg.AOFEnabled = false
	}

	return cfg, nil
}

func run(ctx context.Context, cfg config.Config) (err error) {
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("invalid config: %w", err)
	}

	kv := store.New()

	var aof *persistence.AOF
	if cfg.AOFEnabled {
		replayDispatcher := command.NewDispatcher(kv)
		if _, err := persistence.Replay(cfg.AOFPath, replayDispatcher.Dispatch); err != nil {
			return fmt.Errorf("replay aof %q: %w", cfg.AOFPath, err)
		}
	}

	stopCleanup := kv.StartCleanup(cfg.CleanupInterval)

	if cfg.AOFEnabled {
		aof, err = persistence.Open(cfg.AOFPath, cfg.AOFFsync, cfg.AOFStrict)
		if err != nil {
			stopCleanup()
			return fmt.Errorf("open aof %q: %w", cfg.AOFPath, err)
		}
		defer func() {
			stopCleanup()
			if cerr := aof.Close(); err == nil && cerr != nil {
				err = fmt.Errorf("close aof: %w", cerr)
			}
		}()
	} else {
		defer stopCleanup()
	}

	dispatcherOpts := []command.Option{command.WithClock(time.Now)}
	if aof != nil {
		dispatcherOpts = append(dispatcherOpts, command.WithAppender(aof))
	}
	dispatcher := command.NewDispatcher(kv, dispatcherOpts...)
	srv := server.New(cfg, dispatcher)
	if err := srv.Start(); err != nil {
		return fmt.Errorf("start server: %w", err)
	}

	<-ctx.Done()
	if err := srv.Close(); err != nil {
		return fmt.Errorf("close server: %w", err)
	}
	return nil
}
