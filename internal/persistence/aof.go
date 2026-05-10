package persistence

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"xredis/internal/resp"
)

type fsyncer interface {
	fsync() error
}

type fileFsyncer struct {
	file *os.File
}

func (f *fileFsyncer) fsync() error {
	return f.file.Sync()
}

type AOF struct {
	mu        sync.Mutex
	stateMu   sync.Mutex
	file      *os.File
	fsync     fsyncer
	mode      string
	strict    bool
	broken    error
	closed    bool
	closeErr  error
	stopCh    chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
	closeDone chan struct{}
}

func Open(path string, fsync string, strict bool) (*AOF, error) {
	return newAOFWithInterval(path, fsync, strict, time.Second, nil)
}

func newAOFWithInterval(path string, fsync string, strict bool, interval time.Duration, fs fsyncer) (*AOF, error) {
	if path == "" {
		return nil, errors.New("aof path must not be empty")
	}
	switch fsync {
	case "always", "everysec", "no":
	default:
		return nil, fmt.Errorf("invalid AOF fsync mode: %q", fsync)
	}

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	if fs == nil {
		fs = &fileFsyncer{file: f}
	}
	a := &AOF{
		file:      f,
		fsync:     fs,
		mode:      fsync,
		strict:    strict,
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
		closeDone: make(chan struct{}),
	}

	if fsync == "everysec" {
		if interval <= 0 {
			interval = time.Second
		}
		go a.runEverysec(interval)
	} else {
		close(a.doneCh)
	}

	return a, nil
}

func (a *AOF) runEverysec(interval time.Duration) {
	defer close(a.doneCh)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := a.fsync.fsync(); err != nil {
				a.markBroken(err)
			}
		case <-a.stopCh:
			return
		}
	}
}

func (a *AOF) Lock() {
	a.mu.Lock()
}

func (a *AOF) Unlock() {
	a.mu.Unlock()
}

func (a *AOF) Append(args [][]byte) error {
	a.stateMu.Lock()
	defer a.stateMu.Unlock()

	if a.broken != nil {
		return a.broken
	}
	if a.closed {
		if a.closeErr != nil {
			return a.closeErr
		}
		return errors.New("aof is closed")
	}

	values := make([]resp.Value, 0, len(args))
	for _, arg := range args {
		values = append(values, resp.BulkString(arg))
	}

	if err := resp.Encode(a.file, resp.Array(values...)); err != nil {
		return a.markBrokenLocked(err)
	}
	if a.mode == "always" {
		if err := a.fsync.fsync(); err != nil {
			return a.markBrokenLocked(err)
		}
	}
	return nil
}

func (a *AOF) markBroken(err error) error {
	a.stateMu.Lock()
	defer a.stateMu.Unlock()
	return a.markBrokenLocked(err)
}

func (a *AOF) markBrokenLocked(err error) error {
	if a.broken == nil && err != nil {
		a.broken = err
	}
	return a.broken
}

func (a *AOF) Broken() error {
	a.stateMu.Lock()
	defer a.stateMu.Unlock()
	return a.broken
}

func (a *AOF) Strict() bool {
	return a.strict
}

func (a *AOF) Close() error {
	a.closeOnce.Do(func() {
		defer close(a.closeDone)

		a.stateMu.Lock()
		a.closed = true
		a.stateMu.Unlock()

		if a.mode == "everysec" {
			close(a.stopCh)
			<-a.doneCh
		}

		var finalErr error
		if a.mode != "no" {
			if err := a.fsync.fsync(); err != nil {
				finalErr = err
			}
		}
		if err := a.file.Close(); err != nil && finalErr == nil {
			finalErr = err
		}

		a.stateMu.Lock()
		defer a.stateMu.Unlock()
		if a.broken != nil {
			a.closeErr = a.broken
			return
		}
		a.closeErr = finalErr
	})

	<-a.closeDone
	a.stateMu.Lock()
	defer a.stateMu.Unlock()
	return a.closeErr
}
