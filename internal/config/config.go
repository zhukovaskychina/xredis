package config

import (
	"errors"
	"fmt"
	"time"
)

type Config struct {
	Bind            string
	Port            int
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	CleanupInterval time.Duration
	AOFEnabled      bool
	AOFPath         string
	AOFFsync        string
	AOFStrict       bool
}

func Default() Config {
	return Config{
		Bind:            "127.0.0.1",
		Port:            6379,
		ReadTimeout:     30 * time.Second,
		WriteTimeout:    30 * time.Second,
		CleanupInterval: time.Second,
		AOFEnabled:      true,
		AOFPath:         "./xredis.aof",
		AOFFsync:        "everysec",
		AOFStrict:       false,
	}
}

func (c Config) Validate() error {
	switch c.AOFFsync {
	case "always", "everysec", "no":
	default:
		return fmt.Errorf("invalid AOF fsync mode: %q", c.AOFFsync)
	}

	if c.AOFEnabled && c.AOFPath == "" {
		return errors.New("AOF path must not be empty when AOF is enabled")
	}

	return nil
}
