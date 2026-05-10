package config_test

import (
	"strings"
	"testing"

	"xredis/internal/config"
)

func TestValidateAcceptsDefaults(t *testing.T) {
	if err := config.Default().Validate(); err != nil {
		t.Fatalf("expected default config to be valid, got error: %v", err)
	}
}

func TestValidateAcceptsAllThreeFsyncModes(t *testing.T) {
	modes := []string{"always", "everysec", "no"}

	for _, mode := range modes {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			c := config.Default()
			c.AOFFsync = mode

			if err := c.Validate(); err != nil {
				t.Fatalf("expected fsync mode %q to be valid, got error: %v", mode, err)
			}
		})
	}
}

func TestValidateRejects(t *testing.T) {
	tests := []struct {
		name          string
		cfg           config.Config
		wantErrSubstr string
	}{
		{
			name: "unknown AOF fsync mode",
			cfg: func() config.Config {
				c := config.Default()
				c.AOFFsync = "fast"
				return c
			}(),
			wantErrSubstr: "invalid AOF fsync mode",
		},
		{
			name: "empty AOF fsync mode",
			cfg: func() config.Config {
				c := config.Default()
				c.AOFFsync = ""
				return c
			}(),
			wantErrSubstr: "invalid AOF fsync mode",
		},
		{
			name: "empty AOF path when enabled",
			cfg: func() config.Config {
				c := config.Default()
				c.AOFPath = ""
				return c
			}(),
			wantErrSubstr: "AOF path must not be empty",
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tt.wantErrSubstr)
			}
			if !strings.Contains(err.Error(), tt.wantErrSubstr) {
				t.Fatalf("expected error to contain %q, got: %v", tt.wantErrSubstr, err)
			}
		})
	}
}

func TestValidateAllowsEmptyAOFPathWhenDisabled(t *testing.T) {
	c := config.Default()
	c.AOFEnabled = false
	c.AOFPath = ""
	c.AOFFsync = "everysec"

	if err := c.Validate(); err != nil {
		t.Fatalf("expected empty AOF path to be allowed when AOF is disabled, got error: %v", err)
	}
}
