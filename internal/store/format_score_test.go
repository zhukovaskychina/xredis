package store_test

import (
	"math"
	"testing"

	"xredis/internal/store"
)

func TestFormatScoreFrozenRules(t *testing.T) {
	cases := []struct {
		name string
		in   float64
		want string
	}{
		{"zero", 0.0, "0"},
		{"negative-zero", math.Copysign(0, -1), "0"},
		{"forty-two", 42.0, "42"},
		{"minus-one", -1.0, "-1"},
		{"three-fourteen", 3.14, "3.14"},
		{"two-pow-53", math.Pow(2, 53), "9.007199254740992e+15"},
		{"one-e-twenty", 1e20, "1e+20"},
		{"max-float", math.MaxFloat64, "1.7976931348623157e+308"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := string(store.FormatScore(c.in))
			if got != c.want {
				t.Fatalf("FormatScore(%v) = %q, want %q", c.in, got, c.want)
			}
		})
	}
}

func TestFormatScoreDefensiveNonFinite(t *testing.T) {
	cases := []struct {
		in   float64
		want string
	}{
		{math.Inf(+1), "+inf"},
		{math.Inf(-1), "-inf"},
		{math.NaN(), "nan"},
	}
	for _, c := range cases {
		got := string(store.FormatScore(c.in))
		if got != c.want {
			t.Fatalf("FormatScore(%v) = %q, want %q", c.in, got, c.want)
		}
	}
}
