package store

import (
	"math"
	"strconv"
)

// FormatScore returns the canonical wire representation of a score, used by
// every score-rendering RESP path (ZSCORE, ZINCRBY, ZRANGE/ZREVRANGE/
// ZRANGEBYSCORE WITHSCORES, ZPOPMIN, ZPOPMAX). This is the SOLE
// score-formatting code path; private wrappers are forbidden by the spec.
//
// Rules (frozen):
//   - -0.0 normalizes to "0" (no negative-zero on the wire)
//   - integer-valued finite floats with abs(f) < 2^53 render WITHOUT a
//     decimal point ("42", "-1")
//   - other finite floats render via strconv.FormatFloat(f, 'g', -1, 64)
//   - non-finite floats are not expected at wire output (they cannot enter
//     the index per validScore); defensive fallback covers them anyway.
func FormatScore(f float64) []byte {
	if math.IsNaN(f) {
		return []byte("nan")
	}
	if math.IsInf(f, +1) {
		return []byte("+inf")
	}
	if math.IsInf(f, -1) {
		return []byte("-inf")
	}
	if f == 0 {
		return []byte("0")
	}
	if math.Abs(f) < (1 << 53) {
		if t := math.Trunc(f); t == f {
			return strconv.AppendInt(nil, int64(f), 10)
		}
	}
	return strconv.AppendFloat(nil, f, 'g', -1, 64)
}
