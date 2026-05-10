package command

import (
	"errors"
	"math"
	"strconv"
	"strings"

	"xredis/internal/resp"
	"xredis/internal/store"
)

// parseRangeIndex parses a ZSet rank/count argument as int64 and narrows it
// to int with explicit overflow guards. On 32-bit architectures the int type
// is 32 bits wide, so a literal like "2147483648" would silently wrap on a
// bare int(int64) conversion. Reject anything outside [math.MinInt, math.MaxInt]
// with `errInvalidInteger` (the Redis canonical "value is not an integer or
// out of range" message).
func parseRangeIndex(b []byte) (int, bool) {
	v, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return 0, false
	}
	if v > int64(math.MaxInt) || v < int64(math.MinInt) {
		return 0, false
	}
	return int(v), true
}

// ---------- ZADD ----------

// zadd implements `ZADD key score member [score member ...]`. AOF append
// rule: only when at least one NEW member is added (count > 0); pure score
// updates do NOT append (per spec §4.2 — accepted divergence).
func (d *Dispatcher) zadd(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) < 4 || (len(args)-2)%2 != 0 {
		return wrongArity(), nil, false
	}
	pairs := (len(args) - 2) / 2
	scores := make([]float64, pairs)
	members := make([][]byte, pairs)
	for i := 0; i < pairs; i++ {
		f, ok := parseScore(args[2+i*2])
		if !ok {
			return resp.Error(errInvalidFloat), nil, false
		}
		scores[i] = f
		members[i] = args[3+i*2]
	}

	added, err := d.store.ZAdd(args[1], scores, members)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(err.Error()), nil, false
		}
		if errors.Is(err, store.ErrInvalidScore) {
			return resp.Error(errInvalidFloat), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	if added > 0 {
		return resp.Integer(int64(added)), args, true
	}
	return resp.Integer(int64(added)), nil, false
}

// ---------- ZREM ----------

func (d *Dispatcher) zrem(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) < 3 {
		return wrongArity(), nil, false
	}
	removed, err := d.store.ZRem(args[1], args[2:])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(err.Error()), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	if removed > 0 {
		return resp.Integer(int64(removed)), args, true
	}
	return resp.Integer(int64(removed)), nil, false
}

// ---------- ZSCORE ----------

func (d *Dispatcher) zscore(args [][]byte) resp.Value {
	if len(args) != 3 {
		return wrongArity()
	}
	score, ok, err := d.store.ZScore(args[1], args[2])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(err.Error())
		}
		return resp.Error("ERR " + compactError(err))
	}
	if !ok {
		return resp.NullBulkString()
	}
	return resp.BulkString(store.FormatScore(score))
}

// ---------- ZINCRBY ----------

func (d *Dispatcher) zincrby(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) != 4 {
		return wrongArity(), nil, false
	}
	delta, ok := parseScore(args[2])
	if !ok {
		return resp.Error(errInvalidFloat), nil, false
	}
	score, err := d.store.ZIncrBy(args[1], delta, args[3])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(err.Error()), nil, false
		}
		if errors.Is(err, store.ErrInvalidScore) {
			return resp.Error(errInvalidFloat), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	// ZINCRBY always appends on success — even delta == 0 — because Redis
	// semantics treat any successful ZINCRBY as a write (the member is
	// touched, kind transitioned if needed). Replay receiving the same
	// frame reproduces the same state.
	return resp.BulkString(store.FormatScore(score)), args, true
}

// ---------- ZCARD ----------

func (d *Dispatcher) zcard(args [][]byte) resp.Value {
	if len(args) != 2 {
		return wrongArity()
	}
	n, err := d.store.ZCard(args[1])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(err.Error())
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.Integer(int64(n))
}

// ---------- ZRANGE / ZREVRANGE ----------

func (d *Dispatcher) zrange(args [][]byte) resp.Value {
	return d.zrangeImpl(args, false)
}

func (d *Dispatcher) zrevrange(args [][]byte) resp.Value {
	return d.zrangeImpl(args, true)
}

func (d *Dispatcher) zrangeImpl(args [][]byte, reverse bool) resp.Value {
	if len(args) != 4 && len(args) != 5 {
		return wrongArity()
	}
	start, ok := parseRangeIndex(args[2])
	if !ok {
		return resp.Error(errInvalidInteger)
	}
	stop, ok := parseRangeIndex(args[3])
	if !ok {
		return resp.Error(errInvalidInteger)
	}
	withScores := false
	if len(args) == 5 {
		if !strings.EqualFold(string(args[4]), "WITHSCORES") {
			return resp.Error("ERR syntax error")
		}
		withScores = true
	}

	var (
		members [][]byte
		err     error
	)
	if reverse {
		members, err = d.store.ZRevRange(args[1], start, stop, withScores)
	} else {
		members, err = d.store.ZRange(args[1], start, stop, withScores)
	}
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(err.Error())
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.ArrayOfBulks(members)
}

// ---------- ZRANGEBYSCORE ----------

func (d *Dispatcher) zrangebyscore(args [][]byte) resp.Value {
	if len(args) != 4 && len(args) != 5 {
		return wrongArity()
	}
	min, ok := parseScoreBound(args[2])
	if !ok {
		return resp.Error(errInvalidMinMaxFloat)
	}
	max, ok := parseScoreBound(args[3])
	if !ok {
		return resp.Error(errInvalidMinMaxFloat)
	}
	withScores := false
	if len(args) == 5 {
		if !strings.EqualFold(string(args[4]), "WITHSCORES") {
			return resp.Error("ERR syntax error")
		}
		withScores = true
	}
	members, err := d.store.ZRangeByScore(args[1], min, max, withScores)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(err.Error())
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.ArrayOfBulks(members)
}

// ---------- ZRANK ----------

func (d *Dispatcher) zrank(args [][]byte) resp.Value {
	if len(args) != 3 {
		return wrongArity()
	}
	rank, ok, err := d.store.ZRank(args[1], args[2])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(err.Error())
		}
		return resp.Error("ERR " + compactError(err))
	}
	if !ok {
		return resp.NullBulkString()
	}
	return resp.Integer(int64(rank))
}

// ---------- ZPOPMIN / ZPOPMAX ----------

func (d *Dispatcher) zpopmin(args [][]byte) (resp.Value, [][]byte, bool) {
	return d.zpopImpl(args, false)
}

func (d *Dispatcher) zpopmax(args [][]byte) (resp.Value, [][]byte, bool) {
	return d.zpopImpl(args, true)
}

func (d *Dispatcher) zpopImpl(args [][]byte, fromMax bool) (resp.Value, [][]byte, bool) {
	if len(args) != 2 && len(args) != 3 {
		return wrongArity(), nil, false
	}
	count := 1
	if len(args) == 3 {
		c, ok := parseRangeIndex(args[2])
		if !ok {
			return resp.Error(errInvalidInteger), nil, false
		}
		count = c
	}
	var pairs [][]byte
	var err error
	if fromMax {
		pairs, err = d.store.ZPopMax(args[1], count)
	} else {
		pairs, err = d.store.ZPopMin(args[1], count)
	}
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(err.Error()), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	if pairs == nil {
		return resp.ArrayOfBulks(nil), nil, false
	}
	return resp.ArrayOfBulks(pairs), args, true
}
