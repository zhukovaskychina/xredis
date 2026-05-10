package command

import (
	"errors"
	"strconv"
	"time"

	"xredis/internal/resp"
	"xredis/internal/store"
)

const (
	errWrongArity         = "ERR wrong number of arguments"
	errInvalidInteger     = "ERR value is not an integer or out of range"
	errInvalidFloat       = "ERR value is not a valid float"
	errInvalidMinMaxFloat = "ERR min or max is not a float"

	maxDurationSeconds = int64((1<<63)-1) / int64(time.Second)
)

func (d *Dispatcher) ping(args [][]byte) resp.Value {
	switch len(args) {
	case 1:
		return resp.SimpleString("PONG")
	case 2:
		return resp.BulkString(args[1])
	default:
		return wrongArity()
	}
}

func (d *Dispatcher) set(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) != 3 {
		return wrongArity(), nil, false
	}

	d.store.Set(args[1], args[2])
	return resp.SimpleString("OK"), args, true
}

func (d *Dispatcher) get(args [][]byte) resp.Value {
	if len(args) != 2 {
		return wrongArity()
	}

	value, ok, err := d.store.Get(args[1])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(err.Error())
		}
		return resp.Error("ERR " + compactError(err))
	}
	if !ok {
		return resp.NullBulkString()
	}
	return resp.BulkString(value)
}

func (d *Dispatcher) del(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) < 2 {
		return wrongArity(), nil, false
	}

	deleted := int64(d.store.Del(args[1:]...))
	if deleted > 0 {
		return resp.Integer(deleted), args, true
	}
	return resp.Integer(deleted), nil, false
}

func (d *Dispatcher) exists(args [][]byte) resp.Value {
	if len(args) < 2 {
		return wrongArity()
	}

	return resp.Integer(int64(d.store.Exists(args[1:]...)))
}

func (d *Dispatcher) expire(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) != 3 {
		return wrongArity(), nil, false
	}

	seconds, ok := parseDurationSeconds(args[2])
	if !ok {
		return resp.Error(errInvalidInteger), nil, false
	}
	now := d.now()
	ttl := time.Duration(0)
	if seconds > 0 {
		if seconds > maxDurationSeconds {
			return resp.Error(errInvalidInteger), nil, false
		}
		ttl = time.Duration(seconds) * time.Second
	}
	applied := d.store.Expire(args[1], ttl)
	if !applied {
		return resp.Integer(0), nil, false
	}

	if seconds > 0 {
		expireAt := strconv.FormatInt(now.Unix()+seconds, 10)
		return resp.Integer(1), [][]byte{
			[]byte("EXPIREAT"),
			args[1],
			[]byte(expireAt),
		}, true
	}

	return resp.Integer(1), [][]byte{
		[]byte("DEL"),
		args[1],
	}, true
}

func (d *Dispatcher) expireat(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) != 3 {
		return wrongArity(), nil, false
	}

	absUnixSec, err := strconv.ParseInt(string(args[2]), 10, 64)
	if err != nil {
		return resp.Error(errInvalidInteger), nil, false
	}

	if d.store.SetExpireAt(args[1], time.Unix(absUnixSec, 0)) {
		return resp.Integer(1), args, true
	}
	return resp.Integer(0), nil, false
}

func (d *Dispatcher) ttl(args [][]byte) resp.Value {
	if len(args) != 2 {
		return wrongArity()
	}

	return resp.Integer(d.store.TTL(args[1]))
}

const errWrongTypeMsg = "WRONGTYPE Operation against a key holding the wrong kind of value"

const (
	errNoSuchKey       = "ERR no such key"
	errIndexOutOfRange = "ERR index out of range"
)

func (d *Dispatcher) lpush(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) < 3 {
		return wrongArity(), nil, false
	}
	n, err := d.store.LPush(args[1], args[2:])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	return resp.Integer(int64(n)), args, true
}

func (d *Dispatcher) rpush(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) < 3 {
		return wrongArity(), nil, false
	}
	n, err := d.store.RPush(args[1], args[2:])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	return resp.Integer(int64(n)), args, true
}

func (d *Dispatcher) lpop(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) != 2 {
		return wrongArity(), nil, false
	}
	val, ok, err := d.store.LPop(args[1])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	if !ok {
		return resp.NullBulkString(), nil, false
	}
	return resp.BulkString(val), args, true
}

func (d *Dispatcher) rpop(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) != 2 {
		return wrongArity(), nil, false
	}
	val, ok, err := d.store.RPop(args[1])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	if !ok {
		return resp.NullBulkString(), nil, false
	}
	return resp.BulkString(val), args, true
}

func (d *Dispatcher) llen(args [][]byte) resp.Value {
	if len(args) != 2 {
		return wrongArity()
	}
	n, err := d.store.LLen(args[1])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.Integer(int64(n))
}

func (d *Dispatcher) lrange(args [][]byte) resp.Value {
	if len(args) != 4 {
		return wrongArity()
	}
	start, err := strconv.ParseInt(string(args[2]), 10, 64)
	if err != nil {
		return resp.Error(errInvalidInteger)
	}
	stop, err := strconv.ParseInt(string(args[3]), 10, 64)
	if err != nil {
		return resp.Error(errInvalidInteger)
	}
	out, err := d.store.LRange(args[1], int(start), int(stop))
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.ArrayOfBulks(out)
}

func (d *Dispatcher) lindex(args [][]byte) resp.Value {
	if len(args) != 3 {
		return wrongArity()
	}
	idx, err := strconv.ParseInt(string(args[2]), 10, 64)
	if err != nil {
		return resp.Error(errInvalidInteger)
	}
	val, ok, err := d.store.LIndex(args[1], int(idx))
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	if !ok {
		return resp.NullBulkString()
	}
	return resp.BulkString(val)
}

func (d *Dispatcher) lset(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) != 4 {
		return wrongArity(), nil, false
	}
	idx, err := strconv.ParseInt(string(args[2]), 10, 64)
	if err != nil {
		return resp.Error(errInvalidInteger), nil, false
	}
	res, err := d.store.LSet(args[1], int(idx), args[3])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	switch res {
	case store.LSetOK:
		return resp.SimpleString("OK"), args, true
	case store.LSetMissingKey:
		return resp.Error(errNoSuchKey), nil, false
	case store.LSetIndexOutOfRange:
		return resp.Error(errIndexOutOfRange), nil, false
	default:
		return resp.Error("ERR internal error"), nil, false
	}
}

func (d *Dispatcher) lrem(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) != 4 {
		return wrongArity(), nil, false
	}
	count, err := strconv.ParseInt(string(args[2]), 10, 64)
	if err != nil {
		return resp.Error(errInvalidInteger), nil, false
	}
	n, err := d.store.LRem(args[1], count, args[3])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	if n > 0 {
		return resp.Integer(int64(n)), args, true
	}
	return resp.Integer(0), nil, false
}

func (d *Dispatcher) hset(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) < 4 || (len(args)-2)%2 != 0 {
		return wrongArity(), nil, false
	}

	pairs := args[2:]
	fields := make([][]byte, 0, len(pairs)/2)
	values := make([][]byte, 0, len(pairs)/2)
	for i := 0; i < len(pairs); i += 2 {
		fields = append(fields, pairs[i])
		values = append(values, pairs[i+1])
	}

	n, err := d.store.HSet(args[1], fields, values)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	return resp.Integer(int64(n)), args, true
}

func (d *Dispatcher) hget(args [][]byte) resp.Value {
	if len(args) != 3 {
		return wrongArity()
	}

	value, ok, err := d.store.HGet(args[1], args[2])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	if !ok {
		return resp.NullBulkString()
	}
	return resp.BulkString(value)
}

func (d *Dispatcher) hdel(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) < 3 {
		return wrongArity(), nil, false
	}

	n, err := d.store.HDel(args[1], args[2:])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	if n > 0 {
		return resp.Integer(int64(n)), args, true
	}
	return resp.Integer(0), nil, false
}

func (d *Dispatcher) hexists(args [][]byte) resp.Value {
	if len(args) != 3 {
		return wrongArity()
	}

	exists, err := d.store.HExists(args[1], args[2])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	if exists {
		return resp.Integer(1)
	}
	return resp.Integer(0)
}

func (d *Dispatcher) hlen(args [][]byte) resp.Value {
	if len(args) != 2 {
		return wrongArity()
	}

	n, err := d.store.HLen(args[1])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.Integer(int64(n))
}

func (d *Dispatcher) hkeys(args [][]byte) resp.Value {
	if len(args) != 2 {
		return wrongArity()
	}

	keys, err := d.store.HKeys(args[1])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.ArrayOfBulks(keys)
}

func (d *Dispatcher) hvals(args [][]byte) resp.Value {
	if len(args) != 2 {
		return wrongArity()
	}

	values, err := d.store.HVals(args[1])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.ArrayOfBulks(values)
}

func (d *Dispatcher) hgetall(args [][]byte) resp.Value {
	if len(args) != 2 {
		return wrongArity()
	}

	fields, values, err := d.store.HGetAll(args[1])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}

	interleaved := make([][]byte, 0, len(fields)*2)
	for i := range fields {
		interleaved = append(interleaved, fields[i], values[i])
	}
	return resp.ArrayOfBulks(interleaved)
}

func (d *Dispatcher) hmget(args [][]byte) resp.Value {
	if len(args) < 3 {
		return wrongArity()
	}

	values, found, err := d.store.HMGet(args[1], args[2:])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}

	arr := make([]resp.Value, len(values))
	for i := range values {
		if found[i] {
			arr[i] = resp.BulkString(values[i])
		} else {
			arr[i] = resp.NullBulkString()
		}
	}
	return resp.Array(arr...)
}

func (d *Dispatcher) sadd(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) < 3 {
		return wrongArity(), nil, false
	}
	n, err := d.store.SAdd(args[1], args[2:])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	if n > 0 {
		return resp.Integer(int64(n)), args, true
	}
	return resp.Integer(0), nil, false
}

func (d *Dispatcher) srem(args [][]byte) (resp.Value, [][]byte, bool) {
	if len(args) < 3 {
		return wrongArity(), nil, false
	}
	n, err := d.store.SRem(args[1], args[2:])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg), nil, false
		}
		return resp.Error("ERR " + compactError(err)), nil, false
	}
	if n > 0 {
		return resp.Integer(int64(n)), args, true
	}
	return resp.Integer(0), nil, false
}

func (d *Dispatcher) smembers(args [][]byte) resp.Value {
	if len(args) != 2 {
		return wrongArity()
	}
	out, err := d.store.SMembers(args[1])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.ArrayOfBulks(out)
}

func (d *Dispatcher) sismember(args [][]byte) resp.Value {
	if len(args) != 3 {
		return wrongArity()
	}
	present, err := d.store.SIsMember(args[1], args[2])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	if present {
		return resp.Integer(1)
	}
	return resp.Integer(0)
}

func (d *Dispatcher) scard(args [][]byte) resp.Value {
	if len(args) != 2 {
		return wrongArity()
	}
	n, err := d.store.SCard(args[1])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.Integer(int64(n))
}

func (d *Dispatcher) sunion(args [][]byte) resp.Value {
	if len(args) < 2 {
		return wrongArity()
	}
	out, err := d.store.SUnion(args[1:])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.ArrayOfBulks(out)
}

func (d *Dispatcher) sinter(args [][]byte) resp.Value {
	if len(args) < 2 {
		return wrongArity()
	}
	out, err := d.store.SInter(args[1:])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.ArrayOfBulks(out)
}

func (d *Dispatcher) sdiff(args [][]byte) resp.Value {
	if len(args) < 2 {
		return wrongArity()
	}
	out, err := d.store.SDiff(args[1:])
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.Error(errWrongTypeMsg)
		}
		return resp.Error("ERR " + compactError(err))
	}
	return resp.ArrayOfBulks(out)
}

func parseDurationSeconds(value []byte) (int64, bool) {
	seconds, err := strconv.ParseInt(string(value), 10, 64)
	if err != nil {
		return 0, false
	}
	return seconds, true
}

func wrongArity() resp.Value {
	return resp.Error(errWrongArity)
}

// parseScore parses a ZSet score argument. NaN is rejected at this layer so
// that ZADD/ZINCRBY surface the canonical "not a valid float" error rather
// than passing through to the store. ±Inf is permitted at the parse layer
// (the store rejects ±Inf separately for index entries via validScore;
// ZRANGEBYSCORE relies on ±Inf bounds).
//
// strconv.ParseFloat rejects whitespace (leading or trailing) and rejects
// the literal "" — both desirable for RESP parse strictness.
func parseScore(b []byte) (float64, bool) {
	f, err := strconv.ParseFloat(string(b), 64)
	if err != nil {
		return 0, false
	}
	if f != f { // NaN never equals itself
		return 0, false
	}
	return f, true
}

// parseScoreBound parses a ZRANGEBYSCORE min/max bound. Supports an optional
// '(' prefix to indicate an exclusive bound. Returns (bound, true) on
// success or (zero, false) on parse failure (including bare "(" with no
// numeric tail). strconv.ParseFloat applied to the trimmed numeric tail
// rejects trailing whitespace, so "(1.0 " (with trailing space) is REJECTED
// — desirable because ZRANGEBYSCORE bounds must be tightly formatted.
func parseScoreBound(b []byte) (store.ScoreBound, bool) {
	exclusive := false
	if len(b) > 0 && b[0] == '(' {
		exclusive = true
		b = b[1:]
	}
	if len(b) == 0 {
		return store.ScoreBound{}, false
	}
	f, err := strconv.ParseFloat(string(b), 64)
	if err != nil {
		return store.ScoreBound{}, false
	}
	if f != f { // NaN
		return store.ScoreBound{}, false
	}
	return store.ScoreBound{Value: f, Exclusive: exclusive}, true
}
