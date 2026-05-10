package command

import (
	"log"
	"strings"
	"time"

	"xredis/internal/resp"
	"xredis/internal/store"
)

type Appender interface {
	Lock()
	Unlock()
	Append(args [][]byte) error
	Strict() bool
}

type Option func(*Dispatcher)

type Dispatcher struct {
	store    *store.Store
	appender Appender
	now      func() time.Time
}

func NewDispatcher(store *store.Store, opts ...Option) *Dispatcher {
	dispatcher := &Dispatcher{
		store: store,
		now:   time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(dispatcher)
		}
	}
	return dispatcher
}

func WithAppender(a Appender) Option {
	return func(d *Dispatcher) {
		d.appender = a
	}
}

func WithClock(now func() time.Time) Option {
	return func(d *Dispatcher) {
		if now != nil {
			d.now = now
		}
	}
}

func (d *Dispatcher) Dispatch(args [][]byte) resp.Value {
	if len(args) == 0 {
		return wrongArity()
	}

	switch upperASCII(args[0]) {
	case "PING":
		return d.ping(args)
	case "SET":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.set(args)
		})
	case "GET":
		return d.get(args)
	case "DEL":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.del(args)
		})
	case "EXISTS":
		return d.exists(args)
	case "EXPIRE":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.expire(args)
		})
	case "EXPIREAT":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.expireat(args)
		})
	case "TTL":
		return d.ttl(args)
	case "HSET":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.hset(args)
		})
	case "HGET":
		return d.hget(args)
	case "HDEL":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.hdel(args)
		})
	case "HEXISTS":
		return d.hexists(args)
	case "HLEN":
		return d.hlen(args)
	case "HKEYS":
		return d.hkeys(args)
	case "HVALS":
		return d.hvals(args)
	case "HGETALL":
		return d.hgetall(args)
	case "HMGET":
		return d.hmget(args)
	case "LPUSH":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.lpush(args)
		})
	case "RPUSH":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.rpush(args)
		})
	case "LPOP":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.lpop(args)
		})
	case "RPOP":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.rpop(args)
		})
	case "LLEN":
		return d.llen(args)
	case "LRANGE":
		return d.lrange(args)
	case "LINDEX":
		return d.lindex(args)
	case "LSET":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.lset(args)
		})
	case "LREM":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.lrem(args)
		})
	case "SADD":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.sadd(args)
		})
	case "SREM":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.srem(args)
		})
	case "SMEMBERS":
		return d.smembers(args)
	case "SISMEMBER":
		return d.sismember(args)
	case "SCARD":
		return d.scard(args)
	case "SUNION":
		return d.sunion(args)
	case "SINTER":
		return d.sinter(args)
	case "SDIFF":
		return d.sdiff(args)
	case "ZADD":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.zadd(args)
		})
	case "ZREM":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.zrem(args)
		})
	case "ZSCORE":
		return d.zscore(args)
	case "ZINCRBY":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.zincrby(args)
		})
	case "ZCARD":
		return d.zcard(args)
	case "ZRANGE":
		return d.zrange(args)
	case "ZREVRANGE":
		return d.zrevrange(args)
	case "ZRANGEBYSCORE":
		return d.zrangebyscore(args)
	case "ZRANK":
		return d.zrank(args)
	case "ZPOPMIN":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.zpopmin(args)
		})
	case "ZPOPMAX":
		return d.dispatchWrite(func() (resp.Value, [][]byte, bool) {
			return d.zpopmax(args)
		})
	default:
		return resp.Error("ERR unknown command")
	}
}

func (d *Dispatcher) dispatchWrite(handler func() (resp.Value, [][]byte, bool)) resp.Value {
	if d.appender == nil {
		result, _, _ := handler()
		return result
	}

	d.appender.Lock()
	defer d.appender.Unlock()

	result, appendArgs, shouldAppend := handler()
	if !shouldAppend {
		return result
	}

	if err := d.appender.Append(appendArgs); err != nil {
		if d.appender.Strict() {
			return resp.Error("ERR aof: " + compactError(err))
		}
		log.Printf("aof append failed: %v", err)
	}

	return result
}

func compactError(err error) string {
	if err == nil {
		return ""
	}
	text := strings.TrimSpace(err.Error())
	text = strings.ReplaceAll(text, "\r", " ")
	text = strings.ReplaceAll(text, "\n", " ")
	return strings.Join(strings.Fields(text), " ")
}

func upperASCII(value []byte) string {
	normalized := make([]byte, len(value))
	for i, b := range value {
		if b >= 'a' && b <= 'z' {
			b -= 'a' - 'A'
		}
		normalized[i] = b
	}
	return string(normalized)
}
