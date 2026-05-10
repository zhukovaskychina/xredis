# xredis

<p align="center">
  <img src="assets/banner.png" alt="xredis — Redis-compatible server built with Go" width="520" />
</p>

<p align="center">
  <em>A small, RESP2-compatible Redis server written in Go.</em>
</p>

`xredis` is a Go implementation of a Redis-compatible server MVP.

The first milestone targets:

- RESP2 over TCP.
- In-memory string key-value storage.
- Commands: `PING`, `GET`, `SET`, `DEL`, `EXISTS`, `EXPIRE`, `EXPIREAT`, `TTL`.
- Key expiration with lazy checks and periodic cleanup.
- AOF persistence with startup replay.

## Supported Commands

### String & Keyspace

- `PING`, `GET`, `SET`, `DEL`, `EXISTS`, `EXPIRE`, `EXPIREAT`, `TTL`

### Hash Commands (Phase 3.1)

| Command | Behavior |
|---------|----------|
| `HSET key field value [field value ...]` | Sets fields and returns the count of newly created fields. |
| `HGET key field` | Returns the field value, or nil if the key/field is missing. |
| `HDEL key field [field ...]` | Deletes fields and returns the number actually removed; deletes the hash key when it becomes empty. |
| `HEXISTS key field` | Returns `1` if the field exists, otherwise `0`. |
| `HLEN key` | Returns the number of fields in the hash. |
| `HKEYS key` | Returns all field names as an array. |
| `HVALS key` | Returns all field values as an array. |
| `HGETALL key` | Returns all field-value pairs as a flat array. |
| `HMGET key field [field ...]` | Returns one entry per requested field, with nil for missing fields. |

All hash commands return `-WRONGTYPE` when the key exists but is not a hash.
`GET` on a non-string key now also returns `-WRONGTYPE`, matching Redis behavior.

### List Commands (Phase 3.2)

| Command | Behavior |
|---------|----------|
| `LPUSH key value [value ...]` | Prepend values; new head is the last value listed; returns the new length. |
| `RPUSH key value [value ...]` | Append values; returns the new length. |
| `LPOP key` | Remove and return the head element; nil when missing/empty. Removes the key when the list becomes empty. |
| `RPOP key` | Same as `LPOP` for the tail. |
| `LLEN key` | Returns the list length; 0 when missing. |
| `LRANGE key start stop` | Returns elements in `[start, stop]` with Redis negative-index semantics. Empty array when missing. |
| `LINDEX key index` | Returns the element at index (negative indices supported), or nil. |
| `LSET key index value` | Set the element at index. `-ERR no such key` / `-ERR index out of range` errors are returned per Redis. |
| `LREM key count value` | Remove up to `count` occurrences (`>0` head→tail, `<0` tail→head, `0` all). |

All List commands return `-WRONGTYPE` when the key holds a non-list value.

### Set Commands (Phase 3.3)

| Command | Behavior |
|---------|----------|
| `SADD key member [member ...]` | Add members; returns the count of newly added members. Preserves TTL on existing keys. |
| `SREM key member [member ...]` | Remove members; returns the count actually removed. Deletes the key when the set becomes empty. |
| `SMEMBERS key` | Returns all members as an array (order unspecified); empty array when missing. |
| `SISMEMBER key member` | Returns `1` if member is present, otherwise `0`. |
| `SCARD key` | Returns the cardinality; `0` when missing. |
| `SUNION key [key ...]` | Returns the union of all named sets (order unspecified). Missing keys are treated as empty. |
| `SINTER key [key ...]` | Returns the intersection (order unspecified); empty when any input is empty. |
| `SDIFF key [key ...]` | Returns the first set minus all subsequent sets (order unspecified). |

All Set commands return `-WRONGTYPE` when the targeted key holds a non-set value.
Multi-key commands (`SUNION`/`SINTER`/`SDIFF`) return `-WRONGTYPE` if **any** participating key is a non-set value, and never modify any live participant on rejection.

### Sorted Set Commands (Phase 3.4)

| Command | Behavior |
|---------|----------|
| `ZADD key score member [score member ...]` | Add members or update scores. Returns the number of NEWLY added members (pure score updates contribute 0). Rejects `NaN` and `±Inf` scores with `-ERR value is not a valid float`. |
| `ZREM key member [member ...]` | Remove members; returns the count actually removed. Deletes the key when the zset becomes empty. |
| `ZSCORE key member` | Returns the member's score formatted via the canonical `FormatScore`, or nil. |
| `ZINCRBY key delta member` | Atomically add `delta` to the member's score (creates the zset/member as needed). Returns the new score. NaN delta or non-finite resulting score returns `-ERR value is not a valid float` and leaves state unchanged. |
| `ZCARD key` | Returns the zset cardinality; `0` when missing. |
| `ZRANGE key start stop [WITHSCORES]` | Returns members in `[start, stop]` ascending-by-score order, with Redis negative-index semantics. |
| `ZREVRANGE key start stop [WITHSCORES]` | Same as `ZRANGE` but in descending order. |
| `ZRANGEBYSCORE key min max [WITHSCORES]` | Returns members whose score lies in `[min, max]`. `(value` denotes an exclusive bound; `-inf` / `+inf` are accepted. |
| `ZRANK key member` | Returns the 0-based rank in ascending order, or nil. |
| `ZPOPMIN key [count]` | Removes and returns up to `count` (default 1) smallest pairs as a flat `member, score, ...` array. |
| `ZPOPMAX key [count]` | Same as `ZPOPMIN` from the largest end. |

Total order is `(score asc, member-bytes-lex asc)` — exactly matching Redis's tie-break. The internal data structure is a hand-written Pugh skiplist whose nodes store ONLY member identities; scores are resolved via a closure that reads the authoritative `scores map[string]float64`. All score wire output flows through `store.FormatScore`, which renders `-0.0` as `0`, integer-valued floats below 2^53 without a decimal, and others via `'g'` format.

**AOF append rules** (frozen): `ZADD` appends only when at least one NEW member is added (pure score updates do NOT append — accepted spec divergence); `ZREM` only on actual removals; `ZINCRBY` always appends on success including `delta == 0`; `ZPOPMIN`/`ZPOPMAX` append verbatim only when the result is non-empty. Read commands and lazy-expiration paths never append. Because pure-update `ZADD` is not persisted, replay determinism for `ZPOPMIN`/`ZPOPMAX` is **conditional** — replay may pop a different victim when a pure-update preceded a pop. Two witness tests in `internal/persistence/aof_test.go` document this trade-off.

## AOF Persistence

- Persistence is enabled by default, writing to `./xredis.aof` in the process working directory.
- Startup replays the AOF before serving traffic; a torn trailing RESP frame is truncated automatically so the server can recover.
- Fsync modes:
  - `always`: fsync after every write (highest durability, highest write latency).
  - `everysec`: fsync in background every second (default).
  - `no`: rely on OS flush policy only.
- `AOFStrict` controls append failure handling:
  - `false` (default): command success is returned even if append fails; failure is logged and AOF is marked broken.
  - `true`: write commands return `ERR aof: ...` on append/fsync failure.

Design details are documented in:

- Phase 1 (MVP): [`docs/superpowers/specs/2026-05-07-xredis-server-design.md`](docs/superpowers/specs/2026-05-07-xredis-server-design.md)
- Phase 2 (AOF persistence): [`docs/superpowers/specs/2026-05-08-xredis-aof-persistence-design.md`](docs/superpowers/specs/2026-05-08-xredis-aof-persistence-design.md)
- Phase 3 (Multi-type values): [`docs/superpowers/specs/2026-05-08-xredis-phase3-data-types-design.md`](docs/superpowers/specs/2026-05-08-xredis-phase3-data-types-design.md)
- Phase 3.2 (List): [`docs/superpowers/specs/2026-05-09-xredis-phase3.2-list-design.md`](docs/superpowers/specs/2026-05-09-xredis-phase3.2-list-design.md)
- Phase 3.3 (Set): [`docs/superpowers/specs/2026-05-09-xredis-phase3.3-set-design.md`](docs/superpowers/specs/2026-05-09-xredis-phase3.3-set-design.md)
- Phase 3.4 (Sorted Set): [`docs/superpowers/specs/2026-05-09-xredis-phase3.4-zset-design.md`](docs/superpowers/specs/2026-05-09-xredis-phase3.4-zset-design.md)

## Development

```bash
go test ./...
```

## Run

Start the server with the default bind address `127.0.0.1:6379`:

```bash
go run ./cmd/xredis-server
```

### CLI flags

- `-bind` (default `127.0.0.1`)
- `-port` (default `6379`)
- `-no-aof` (disable AOF persistence)
- `-aof-path` (default `./xredis.aof`)
- `-aof-fsync` (`always|everysec|no`, default `everysec`)
- `-aof-strict` (return `ERR aof: ...` on append/fsync failures)

In another terminal, verify it with `redis-cli`:

```bash
redis-cli -p 6379 PING
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello
redis-cli -p 6379 EXISTS hello missing
redis-cli -p 6379 EXPIRE hello 1
redis-cli -p 6379 EXPIREAT hello $(($(date +%s)+60))
redis-cli -p 6379 TTL hello
redis-cli -p 6379 DEL hello
```
