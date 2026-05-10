# xredis Server Design

## Goal

Build `xredis`, a Go implementation of a Redis-compatible server MVP. The first version should be small, testable, and runnable with `redis-cli`, while keeping clear extension points for persistence, replication, and cluster support.

## Scope

The MVP includes:

- TCP server that accepts concurrent client connections.
- RESP2 request parser and response encoder.
- In-memory key-value store with string values.
- Command dispatcher with argument validation.
- Core commands: `PING`, `GET`, `SET`, `DEL`, `EXISTS`, `EXPIRE`, `TTL`.
- Key expiration with lazy checks and periodic cleanup.
- Unit tests for protocol, command, and store behavior.
- A basic integration test that exercises the server through TCP.

The MVP does not include:

- AOF or RDB persistence.
- Transactions, Lua scripting, pub/sub, streams, or sorted sets.
- Replication, Sentinel, or cluster mode.
- Full Redis command compatibility.

## Recommended Approach

Use a single-process MVP with clean internal package boundaries:

- Keep protocol parsing independent from command execution.
- Keep storage independent from networking.
- Keep command handlers small and explicit.
- Use interfaces only where an extension point is real in the first roadmap, such as storage and clock behavior.

This avoids over-designing the first version while leaving space for later packages like `internal/persistence`, `internal/replication`, and `internal/cluster`.

## Architecture

```text
redis-cli
   |
   v
TCP connection
   |
   v
internal/server
   |
   v
internal/resp
   |
   v
internal/command
   |
   v
internal/store
```

### Package Responsibilities

`cmd/xredis-server`

- Entry point for the executable.
- Loads config, initializes dependencies, starts the TCP server.
- Should contain no command or storage logic.

`internal/config`

- Defines runtime configuration.
- Handles defaults: bind `127.0.0.1`, port `6379`, read timeout `30s`, write timeout `30s`, cleanup interval `1s`.
- Supports port `0` so integration tests can bind a random local port.
- Later can parse flags, config files, or environment variables.

`internal/server`

- Owns TCP listener lifecycle.
- Accepts clients and starts per-connection goroutines.
- Reads RESP arrays from the connection.
- Sends encoded RESP responses back to clients.
- Handles connection-level errors without crashing the process.

`internal/resp`

- Parses RESP2 request arrays from an `io.Reader`.
- Encodes simple strings, bulk strings, integers, arrays, nulls, and errors.
- Does not know Redis command names.
- MVP requests must be RESP arrays whose command name and arguments are bulk strings or simple strings.
- Nested arrays, null command names, null arguments, and malformed frames are protocol errors.

`internal/command`

- Normalizes command names.
- Validates argument counts.
- Dispatches command handlers.
- Converts domain results and errors into RESP responses.

`internal/store`

- Owns the in-memory data model.
- Provides thread-safe operations for strings and key expiration.
- Hides TTL details from command handlers.
- Performs lazy expiration on reads and writes.

`tests`

- Contains end-to-end or integration tests that start a server and speak RESP over TCP.

## Data Model

The first storage model is intentionally small:

```text
Store
  data: map[string]Value

Value
  typ: string
  bytes: []byte
  expiresAt: optional time.Time
```

Only string values are supported in the MVP. Using an explicit value type leaves room for later Redis structures:

- list
- hash
- set
- sorted set
- stream

## Command Behavior

`PING [message]`

- No argument returns `PONG`.
- One argument echoes the message as a bulk string.

`SET key value`

- Stores a string value.
- MVP intentionally does not support `EX`, `PX`, `NX`, `XX`, or other `SET` options.
- Expiration is handled through `EXPIRE` in the first version.
- Returns `OK`.

`GET key`

- Returns a bulk string if key exists and is not expired.
- Returns null bulk string when key is missing or expired.

`DEL key [key ...]`

- Deletes one or more keys.
- Returns integer count of deleted keys.

`EXISTS key [key ...]`

- Returns integer count of existing, non-expired keys.

`EXPIRE key seconds`

- Sets expiration for an existing key.
- Returns `1` if expiration was set, `0` if key does not exist.
- If `seconds <= 0`, delete the key immediately and return `1` when the key existed.
- Non-integer or out-of-range values return `ERR value is not an integer or out of range`.
- Already expired keys behave as missing keys.

`TTL key`

- Returns remaining lifetime in seconds.
- Returns `-2` when key does not exist.
- Returns `-1` when key exists without expiration.
- Already expired keys behave as missing keys and return `-2`.
- Remaining time is rounded down to seconds, matching Redis-style integer responses.

## Command Acceptance Matrix

| Command | Success Cases | Error Cases |
| --- | --- | --- |
| `PING` | no args, one message arg | more than one arg |
| `SET` | exactly key and value | wrong arity, unsupported options |
| `GET` | existing key, missing key, expired key | wrong arity |
| `DEL` | one key, multiple keys, missing keys | no key args |
| `EXISTS` | one key, multiple keys, missing keys, expired keys | no key args |
| `EXPIRE` | existing key, missing key, zero/negative seconds | wrong arity, invalid integer |
| `TTL` | key with ttl, key without ttl, missing/expired key | wrong arity |

## Error Handling

Protocol errors:

- Malformed RESP should return a RESP error and close the connection if stream framing is no longer reliable.
- Network-level read/write deadline timeouts are not protocol errors. They close the connection silently without writing a RESP error frame.

Command errors:

- Unknown command returns `ERR unknown command`.
- Wrong arity returns `ERR wrong number of arguments`.
- Invalid integer values return `ERR value is not an integer or out of range`.

Server errors:

- Per-connection failures are logged and isolated.
- Listener startup failure should fail fast.
- Graceful shutdown can be added after the MVP starts successfully.

## Concurrency Model

- One goroutine accepts TCP connections.
- Each accepted connection runs in its own goroutine.
- Store uses `sync.RWMutex` for thread-safe access.
- Expiration cleanup runs in a background goroutine on an interval.

The first version favors correctness and simplicity over lock-free optimization.

## Testing Strategy

Unit tests:

- RESP parser handles valid and invalid RESP arrays.
- RESP encoder returns Redis-compatible wire format.
- Store supports get, set, delete, exists, expire, and ttl semantics.
- Command dispatcher validates arity and maps commands to store calls.
- Values are binary-safe: command names may be normalized, but keys and values are preserved as byte content where possible.
- Background cleanup can be stopped, so tests do not leak goroutines.

Integration tests:

- Start `xredis-server` on a random local port.
- Connect over TCP.
- Send RESP commands.
- Verify responses for the MVP command set.

Manual verification:

```bash
go test ./...
go run ./cmd/xredis-server
redis-cli -p 6379 PING
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello
```

## Initial Directory Layout

```text
xredis/
├── cmd/
│   └── xredis-server/
│       └── main.go
├── internal/
│   ├── command/
│   │   ├── dispatcher.go
│   │   └── commands.go
│   ├── config/
│   │   └── config.go
│   ├── resp/
│   │   ├── reader.go
│   │   └── writer.go
│   ├── server/
│   │   ├── connection.go
│   │   └── server.go
│   ├── store/
│   │   ├── store.go
│   │   └── value.go
├── tests/
│   └── integration/
├── docs/
│   └── superpowers/
│       └── specs/
├── go.mod
├── README.md
└── .gitignore
```

## Extension Roadmap

Phase 2: Persistence

- Add `internal/persistence`.
- Implement AOF append and replay.
- Add fsync policy configuration.

Phase 3: More Redis Data Types

- Add list, hash, set, and sorted set value implementations.
- Keep command handlers thin by moving data-type behavior into store-level methods.

Phase 4: Pub/Sub and Transactions

- Add connection state for `MULTI/EXEC`.
- Add pub/sub broker independent from the key-value store.

Phase 5: Replication

- Add replication backlog abstraction.
- Add primary-replica sync protocol.

Phase 6: Cluster

- Add slot calculation, node metadata, and redirect responses.
- Keep cluster routing outside the core store.

## Design Decisions

1. Use RESP2 first because it is enough for `redis-cli` compatibility and simpler than RESP3.
2. Use a package-oriented Go design instead of a heavy clean architecture hierarchy because this is a systems server, not a CRUD application.
3. Use `sync.RWMutex` in the first store implementation to keep behavior obvious and testable.
4. Keep persistence out of MVP to avoid coupling command execution to disk I/O before the in-memory semantics are stable.
5. Keep `internal` packages private until a stable public API exists.
6. Do not create placeholder packages for future features until their first implementation needs them.

## Success Criteria

- `go test ./...` passes.
- `go run ./cmd/xredis-server` starts a local TCP server.
- `redis-cli` can successfully run `PING`, `SET`, `GET`, `DEL`, `EXISTS`, `EXPIRE`, and `TTL`.
- Expired keys behave consistently across `GET`, `EXISTS`, and `TTL`.
- Package boundaries remain clear enough that persistence can be added without rewriting protocol or command dispatch code.
