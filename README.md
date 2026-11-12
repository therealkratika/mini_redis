# MiniRedis

[![CI](https://github.com/therealkratika/mini_redis/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/therealkratika/mini_redis/actions/workflows/ci.yml)

MiniRedis is an **educational Redis-inspired implementation** written in
C++17. It is intended to demonstrate how a small TCP data server can be built
from RESP parsing, concurrent client handling, in-memory storage, persistence,
Pub/Sub, and primary–replica streaming. It is not production Redis and does
not aim to provide Redis compatibility, production-grade security, or
operational guarantees.

## Features and architecture

- **TCP server:** listens on port `6380` by default and dispatches accepted
  clients to a fixed-size worker pool with a bounded queue. The default is
  four workers and eight queued connections per worker. Configure the worker
  count with `--workers`, for example `./miniredis 6381 --workers 8`.
- **Basic authentication:** optionally protects client commands and
  primary–replica connections with a shared password configured through
  `MINIREDIS_PASSWORD`.
- **RESP protocol:** commands are sent as RESP arrays of bulk strings, and
  responses use RESP simple strings, errors, integers, bulk strings, and
  arrays. The server accepts RESP command frames, not Redis inline/Telnet
  command syntax.
- **In-memory storage:** string keys and values are kept in a mutex-protected
  hash map. The command handler dispatches requests separately from the
  networking layer.
- **Runtime information:** `INFO` returns uptime, client and command counts,
  live key and expiration counts, replication state, AOF size, and an estimate
  of key/value payload memory.
- **TTL:** `EXPIRE key seconds` assigns a relative expiry; `TTL key` returns
  remaining whole seconds, `-1` for a key without an expiry, or `-2` for a
  missing/expired key. Expired entries are removed lazily when accessed and by
  a background worker that checks once per second.
- **Append-only persistence:** successful `SET`, `MSET`, `INCR`, `DECR`,
  `DEL`, and expiration changes are recorded as RESP commands in
  `appendonly.aof` in the server's working directory. String mutations are
  persisted as compatible `SET` records (and `EXPIREAT` when needed). The log
  is replayed at startup. Expiry is recorded as an absolute deadline, and the
  background worker persists expired-key cleanup as `DEL`. Time while the
  server is stopped counts toward TTL. `REWRITEAOF` compacts the log to the
  current live keyspace, preserving expiration deadlines.
- **Pub/Sub:** connected clients can subscribe to channels and receive RESP
  message frames. Subscriptions are in memory and end when their client
  disconnects.
- **Primary–replica streaming:** a replica can follow a primary with
  `REPLICAOF host port`. The primary first transfers its current key-value
  dataset, including absolute expiration deadlines, then forwards subsequent
  `SET`, `MSET`, `INCR`, `DECR`, `DEL`, and `EXPIRE` mutations. Snapshot records
  use RESP command frames, and the primary orders the snapshot before live
  writes so mutations during synchronization are not lost. The replica
  replaces its persisted dataset with the snapshot and persists subsequent
  replicated mutations, including background expiration deletions. It rejects
  local writes while connected.
- **CLI and benchmark:** `miniredis-cli` is an interactive local client;
  `miniredis-benchmark` measures SET/GET throughput and average request
  latency.

The replication mechanism is deliberately simple: it does not resume writes
missed after a disconnection or reconnect automatically after a primary
disconnect. When authentication is enabled, the replica authenticates to its
primary with the same configured password before registering. A snapshot is
transferred as a sequence of RESP commands and committed on the replica only
after the complete snapshot marker arrives; a failed transfer leaves the prior
replica dataset and AOF intact. Pub/Sub is connection-local and is not
persisted. The implementation omits many Redis commands, data types, protocol
features, and production safeguards.

## Build

Requirements: a C++17 compiler, GNU Make, and POSIX sockets (Linux or macOS).

```sh
make
```

This builds the server, CLI, and benchmark:

```text
./miniredis
./miniredis-cli
./miniredis-benchmark
```

The server listens on `0.0.0.0:6380`. An optional port argument selects a
different listening port. `--workers COUNT` configures 1 to 256 client workers;
the default is 4. The pending-client queue is bounded to eight tasks per
worker. For example:

```sh
./miniredis 6381 --workers 8
```

## Authentication

Set `MINIREDIS_PASSWORD` before starting the server to require a password:

```sh
export MINIREDIS_PASSWORD='replace-with-a-secret'
./miniredis
```

With a password configured, only `AUTH password` and `PING` are allowed before
authentication. Authentication is maintained independently for each client
connection. `AUTH` compares the supplied password without an early exit on
matching bytes, and its arguments are omitted from command logs. If
`MINIREDIS_PASSWORD` is unset or empty, authentication is disabled and clients
remain compatible without `AUTH`; sending `AUTH` in that mode returns an
error.

For replication, configure the same `MINIREDIS_PASSWORD` on both the primary
and replica. The replica authenticates to the primary before issuing its
replication handshake, and clients must authenticate separately to either
server.

This is basic access control, not production-grade security: connections are
not encrypted, so `AUTH` and other traffic are plaintext on the network. The
password is kept in process memory and environment-variable handling may
expose it to local process inspection. There are no per-user accounts, ACLs,
or credential rotation mechanisms; use a trusted network and do not treat
this as a substitute for TLS or a production authentication system.

Each worker processes one client connection at a time. When the bounded queue
is full, the server returns `-ERR server busy` and closes the excess
connection. SIGINT and SIGTERM stop accepting clients, shut down active and
queued sockets to wake blocked workers, drain queued cleanup tasks, and join
the worker threads before exiting.

## Supported commands

Commands are case-insensitive. Keys and values are strings.

| Command | Behavior |
| --- | --- |
| `AUTH password` | Authenticates this connection when a password is configured. |
| `INFO` | Returns server runtime metrics in a RESP bulk string. |
| `PING [message]` | Returns `PONG`, or the message as a bulk string. |
| `SET key value` | Stores a value; returns `OK`. |
| `GET key` | Returns the value or a null bulk string if absent. |
| `MGET key [key ...]` | Returns an array of values or null bulk strings in key order. |
| `MSET key value [key value ...]` | Atomically stores one or more pairs; returns `OK`. |
| `INCR key` | Increments a signed 64-bit integer; a missing key starts at `0`. |
| `DECR key` | Decrements a signed 64-bit integer; a missing key starts at `0`. |
| `DEL key [key ...]` | Deletes keys and returns the number removed. |
| `EXPIRE key seconds` | Sets a key's expiry; returns `1` if the key exists, otherwise `0`. |
| `TTL key` | Returns remaining seconds, `-1` for no expiry, or `-2` when absent/expired. |
| `SUBSCRIBE channel [channel ...]` | Subscribes the current connection and returns subscription acknowledgements. |
| `PUBLISH channel message` | Broadcasts a message and returns the number of subscribers. |
| `REPLICAOF host port` | Configures this server to stream from a primary. |
| `REWRITEAOF` | Rewrites the AOF to contain only the current live dataset. |

`INCR` and `DECR` reject non-integer values and signed 64-bit overflow or
underflow. They preserve an existing key expiration. `MGET` returns a null bulk
string for each missing or expired key.

## INFO metrics

`INFO` returns a CRLF-delimited RESP bulk string with `# Server`, `# Keyspace`,
`# Replication`, `# Persistence`, and `# Memory` sections:

- `uptime_in_seconds`: elapsed monotonic time since the server began listening.
- `connected_clients`: accepted client sockets currently tracked by the
  server, including clients waiting in the bounded worker queue.
- `total_commands_processed`: valid RESP commands passed to command handling;
  includes `INFO`, `AUTH`, and `PING`, but excludes malformed protocol frames
  and internal replication-stream records.
- `total_keys`: currently live keys; expired entries are excluded even if
  background cleanup has not removed them yet.
- `expired_keys`: cumulative keys removed after reaching their expiry since
  process startup, whether discovered by lazy access, background cleanup, AOF
  replay, or snapshot cleanup.
- `role`: `primary` or `replica` according to the server's current replication
  mode. A replica that loses its primary returns to `primary` mode.
- `replication_link_status`: `connected` when a replica has an active upstream
  or a primary has at least one registered replica; otherwise `disconnected`.
- `connected_replicas`: registered downstream replica connections (zero on a
  replica).
- `aof_size_bytes`: current append-only file size; zero if the file does not
  exist. `INFO` returns an error if the file cannot be inspected.
- `used_memory_estimate_bytes`: sum of live key and value byte lengths. This
  estimate excludes hash-map, allocator, and other process memory overhead; it
  is not resident-set size.

Keyspace totals and payload memory are sampled by scanning the store when
`INFO` is requested. Other counters are maintained as events occur, so normal
commands do not trigger these scans.

The CLI accepts one command per input line. For `PUBLISH`, the remainder of
the line after the channel is treated as the message and may contain spaces.
Use `QUIT`, `EXIT`, or Ctrl-D to close the CLI connection.

Example CLI session:

```text
$ ./miniredis-cli
Hello from MiniRedis!
mini-redis> SET name Kratika
+OK
mini-redis> GET name
$7
Kratika
mini-redis> EXPIRE name 60
:1
mini-redis> TTL name
:59
```

## RESP and TCP

The server expects RESP array requests. For example, `SET name Kratika` is
encoded as:

```text
*3\r\n
$3\r\nSET\r\n
$4\r\nname\r\n
$7\r\nKratika\r\n
```

TCP is a byte stream, so one request may arrive across multiple reads and
multiple requests may arrive together. MiniRedis buffers partial frames and
processes pipelined commands in order. Malformed or incomplete requests receive
a protocol error when possible and close only that client connection.

## Persistence

By default, the append-only log is `appendonly.aof` in the process working
directory. Keep that file to recover the in-memory key space after restart.
When using Docker Compose, the working directory is `/data`, backed by the
`miniredis-data` named volume.

Trigger compaction from the CLI or any RESP client with `REWRITEAOF`:

```text
REWRITEAOF
```

The rewrite is synchronous and briefly serializes mutations while it snapshots
the live keyspace. MiniRedis writes a replacement file beside the current AOF
and renames it into place; failed writes or replacements leave the prior AOF
intact. The rewritten file uses the same RESP `SET` and `EXPIREAT` records, so
existing AOF replay remains compatible.

## Primary–replica example

Start two servers in separate terminals:

```sh
./miniredis 6380
./miniredis 6381
```

Connect the replica to the primary using the CLI (which defaults to port
6380), or send the RESP command directly to port 6381:

```text
REPLICAOF 127.0.0.1 6380
```

To control primary and replica state independently, run each server with a
different working directory so each uses its own AOF file.

## CLI and benchmark

The interactive client connects to `localhost:6380`:

```sh
./miniredis-cli
```

The benchmark runs separate SET and GET phases over persistent TCP connections.
For each phase it reports successful, failed, and unattempted requests,
attempted requests per second, average round-trip latency, and p50/p95/p99
latency:

```sh
./miniredis-benchmark --requests 100000 --clients 4 --warmup 100 \
  --value-size 32
```

Options: `--host HOST`, `--port PORT`, `--requests COUNT`, `--clients COUNT`,
`--warmup COUNT`, and `--value-size BYTES`. Request count and clients must be
positive; warm-up count and value size may be zero. If clients exceeds requests,
the benchmark uses one client per request.

The reported throughput is attempted requests divided by the measured phase's
wall-clock time. Latencies cover attempted requests, including a request that
fails while sending or reading its response; unattempted requests have no
latency sample. Percentiles use nearest-rank selection. Warm-up operations use
separate deterministic keys, run before each measured phase, and are excluded
from its counts and timing; each warm-up phase is sequential on one connection.
GET warm-up reads the keys created by SET warm-up. The benchmark uses fixed,
indexed keys and a repeatable `x` payload of the requested size; it prints the
effective workload settings with each run.

For repeatable comparisons, use the same server configuration and benchmark
options, run phases on an otherwise idle server, and avoid concurrent benchmark
processes. Connection setup and warm-up are excluded from measured time, while
request encoding is done before each request's latency timer starts. Latency
covers socket send and response reading/validation; the phase throughput
interval includes client coordination and completion. Results still depend on
machine load, network conditions, and server state.

## Tests

Unit tests cover storage, command behavior, TTL, persistence recovery and
rewrite, concurrent writes during compaction, Pub/Sub, and replicated
mutation application. A separate TCP integration suite starts temporary
server processes to test networking, Pub/Sub, error handling, and
primary–replica snapshots and streaming, including large and empty snapshots,
expirations, synchronization-time writes, snapshot persistence failures,
simultaneous clients, bounded-queue saturation, and graceful shutdown:

```sh
make test
make test-network
```

## Docker local development

Build and start MiniRedis, publishing port `6380` and persisting the AOF in a
named volume:

```sh
docker compose up --build
```

Connect from the host with `./miniredis-cli` or a RESP-capable client at
`localhost:6380`. Stop the container with Ctrl-C; the named volume retains
`appendonly.aof` across container recreation.

To stop and remove the named data volume as well:

```sh
docker compose down --volumes
```

The Dockerfile uses Alpine build and runtime stages. The image contains only
the compiled server, keeping the runtime small; the CLI and tests remain host
development tools.
