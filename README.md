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
  local writes while configured as a replica. If the primary disconnects, it
  retries with exponential backoff (100 ms initial, capped at 5 seconds),
  re-authenticates when configured, and installs a fresh snapshot after
  reconnecting.
- **CLI and benchmark:** `miniredis-cli` is an interactive local client;
  `miniredis-benchmark` measures SET/GET throughput and average request
  latency.

## Architecture and request lifecycle

```mermaid
flowchart LR
    Clients["Clients"] <-->|TCP| Server["Server: accept loop and bounded worker pool"]
    Server -->|request bytes| Parser["Incremental RESP parser"]
    Parser -->|parsed command| Handler["Command handler"]
    Handler -->|RESP response| Server
    Handler <-->|read and mutate| Store["In-memory key-value store"]
    Handler -->|append before mutation| AOF["Append-only file"]
    AOF -->|replay on startup| Store
    Store -->|live state for rewrite| AOF
    Handler <-->|publish and subscribe| PubSub["Pub/Sub"]
    PubSub -->|message frames| Clients
    Handler -->|register and forward mutations| PrimaryRep["Primary replication"]
    PrimaryRep -->|snapshot, then mutation stream| ReplicaRep["Replica replication"]
    ReplicaRep -->|persist and apply| ReplicaAOF["Replica AOF"]
    ReplicaRep -->|install snapshot and apply| ReplicaStore["Replica key-value store"]
    Expirer["Background expiration worker"] --> Store
    Expirer -->|persist and forward expired-key deletions| AOF
    Expirer -->|replicate deletions| PrimaryRep
```

For each client connection, the accept loop sends the initial greeting and
places the socket in the bounded worker queue. A worker handles that
connection, incrementally parses RESP arrays (including partial and pipelined
frames), checks the connection's authentication state, and dispatches parsed
commands. Replies are encoded as RESP and sent on the same connection. A
worker remains occupied for the lifetime of its client connection, including
while that client is idle; this is a fixed worker pool, not an event-driven
connection model.

Mutations are serialized. The command handler records a successful mutation
in the AOF before changing the in-memory keyspace, then forwards it to
registered replicas. `EXPIRE` uses an absolute deadline in persistence and
replication. The background expiration worker checks periodically and handles
expired-key deletion through the same persistence and replication path.

The server accepts at most 1,024 arguments and 64 MiB per command. If the
bounded pending-client queue is full, it sends `-ERR server busy` when possible
and closes the excess connection.

## Build and run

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

In one terminal, start the server:

```sh
./miniredis 6380
```

In another terminal, connect using the bundled CLI:

```sh
./miniredis-cli
```

The server listens on `0.0.0.0:6380` by default. An optional port argument
selects a different listening port. `--workers COUNT` configures 1 to 256
client workers; the default is 4. The pending-client queue is bounded to eight
tasks per worker. For example:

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
- `role`: `primary` or `replica` according to the configured replication
  mode. A replica remains a replica, and stays read-only, while reconnecting.
- `replication_link_status`: `connected` when a replica has an active upstream
  or a primary has at least one registered replica; otherwise `disconnected`.
- `replication_connection_state`: replica upstream state: `disconnected`,
  `connecting`, `synchronizing`, `connected`, or `reconnecting`. On a primary,
  this is `connected` when at least one downstream replica is registered and
  `disconnected` otherwise. A reconnecting replica does not report a healthy
  link while its dataset may be stale.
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

At startup MiniRedis replays RESP `SET`, `DEL`, and `EXPIREAT` records from the
AOF to rebuild storage. Expiration timestamps are absolute, so downtime counts
toward a key's TTL. Expired entries found during replay are not restored as
live keys. Successful mutations are appended before the corresponding
in-memory mutation.

Trigger compaction from the CLI or any RESP client with `REWRITEAOF`:

```text
REWRITEAOF
```

The rewrite is synchronous and briefly serializes mutations while it snapshots
the live keyspace. MiniRedis writes a replacement file beside the current AOF
and renames it into place; failed writes or replacements leave the prior AOF
intact. The rewritten file uses the same RESP `SET` and `EXPIREAT` records, so
existing AOF replay remains compatible. The rewrite flushes the temporary
file and uses atomic rename where supported, but does not call `fsync`; it does
not guarantee survival of sudden power loss or storage-device failure.

## Primary–replica example

The bundled CLI always connects to `localhost:6380`. Start the primary on
6381 and the replica on 6380, each in a different working directory so their
AOF files remain independent. Run each command in a separate terminal from
the repository root:

```sh
mkdir -p primary-data
(cd primary-data && ../miniredis 6381)
```

```sh
mkdir -p replica-data
(cd replica-data && ../miniredis 6380)
```

In another terminal, connect the replica to the primary:

```text
./miniredis-cli
mini-redis> REPLICAOF 127.0.0.1 6381
```

If authentication is enabled, set the same `MINIREDIS_PASSWORD` on both
servers and authenticate the CLI connection to the replica before sending
`REPLICAOF`.

The replica authenticates upstream first when configured, then starts the
replication handshake. The primary serializes mutations while it sends
`SYNCBEGIN`, the current live keyspace as RESP `SET` records (and `EXPIREAT`
records for keys with TTL), and `SYNCEND`. It registers the replica before
allowing later writes to proceed, so those writes follow the snapshot in the
stream. Empty datasets still have begin/end markers. The replica stages the
incoming snapshot and installs it in storage and its AOF only after receiving
the complete end marker; failed transfers leave its previous dataset intact.
After synchronization, streamed mutations are persisted and applied as they
arrive. This is MiniRedis's own handshake carried in RESP frames, not Redis's
replication protocol. A large snapshot can temporarily block primary writes.
`REPLICAOF` returns success only after the initial snapshot has been fully
received and persisted; initial connection, authentication, and snapshot
failures return an error.
After an established upstream disconnects, the replica stays read-only and
retries with exponential backoff from 100 ms up to a 5-second maximum. Each
successful reconnect performs the same full dataset synchronization; a failed
snapshot remains visible as `reconnecting` in `INFO`, and the previous dataset
is retained until a complete snapshot can be persisted and installed.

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

### Measured sample

The following measurements were obtained by running the benchmark against a
local MiniRedis server with its default four workers, over loopback. Each
configuration used 4,000 measured requests per operation and 100 warm-up
requests per operation; every phase completed with 4,000 successes, zero
failures, and zero unattempted requests.

| Clients | Value bytes | Operation | Requests/s | Average µs | p50 µs | p95 µs | p99 µs |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 32 | SET | 16,793.32 | 58.06 | 55.42 | 78.00 | 93.96 |
| 1 | 32 | GET | 39,743.14 | 23.85 | 24.29 | 29.46 | 32.58 |
| 4 | 32 | SET | 24,606.90 | 160.88 | 154.92 | 212.50 | 289.96 |
| 4 | 32 | GET | 116,312.74 | 32.99 | 31.71 | 47.25 | 55.96 |
| 4 | 4,096 | SET | 8,216.61 | 484.72 | 248.54 | 1,920.08 | 3,942.92 |
| 4 | 4,096 | GET | 111,910.68 | 34.33 | 32.92 | 49.62 | 61.08 |

This is one local run per configuration, not a performance guarantee. It was
measured on 2026-12-09 on an Apple arm64 Mac (Darwin 25.6.0; Apple clang
21.0.0; 14 CPUs reported by the host). The server used the default four-worker
configuration. Comparisons should be repeated on the target hardware under
controlled load.

## Tests

Unit tests cover storage, command behavior, TTL, persistence recovery and
rewrite, concurrent writes during compaction, Pub/Sub, and replicated
mutation application. A separate TCP integration suite starts temporary
server processes to test networking, Pub/Sub, error handling, and
primary–replica snapshots and streaming, including large and empty snapshots,
expirations, synchronization-time writes, snapshot persistence failures,
primary shutdown/restart recovery with and without authentication, simultaneous
clients, bounded-queue saturation, and graceful shutdown:

```sh
make test
make test-network
```

## Docker local development

Build and run the image directly, publishing port `6380` and persisting the
AOF in a named volume:

```sh
docker build -t miniredis .
docker run --rm --name miniredis -p 6380:6380 \
  -v miniredis-data:/data miniredis
```

Or use Compose, which builds the image and configures the same port and volume:

```sh
docker compose up --build
```

Optionally set a password before starting Compose; the service passes this
environment variable to the server:

```sh
export MINIREDIS_PASSWORD='replace-with-a-secret'
docker compose up --build
```

Connect from the host with `./miniredis-cli` or a RESP-capable client at
`localhost:6380`. Stop the container with Ctrl-C; the named volume retains
`appendonly.aof` across container recreation.

To stop and remove the named data volume as well:

```sh
docker compose down --volumes
```

The Dockerfile uses Alpine build and runtime stages. The runtime image contains
the server executable and its C++ runtime dependency; the CLI and tests remain
host development tools. The container runs as root and listens on all
interfaces inside the container; do not expose it to untrusted networks.

## Project layout

```text
.
├── .github/workflows/ci.yml  # Build, tests, and AddressSanitizer CI
├── .dockerignore             # Docker build-context exclusions
├── .gitignore                # Local build and runtime artifacts
├── Dockerfile                # Multi-stage server image
├── compose.yaml              # Local server and persistent named volume
├── Makefile                  # Build, unit, and network-test targets
├── README.md
├── src/
│   ├── append_only_log.*     # AOF append, replay, and rewrite
│   ├── benchmark.cpp         # SET/GET benchmark executable
│   ├── cli_main.cpp          # Interactive local CLI
│   ├── client_connection.*  # Client socket framing and responses
│   ├── command_handler.*     # Commands, auth, metrics, persistence hooks
│   ├── key_value_store.*     # Key/value data and expiry state
│   ├── main.cpp              # Server entry point
│   ├── pub_sub.*             # In-memory channel subscriptions
│   ├── replication.*         # Snapshot handshake and mutation streaming
│   ├── resp_parser.*         # Incremental RESP parser
│   ├── runtime_stats.h       # Thread-safe runtime counters
│   ├── server.*              # Listener and background expiration worker
│   └── thread_pool.*         # Bounded client worker pool
├── tests/
│   ├── network_tests.cpp     # TCP and multi-process integration tests
│   └── unit_tests.cpp        # Component and command tests
└── miniredis                 # Server executable built by make
```

## Known limitations and security considerations

- MiniRedis is a small Redis-inspired project, not a Redis-compatible server.
  It implements only the commands listed above and a limited RESP command
  parser; the interactive CLI splits most arguments on whitespace and does not
  implement general quoting or escaping.
- An idle client occupies one worker. The queue is bounded, so excess
  connections are rejected when it is full. There is no event-driven I/O.
- Replication retries after an upstream disconnect and resynchronizes with a
  full snapshot; it does not resume from an offset. While disconnected, the
  replica remains read-only and retains its last complete dataset, which may
  be stale until synchronization succeeds. There is no failover or leader
  election.
- AOF rewrite uses a temporary file and atomic rename where supported, but
  does not `fsync` the file or containing directory. Persistence should not
  be treated as power-loss-safe.
- Authentication is an optional shared password over plaintext TCP. There is
  no TLS, per-user ACL, credential rotation, or protection against local
  process inspection. The Docker image runs as root by default.
- Pub/Sub messages and subscriptions are in memory and are not persisted or
  replicated.
- Runtime memory usage is an estimate of live key/value payload bytes, not
  total process memory. Benchmark measurements are machine- and workload-
  dependent and should not be generalized beyond their recorded environment.
