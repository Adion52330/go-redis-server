# go-redi-server

A Redis-compatible in-memory key-value server written from scratch in Go. Built to explore TCP networking, RESP2 wire framing, leader-follower replication, publish/subscribe messaging, and Append-Only File (AOF) persistence.

## Features

- **Core Protocol & Key-Value Store**
  - Concurrent TCP server handling multiple clients via goroutines
  - RESP2 command parsing and length-prefixed bulk string encoding
  - `PING`, `ECHO`, `GET`, and `SET` with millisecond `PX` expiration
  - `CONFIG GET` for runtime server configuration
- **Leader-Follower Replication**
  - Custom port (`--port`) and replica mode (`--replicaof "<host> <port>"`)
  - `INFO replication` reporting role, `master_replid`, and `master_repl_offset`
  - Full replica handshake: `PING` → `REPLCONF listening-port` → `REPLCONF capa psync2` → `PSYNC ? -1`
  - Empty RDB snapshot transfer (`+FULLRESYNC` followed by binary RDB payload)
  - Asynchronous write command propagation from master to connected replicas
  - Byte-offset tracking and `REPLCONF GETACK *` / `REPLCONF ACK <offset>` handling
  - Blocking `WAIT <numreplicas> <timeout>` using a notification channel and timer
- **Pub/Sub Messaging**
  - `SUBSCRIBE`, `UNSUBSCRIBE`, and `PUBLISH` across named channels
  - Subscribed-mode command restrictions (allows `PING`, `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `QUIT`, `RESET`)
  - Automatic cleanup of subscriber connections on disconnect
- **AOF Persistence**
  - Configurable via `--appendonly`, `--dir`, `--appenddirname`, `--appendfilename`, and `--appendfsync`
  - Creates and reads the AOF manifest (`.manifest`) to track incremental `.incr.aof` files
  - Appends write commands in RESP format with `appendfsync always` support
  - Replays the AOF file on startup to restore in-memory state and `PX` expirations

## Quickstart

### Build & Run (Default Master on port 6379)
```bash
go run .
```

## Benchmarks

Tested locally using `redis-benchmark` (50 concurrent clients, in-memory mode with `--appendonly no`, no pipelining):

| Workload | Command | Throughput (RPS) | p50 Latency |
|---|---|---|---|
| Baseline (100k reqs, 50 clients) | `PING_MBULK` | 171,232.88 | 0.143 ms |
| Baseline (100k reqs, 50 clients) | `SET` | 169,779.30 | 0.143 ms |
| Baseline (100k reqs, 50 clients) | `GET` | 176,056.33 | 0.143 ms |
| Random keys (`-r 10000`, 100k reqs) | `SET` | 164,744.64 | 0.143 ms |
| Random keys (`-r 10000`, 100k reqs) | `GET` | 159,744.41 | 0.151 ms |
| 512-byte payload (`-d 512`, 50k reqs) | `SET` | 172,413.80 | 0.143 ms |
| 512-byte payload (`-d 512`, 50k reqs) | `GET` | 158,227.84 | 0.159 ms |

### Takeaways
- **Consistent ~160k–176k RPS:** `PING`, `SET`, and `GET` perform nearly identically, indicating throughput is primarily bounded by TCP/syscall and RESP parsing overhead rather than map operations.
- **Low median latency:** `p50` stays between `0.143 ms` and `0.159 ms` even under 10k random keys and 512-byte payloads.
- **Minimal keyspace/payload degradation:** Expanding the keyspace to 10k keys drops `GET` throughput by ~9%, and increasing payloads to 512 bytes lowers `GET` slightly due to formatting and writing larger RESP bulk strings back to clients.
```[cite: 23, 24, 25]

*(If you want an even better note for interviews: if you ever revisit this project, swapping `strings.Split` for `bufio.Reader` + `parseRESPCommand` would unlock pipelining `-P 16`, which typically pushes throughput several times higher.)*