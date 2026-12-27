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