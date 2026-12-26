# FlashKV — High-Throughput Concurrent Key-Value Store (C++17)

FlashKV is a low-latency, thread-safe in-memory key-value storage engine built from scratch in modern C++17. It combines **lock-striped LRU sharding**, **per-key TTL expiration**, **CRC32-verified Write-Ahead Logging (WAL)** for crash recovery, and a multi-threaded **POSIX TCP server**.

## Architecture

```
Client (TCP / Embedded C++ API)
         │
         ▼
┌──────────────────────────────┐
│  FlashKV Router (std::hash)  │ ──► Binary WAL (CRC32 + Compaction)
└─────────┬────────────────────┘
          │ key_hash % N_SHARDS
    ┌─────┴──────┬───────────┐
    ▼            ▼           ▼
┌────────┐  ┌────────┐  ┌────────┐
│Shard 0 │  │Shard 1 │  │Shard N │   Each shard: std::mutex +
│LRU+Map │  │LRU+Map │  │LRU+Map │   std::unordered_map + std::list (O(1))
└────────┘  └────────┘  └────────┘
```

### Key Engineering Highlights
- **O(1) Cache Operations:** Each shard pairs `std::unordered_map<std::string, std::list<Entry>::iterator>` with `std::list<Entry>` to guarantee $O(1)$ lookups, updates, deletions, and LRU evictions via `std::list::splice` with zero memory shifting.
- **Lock Striping (Sharded Concurrency):** Partitioning the keyspace across configurable shards eliminates global lock bottlenecks under multi-threaded read/write workloads.
- **Crash Recovery & WAL Compaction:** Mutations are framed with IEEE 802.3 CRC32 checksums and appended to a binary Write-Ahead Log. On restart, valid entries are replayed while corrupted tail frames from simulated power loss are safely discarded. `compact_wal()` atomically rewrites live keys to prevent unbounded log growth.
- **TCP Network Interface:** Built-in thread-pooled POSIX TCP server supporting `SET <k> <v> [ttl_ms]`, `GET <k>`, `DEL <k>`, `STATS`, `COMPACT`, `PING`, and `QUIT`.

## Build, Test & Benchmark

```bash
# Build all binaries (g++ with C++17, -O3, pthread)
make

# Run unit tests (CRUD, LRU eviction, TTL expiry, WAL corruption recovery, 8-thread stress test)
make test

# Run throughput & tail-latency benchmark (200,000 ops/run, 80% GET / 20% PUT)
make bench

# Start the TCP server on port 6380
./flashkv_server 6380 flashkv.wal
```

### Benchmark Results (80% GET / 20% PUT, 200,000 ops/run)

| Threads | Shards | Throughput | p50 Latency | p99 Latency |
| :--- | :--- | :--- | :--- | :--- |
| 1 | 1 | 723,360 ops/sec | 1.21 µs | 2.52 µs |
| 4 | 1 (Global Lock) | 260,985 ops/sec | 2.29 µs | 158.65 µs |
| 4 | 16 (Lock-Striped) | **887,850 ops/sec** | 1.85 µs | 51.31 µs |
| 4 | 32 (Lock-Striped) | 686,160 ops/sec | 1.90 µs | **30.88 µs** |

> Sharding across 16 partitions delivers a **3.40x throughput speedup** over global locking under 4-thread contention, while 32 shards reduce p99 tail latency by **80.5%** (158.65 µs → 30.88 µs).

## Example TCP Session

```bash
nc localhost 6380
SET user:42 active 60000
+OK
GET user:42
$active
STATS
+KEYS=1 HITS=1 MISSES=0 EVICTIONS=0 WAL_REPLAYED=0
QUIT
+BYE
```
