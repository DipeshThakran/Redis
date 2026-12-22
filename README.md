# Sharded C++ Redis Server

A lightweight, high-throughput Redis-compatible in-memory data store written in C++17. Supports strings, lists, and hashes over TCP using the Redis Serialization Protocol (RESP), O(1) list head/tail operations, O(1) lazy TTL expiration with a background sweeper, 32-shard lock striping, and periodic disk persistence.

![Custom C++ Redis Engine Optimization Benchmarks](benchmark_results.png)

---

## Visual Architecture & Scaling

### 32-Shard Lock-Striping Router
Keys map deterministically to 32 cache-line-aligned (`alignas(64)`) shards via `std::hash<std::string>{}(key) % 32`. Compared to a single global mutex (where 7 of 8 threads block behind one lock), 32-shard striping lets concurrent requests execute in parallel across independent `Shard` mutexes.

<p align="center">
  <img src="img/shardvisual.gif" alt="Lock-Striping Contention Animation (32 Shards vs 4 Shards vs 1 Global Lock)" width="680" />
</p>

> Open [shardvisual.html](shardvisual.html) locally in a browser to interactively toggle `1 Global Lock`, `4 Shards`, and `32 Shards`, adjust thread counts (`1`–`8`), inspect shard queues, and fire new request waves.

### Thread-Count Throughput Scaling
Benchmarking `1` to `32` threads in [benchmark.cpp](benchmark.cpp) across `100% GET`, `80% GET / 20% SET`, and `100% SET` highlights hardware saturation at **4 threads** (P-core peak) before E-core spillover and cross-cluster synchronization cause a **-35% to -58%** drop at **8 threads**:

<p align="center">
  <img src="img/Screenshot%202026-12-22%20at%2011.15.06%E2%80%AFPM.png" alt="Throughput Scaling by Thread Count (1T to 32T)" width="680" />
</p>

---

## Key Architectural Upgrades

| Area | Baseline | Current Implementation | Impact |
| :--- | :--- | :--- | :--- |
| **List Storage** | `std::vector<std::string>` (`insert`/`erase` at index `0`) | `std::deque<std::string>` (`push_front`/`pop_front`) | **O(1)** `LPUSH` & `LPOP` (**195x faster**: `52.8K` → `10.3M ops/sec`) |
| **TTL Expiration** | O(N) `purgeExpired()` scan on every read | O(1) `isExpiredAndDelete()` + 5s `std::condition_variable` sweeper thread | **O(1)** reads under TTL load (**195x faster**: `26.1K` → `5.1M ops/sec`) |
| **Concurrency** | Single global `std::mutex db_mutex` | `NUM_SHARDS = 32` cache-line-aligned (`alignas(64)`) `Shard` buckets | **3.5x faster** mixed 8-thread throughput (`4.6M` → `16.4M ops/sec`) |
| **Cross-Shard Ops** | Global lock | Single `std::lock_guard` (same shard) / deadlock-free `std::scoped_lock` (2 shards) | Safe concurrent `RENAME` across shards |
| **Correctness Fixes** | `del()` returned `false`; `flushAll()` kept TTLs; `set()` kept stale TTLs | `del()` returns actual deletion status & clears TTL; `flushAll()` and `set()` clear `expiry_map` | Accurate key lifecycle & TTL semantics |

---

## Architecture Details

- **Sharded Storage (`include/RedisDatabase.h`, `src/RedisDatabase.cpp`)**:
  - `std::array<Shard, 32>` where each `alignas(64) Shard` prevents false sharing across CPU cores and owns its own `std::mutex`, `kv_store`, `list_store` (`std::deque<std::string>`), `hash_store`, and `expiry_map`.
- **Expiration Engine**:
  - **Lazy path**: Key reads/writes (`GET`, `TYPE`, `DEL`, `EXPIRE`, `RENAME`, list/hash operations) call `isExpiredAndDelete(shard, key)` in O(1) while holding only that key's shard mutex.
  - **Active path**: A background thread in `RedisDatabase` waits on `cleanup_cv` for 5 seconds per cycle (waking immediately on destructor shutdown) and sweeps expired entries per shard via `purgeExpiredLocked(shard)`.
- **Networking & RESP (`src/RedisServer.cpp`, `src/RedisCommandHandler.cpp`)**:
  - Plain POSIX TCP socket server listening on port `6379` by default (configurable via CLI argument), spawning a `std::thread` per client connection.
  - Custom RESP parser supporting both RESP arrays (`*N\r\n$L\r\n...`) and inline whitespace-separated commands.
- **Persistence (`src/main.cpp`, `src/RedisServer.cpp`)**:
  - Loads `dump.my_rdb` at startup if present.
  - Dumps all shards to `dump.my_rdb` every 300 seconds in a background thread and on graceful `SIGINT` (`Ctrl+C`) shutdown.

---

## Repository Structure

```text
├── include/
│   ├── RedisCommandHandler.h
│   ├── RedisDatabase.h
│   └── RedisServer.h
├── src/
│   ├── RedisCommandHandler.cpp
│   ├── RedisDatabase.cpp
│   ├── RedisServer.cpp
│   └── main.cpp
├── img/
│   ├── shardvisual.gif                             # Animated GIF from shardvisual.html
│   └── Screenshot 2026-12-22 at 11.15.06 PM.png    # Thread-scaling chart (1T–32T)
├── benchmark.cpp               # Capacity scaling, tail-latency & bottleneck suite
├── plot_benchmarks.py          # Generates benchmark_results.png (dark-theme log plot)
├── benchmark_results.png       # Baseline vs. optimized throughput chart
├── benchmark_race.html         # Interactive browser race visualization
├── shardvisual.html            # Interactive lock-striping contention diagram
├── test_all.sh                 # End-to-end command test suite using redis-cli
├── Concepts,UseCases&Tests.md  # Design notes and command examples
└── Makefile                    # Build rules for my_redis_server
```

---

## Build & Run

Requires a C++17 compiler (`g++`) with `pthread` support.

```bash
# Build my_redis_server
make

# Build and start on default port 6379
make run

# Or start on a custom port
./my_redis_server 6380
```

Other `Makefile` targets:
```bash
make clean     # Remove build/ and my_redis_server
make rebuild   # Clean and compile from scratch
```

Connect with `redis-cli`:
```bash
redis-cli -p 6379
```

---

## Supported Commands

### Common
| Command | Syntax | Description |
| :--- | :--- | :--- |
| `PING` | `PING` | Health check (`+PONG`) |
| `ECHO` | `ECHO <msg>` | Echoes `<msg>` |
| `FLUSHALL` | `FLUSHALL` | Clears all KV, list, hash, and expiry maps across all 32 shards |

### Key / Value
| Command | Syntax | Description |
| :--- | :--- | :--- |
| `SET` | `SET <key> <value>` | Stores string value and clears any prior TTL |
| `GET` | `GET <key>` | Retrieves string value or `nil` (O(1) lazy TTL check) |
| `KEYS` | `KEYS *` | Sweeps expired keys across shards and lists all active keys |
| `TYPE` | `TYPE <key>` | Returns `string`, `list`, `hash`, or `none` |
| `DEL` / `UNLINK` | `DEL <key>` | Deletes key and its TTL; returns `1` if removed, `0` otherwise |
| `EXPIRE` | `EXPIRE <key> <seconds>` | Sets TTL in seconds |
| `RENAME` | `RENAME <old> <new>` | Atomically renames a key (single-shard or deadlock-free cross-shard) |

### Lists (`std::deque<std::string>`)
| Command | Syntax | Description |
| :--- | :--- | :--- |
| `LPUSH` / `RPUSH` | `LPUSH <key> <v1> [v2 ...]` / `RPUSH` | O(1) per-element push to head / tail |
| `LPOP` / `RPOP` | `LPOP <key>` / `RPOP <key>` | O(1) pop from head / tail |
| `LGET` | `LGET <key>` | Returns all elements in the list |
| `LLEN` | `LLEN <key>` | Returns list length |
| `LINDEX` | `LINDEX <key> <index>` | O(1) indexed read (supports negative indices) |
| `LSET` | `LSET <key> <index> <value>` | O(1) indexed update (supports negative indices) |
| `LREM` | `LREM <key> <count> <value>` | Removes `count` occurrences (`0` = all, `>0` = head-to-tail, `<0` = tail-to-head) |

### Hashes
| Command | Syntax | Description |
| :--- | :--- | :--- |
| `HSET` | `HSET <key> <field> <value>` | Sets a hash field |
| `HGET` | `HGET <key> <field>` | Gets a hash field |
| `HEXISTS` | `HEXISTS <key> <field>` | Checks if field exists (`1` / `0`) |
| `HDEL` | `HDEL <key> <field>` | Deletes a hash field (`1` / `0`) |
| `HGETALL` | `HGETALL <key>` | Returns all field-value pairs |
| `HKEYS` | `HKEYS <key>` | Returns all field names |
| `HVALS` | `HVALS <key>` | Returns all field values |
| `HLEN` | `HLEN <key>` | Returns number of fields |
| `HMSET` | `HMSET <key> <f1> <v1> [f2 v2 ...]` | Sets multiple field-value pairs |

---

## Testing & Benchmarking

### Functional End-to-End Tests
Start `./my_redis_server` in one terminal, then run [test_all.sh](test_all.sh) in another:
```bash
chmod +x test_all.sh
./test_all.sh
```

### Capacity & Bottleneck Benchmark Suite (`benchmark.cpp`)
`benchmark.cpp` runs barrier-synchronized scaling sweeps (`1` → `32` threads across `100% GET`, `80/20` mixed, and `100% SET`) plus real-world bottleneck probes measuring throughput, `avg` / `p50` / `p99` / `max` tail latency, and live RSS memory overhead (`dRSS`):
- Uniform 10K cache-resident vs. 10-key & 1-key viral hot-shard contention
- 500K-key cache-busting & 1KB large payload memory bandwidth probes
- 1-thread & 4-thread 500K dynamic insert floods (unordered_map rehash spikes)
- 8-thread cross-shard `RENAME` storm (`std::scoped_lock` stress test)
- Hot single-list vs. 32-list `LPUSH` scaling
- 200K active TTLs under concurrent `purgeExpired()` and `keys()` scan storms

Compile and run:
```bash
g++ -std=c++17 -O3 -Wall -pthread -Iinclude benchmark.cpp src/RedisDatabase.cpp -o benchmark
./benchmark
```

### Interactive Visualizations
- **Lock-Striping Diagram**: Open [shardvisual.html](shardvisual.html) in a browser (animated preview embedded above via `img/shardvisual.gif`).
- **Optimization Race**: Open [benchmark_race.html](benchmark_race.html) in a browser to animate the baseline vs. optimized race and single-lock vs. 32-shard contention.
- **Regenerate Chart**: Run `python3 plot_benchmarks.py` (requires `matplotlib` and `numpy`) to regenerate `benchmark_results.png`.
