# Minidis

A Redis-compatible in-memory data store written from scratch in pure **Java 21+** (zero runtime dependencies), built to test a simple systems question:

> *Redis uses a single-threaded `epoll` event loop to avoid locks and scale to thousands of connections—at the cost of capping command execution at one CPU core. Can **pin-free Java Virtual Threads** + **striped read-write locking** preserve C10K persistent-connection scalability while scaling command execution across all CPU cores in a single process?*

Connects directly with `redis-cli`, `Jedis`, and `redis-benchmark` over raw **RESP2** TCP sockets, and bundles an embedded minimal web console + live concurrency benchmark runner.

---

## Measured Results (Real Keep-Alive TCP Connections)

Most naive benchmarks close client sockets immediately after a burst, hiding thread-pool starvation. Production Redis clients (`JedisPool`, `Lettuce`, `go-redis`) hold **persistent keep-alive connections** open simultaneously.

Measured on **Intel Core i5-8350U (4 cores / 8 threads, JDK 23.0.1)** — **64 keep-alive TCP clients**, **500 ops/client**, **pipeline depth 16**, running the exact same RESP2 parser and storage engine across three pluggable concurrency engines:

| Workload | Virtual Threads | Single-Thread NIO Event Loop | Platform Pool (16 OS threads) | VT vs NIO |
|---|---:|---:|---:|---:|
| **`MIXED` (80% GET / 20% SET)** | **216,526 ops/s** *(P50 203 µs, 0 starved)* | 149,765 ops/s *(P50 432 µs)* | 7,677 ops/s *(48/64 clients starved)* | **+45%** |
| **`ZSET` (Sorted Sets)** | **156,979 ops/s** *(P50 210 µs, 0 starved)* | 106,357 ops/s *(P50 576 µs)* | 7,512 ops/s *(48/64 clients starved)* | **+48%** |
| **`GET` (Lock-Free Reads)** | **164,317 ops/s** *(P50 147 µs, 0 starved)* | 121,455 ops/s *(P50 486 µs)* | 7,623 ops/s *(48/64 clients starved)* | **+35%** |
| **`INCR` (Atomic Counters)** | **218,183 ops/s** *(P50 103 µs, 0 starved)* | 178,723 ops/s *(P50 347 µs)* | 7,636 ops/s *(48/64 clients starved)* | **+22%** |
| **`SET` (512-Stripe Writes)** | **135,019 ops/s** *(P50 72 µs, 0 starved)* | 111,448 ops/s *(P50 541 µs)* | 7,616 ops/s *(48/64 clients starved)* | **+21%** |

**Takeaway:**
- **Platform Thread Pool** collapses once persistent connections exceed pool size (75% of clients time out).
- **Single-Thread NIO Event Loop** (Redis's concurrency model on the JVM) serves all 64 persistent connections cleanly with 0 errors, but saturates 1 CPU core.
- **Pin-Free Virtual Threads** serves all 64 persistent connections with 0 errors **and** scales across all CPU cores (**+21% to +48% higher throughput**, **2.1×–7.5× lower median latency** vs NIO) with straightforward blocking I/O code.

*(Honest tradeoff: native C Redis still wins on single-client micro-latency, memory density via `sds`/`listpack`, and predictable P99.9 without JVM GC. See below to run head-to-head against `redis:7-alpine` on your machine.)*

---

## Architecture

```mermaid
flowchart LR
    C["Clients (redis-cli, Jedis, Web Console)"] -->|RESP2 TCP :6380| T["TcpServer (Virtual Threads / NIO / Pool)"]
    C -->|HTTP :8080| H["LiveStudioServer (JDK HttpServer)"]
    T --> P["Incremental RespParser"]
    H --> R
    P --> R["CommandRegistry + ClientSession (MULTI/EXEC)"]
    R -->|Lock-Free GET| S["StorageEngine (CHM + 512 RWLock Stripes + expiryIndex)"]
    R -->|Monotonic Tokens| L["Dual-Mode Lock & Fenced Lease Managers"]
    S --> E["RespEncoder -> FastOutputBuffer"]
    L --> E
    E -->|Batched TCP Flush| C
```

### Engineering Highlights
- **Zero Carrier-Thread Pinning** *(verified with `-Djdk.tracePinnedThreads=full`)*:
  - Replaced synchronized `BufferedOutputStream` with a per-connection, unsynchronized [`FastOutputBuffer`](src/main/java/com/you/minidis/protocol/FastOutputBuffer.java) (safe because one virtual thread exclusively owns each socket) and pre-encoded static replies (`+OK`, `+PONG`, `$-1`, `:0`, `:1`).
  - Replaced `ConcurrentHashMap.compute()` (which locks hash bins via `synchronized`) with **lock-free reads** on immutable String entries and a 512-stripe [`StripedLockTable`](src/main/java/com/you/minidis/store/StripedLockTable.java) backed by `ReentrantReadWriteLock`.
- **Deadlock-Free Multi-Key Operations**: `RENAME` / `RENAMENX` acquire lock stripes in deterministic ascending index order (`min(s1, s2)` → `max(s1, s2)`).
- **Low-Allocation RESP2 Wire Layer**: Direct socket reads into `ByteBuffer.array()`, split-packet-safe incremental parsing, allocation-free ASCII integer header parsing, quoted inline tokenization, and single-flush pipelining per read batch.
- **Dual-Dictionary Expiration**: Dedicated `expiryIndex` mirrors Redis's `expires` table—lazy deletion on read plus an adaptive 100ms background sweep bounded to a 2ms CPU budget. Time is injected via [`Clock`](src/main/java/com/you/minidis/store/Clock.java) for deterministic, zero-sleep tests.
- **Contention-Free Telemetry**: Uses `LongAdder` counters (avoiding `AtomicLong` false sharing across cores) and a zero-allocation microsecond histogram for P50/P95/P99.
- **Native Fenced Leases**: Alongside standard TTL locks (`LOCK.*`), supports monotonic 64-bit fencing tokens (`LEASE.*` + `RESOURCE.WRITE`) to reject stale writes from GC-paused workers.

---

## Supported Commands (92+ Commands)

| Category | Commands |
|---|---|
| **Strings** | `SET` (`NX\|XX\|GET\|EX\|PX\|EXAT\|PXAT\|KEEPTTL`), `GET`, `GETDEL`, `GETSET`, `SETNX`, `SETEX`, `PSETEX`, `MGET`, `MSET`, `APPEND`, `STRLEN`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `INCRBYFLOAT` |
| **Keys & TTL** | `DEL`, `UNLINK`, `EXISTS`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` (`NX\|XX\|GT\|LT`), `PERSIST`, `TTL`, `PTTL`, `TYPE`, `KEYS` (glob), `SCAN`, `RENAME`, `RENAMENX`, `RANDOMKEY` |
| **Lists** | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LINDEX`, `LSET` |
| **Hashes** | `HSET`, `HMSET`, `HGET`, `HMGET`, `HDEL`, `HEXISTS`, `HGETALL`, `HKEYS`, `HVALS`, `HLEN`, `HINCRBY` |
| **Sets** | `SADD`, `SREM`, `SISMEMBER`, `SMEMBERS`, `SCARD`, `SPOP`, `SINTER`, `SUNION`, `SDIFF` |
| **Sorted Sets** | `ZADD` (`NX\|XX\|GT\|LT\|CH`), `ZREM`, `ZSCORE`, `ZRANK`, `ZREVRANK`, `ZRANGE`, `ZREVRANGE` (`REV`, `WITHSCORES`), `ZCARD`, `ZINCRBY` |
| **Transactions** | `MULTI`, `EXEC`, `DISCARD` |
| **Server** | `PING`, `ECHO`, `QUIT`, `SELECT`, `HELLO`, `CLIENT`, `COMMAND`, `CONFIG GET`, `TIME`, `INFO`, `DBSIZE`, `FLUSHDB`, `FLUSHALL` |
| **Coordination** | `LOCK.ACQUIRE`, `LOCK.RENEW`, `LOCK.RELEASE`, `LOCK.STATUS`, `LEASE.ACQUIRE`, `LEASE.RENEW`, `LEASE.RELEASE`, `LEASE.STATUS`, `RESOURCE.WRITE`, `RESOURCE.READ`, `RESOURCE.INFO` |

---

## Quick Start

Requires **JDK 21+** and **Maven 3.9+**.

```bash
# Run all 61 unit + Jedis integration tests
mvn clean test

# Package self-contained runnable JAR (0 runtime dependencies)
mvn package

# Start RESP2 TCP (:6380) + Minimal Web Console (:8080)
java -jar target/minidis-1.0-SNAPSHOT.jar
```

Connect via `redis-cli -p 6380` or open `http://localhost:8080`.

Switch concurrency engines with `--mode virtual-threads | nio-event-loop | platform-pool` (or env `MINIDIS_MODE`).

---

## Running Benchmarks

```bash
# 3-way local engine comparison (Virtual Threads vs NIO Event Loop vs Platform Pool)
java -cp target/minidis-1.0-SNAPSHOT.jar com.you.minidis.benchmark.BenchmarkClient --compare-engines 64 1500 16

# Head-to-head against real Redis 7 (in-memory, persistence disabled)
docker compose up -d
./scripts/benchmark-vs-redis.sh        # Linux / macOS
.\scripts\benchmark-vs-redis.ps1       # Windows PowerShell
```

---

## Deploying on Render

The repository includes [`Dockerfile`](Dockerfile) and [`render.yaml`](render.yaml) tuned for Render's 512 MB free tier (`-XX:MaxRAMPercentage=60.0 -Xss256k`, automatic `$PORT` binding, `/api/health` check):

1. Push this repository to GitHub.
2. In Render Dashboard: **New +** → **Blueprint** → select the repository.
3. Render builds the multi-stage JDK 21 Docker image and serves the live Console and Benchmark UI over HTTPS.
