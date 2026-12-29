# EdgeProxy

A high-concurrency, asynchronous reverse-proxy and edge-caching server built from scratch in **Java 27** and **Netty**. Designed to prevent thundering herd (cache stampede) failures with **Singleflight request coalescing**, off-heap `ByteBuf` caching via **Caffeine**, and zero-leak memory management.

---

## Key Features

- **Non-Blocking Event-Driven I/O**: Built on Netty NIO event loops to handle high concurrency without thread-per-request overhead.
- **Request Coalescing (Singleflight)**: Uses a `ConcurrentHashMap` to collapse concurrent cold-cache misses for the same URI into a single upstream origin request.
- **Off-Heap Caching & Eviction Safety**: Stores response payloads in off-heap Netty `ByteBuf`s backed by Caffeine (LRU/TTL). A custom `RemovalListener` explicitly releases buffers on eviction to prevent native memory leaks.
- **Lock-Free Observability**: Exposes a real-time JSON `/__metrics` endpoint powered by `LongAdder` counters (zero lock contention under heavy read/write load).
- **Zero-Dependency Live Dashboard**: Includes a standalone `test/dashboard.html` that polls `/__metrics` every second with a live throughput (RPS) sparkline and traffic breakdown.

---

## Verified Local Benchmarks

Benchmarked locally on Windows (Java 27) against a Node.js mock origin with artificial latency using `autocannon` (`-c 100`) and Netty's strictest leak detector (`-Dio.netty.leakDetection.level=PARANOID`).

| Metric | Result |
| :--- | :--- |
| **Total Requests Processed** | 32,250 |
| **Cache Hits (Off-Heap)** | 31,500 |
| **Coalesced Hits (Singleflight)** | 148 |
| **Origin Misses** | 602 |
| **Origin Errors** | 0 |
| **Overall Cache Hit Ratio** | **98.13%** |
| **Off-Heap Memory Leaks (`PARANOID`)** | **0 leaks detected** |

*Note: On a dedicated 50-way cold-start burst followed by 5,000 concurrent cached requests to `/viral-asset`, EdgeProxy hit the origin **exactly once** (1 miss, 49 coalesced hits, 5,000 cache hits, 99.98% hit ratio).*

---

## Architecture Overview

```text
Client Requests (Port 8080)
          │
          ▼
   CdnCacheHandler
          │
          ├──► [HIT]  Serve directly from Caffeine off-heap ByteBuf cache
          │
          └──► [MISS] Request Coalescer (ConcurrentHashMap)
                        │
                        ├──► [First Caller]  Fetch from Origin (Port 9090)
                        │                    Cache response & fan out to waiters
                        │
                        └──► [Waiters]       Coalesce onto in-flight request
                                             (increments coalescedHits)
```

---

## Prerequisites

- **Java 17+**
- **Maven 3.8+**
- **Node.js** (and `pnpm` or `npx`) for running the mock origin and load tests

---

## Quick Start & Reproducing Benchmarks

### 1. Start the Mock Origin Server (Terminal 1)
```powershell
node test/origin.js
```
Listens on `http://localhost:9090` with simulated origin latency.

### 2. Start EdgeProxy with `PARANOID` Leak Detection (Terminal 2)
```powershell
mvn compile exec:java "-Dexec.mainClass=com.cdn.EdgeProxyApplication" "-Dio.netty.leakDetection.level=PARANOID"
```
Listens on `http://localhost:8080` and forwards cache misses to `localhost:9090`.

### 3. Open the Live Dashboard (Optional)
Open `test/dashboard.html` directly in any browser while EdgeProxy is running. It polls `http://localhost:8080/__metrics` every second.

### 4. Run Load & Coalescing Tests (Terminal 3)

**Test Request Coalescing (50 concurrent cold requests):**
```powershell
node -e "Promise.all(Array.from({length: 50}, () => fetch('http://localhost:8080/viral-asset'))).then(() => console.log('Done'))"
```
*Expected:* Mock origin logs **only 1** request for `/viral-asset`.

**Run High-Concurrency Cache Hit Burst:**
```powershell
pnpm dlx autocannon http://localhost:8080/viral-asset -c 100 -a 5000
```
*(Or use `npx autocannon` if using npm.)*

**Force Cache Churn / Eviction Leak Test:**
```powershell
node -e "Promise.all(Array.from({length: 300}, (_, i) => fetch('http://localhost:8080/leak-test-' + i))).then(() => console.log('Sent 300 unique requests'))"
```

**Inspect Metrics & Verify Zero Leaks:**
```powershell
curl.exe http://localhost:8080/__metrics
```
Check Terminal 2—no `LEAK: ByteBuf.release() was not called` errors should appear.

---

## Observability Endpoint

`GET /__metrics` returns live JSON metrics:

```json
{
  "cacheHits": 5000,
  "cacheMisses": 301,
  "coalescedHits": 49,
  "originErrors": 0,
  "totalRequests": 5350,
  "cacheHitRatioPercent": 94.37,
  "cacheSize": 301
}
```