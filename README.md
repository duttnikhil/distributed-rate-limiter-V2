# Distributed Rate Limiter — Architecture & Design Notes

## Quick Start

```bash
pip install -r requirements.txt
uvicorn main:app --reload
```

Run tests:
```bash
python tests/test_all.py
```

Run benchmark:
```bash
python benchmark.py
```

---

## Algorithm Choices & Trade-offs

### 1. Sliding Window Counter

**Why not Fixed Window?**
Fixed window resets at every interval boundary, allowing up to 2× the rate limit in a worst case burst (last second of window N + first second of window N+1). Sliding window avoids this.

**Why not a true sliding window (log per request)?**
A true sliding window stores every request timestamp — O(n) space and O(log n) lookup. For millions of clients this is prohibitive.

**The Hybrid Approach (this implementation):**
We store only *two counters per client* — current window and previous window — and compute a weighted estimate:

```
effective_count = previous_count × (1 − elapsed/window) + current_count
```

This gives O(1) space per client and is precise within a few percent. It's the same algorithm used by Cloudflare and Nginx.

**Race Condition Strategy:**
We call `INCR` *first* before checking the count. This means:
- No TOCTOU race: the write is atomic.
- Worst case: one extra request slips through when two concurrent requests both increment from `limit-1` to `limit` simultaneously.
- In production: this would be a Lua script for true atomicity (`EVAL`).

**Clock Skew:**
Window keys are based on `int(time() // window_size)`. Nodes with up to `window_size/2` clock skew will still operate on the same key. For tighter guarantees, use NTP or a Redis-based clock source.

### 2. Priority Queue (Binary Min-Heap)

**Implementation:** Custom dynamic array-backed min-heap (not `heapq`).

**FIFO for equal priority:** A monotonic sequence counter is used as the tiebreaker in `HeapItem`, ensuring requests with identical priority are dequeued in insertion order.

**`decrease_key`:** Enables the aging mechanism — we can boost any item's priority in O(log n) without removing and re-inserting it.

**Aging (Priority Inversion Prevention):**
A background `asyncio` task runs every second and promotes NORMAL-priority items that have waited more than 5 seconds to HIGH priority. This prevents starvation of low-priority tenants under sustained load.

### 3. Token Bucket (Burst Control)

The sliding window enforces a *smooth* rate. The token bucket layer allows *controlled bursts* — e.g., a tenant configured for 100 req/s can spike to 200 req/s for a short period if their bucket is full. This maps to real-world API behavior (AWS, GCP all use this hybrid approach).

---

## Concurrency Control

All heap operations are wrapped in `asyncio.Lock()` to prevent concurrent `heappush`/`heappop` corrupting the array structure. The Redis simulator has its own internal lock for atomic key operations.

---

## Fault Tolerance (Redis Failure)

In production, a Redis failure strategy would be:

1. **Circuit Breaker:** Track Redis error rate. If >5% of requests fail, open the circuit.
2. **Fallback:** Fall back to in-process per-node rate limiting (less precise but keeps the service running).
3. **Write-ahead log:** Buffer increments locally and flush when Redis recovers.
4. **Read replicas:** Use Redis Sentinel or Cluster for HA; writes go to primary, reads can use replicas.

---

## Scaling to Millions of Tenants

| Challenge | Strategy |
|---|---|
| Hot keys (popular tenants) | Shard by tenant: `rl:{shard}:{tenant}:{client}:{window}` |
| Memory per client | Two integers per client window = ~100 bytes; 1M clients = ~200MB |
| Redis throughput | Redis pipeline for batch increments; Lua scripts for atomicity |
| Queue fairness | Weighted Fair Queuing per tenant in the heap |
| Cross-region | Regional Redis clusters with eventual consistency; accept slight over-counting across regions |

---

## API

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/v1/rate-limit/check` | Check & queue a request |
| `GET` | `/v1/queue/status` | Queue depth, breakdown, oldest wait |
| `PUT` | `/v1/tenant/config` | Update limits dynamically |
| `POST` | `/v1/queue/process` | Dequeue next item (worker endpoint) |
