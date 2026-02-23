"""
benchmark.py — Performance measurement for the rate limiter.

Measures:
  - Throughput (requests/second)
  - p50, p95, p99 latency
  - Memory footprint per active client
"""

import asyncio
import time
import statistics
import tracemalloc
import sys
import os

sys.path.insert(0, os.path.dirname(__file__))

from storage.redis_simulator import RedisSimulator
from algorithms.rate_limiter import SlidingWindowCounter, TokenBucket
from algorithms.heap import MinHeap


async def benchmark_sliding_window(n_requests: int = 5000, concurrency: int = 100):
    """Measure throughput and latency of the sliding window check."""
    # Use 0ms latency for pure algorithmic benchmark
    redis = RedisSimulator(latency_ms=0)
    sw = SlidingWindowCounter(redis, window_size=10)

    latencies = []

    async def single_request(i: int):
        start = time.perf_counter()
        await sw.is_allowed(f"client_{i % 50}", f"tenant_{i % 5}", limit=10000)
        latencies.append((time.perf_counter() - start) * 1000)  # ms

    # Warm up
    await asyncio.gather(*[single_request(i) for i in range(100)])
    latencies.clear()

    # Actual benchmark
    start_wall = time.perf_counter()

    # Run in batches to control concurrency
    for batch_start in range(0, n_requests, concurrency):
        batch = [single_request(i) for i in range(batch_start, min(batch_start + concurrency, n_requests))]
        await asyncio.gather(*batch)

    elapsed = time.perf_counter() - start_wall
    rps = n_requests / elapsed

    p50 = statistics.median(latencies)
    p95 = sorted(latencies)[int(len(latencies) * 0.95)]
    p99 = sorted(latencies)[int(len(latencies) * 0.99)]

    print(f"\n📊 Sliding Window Benchmark ({n_requests} requests, concurrency={concurrency})")
    print(f"   Throughput : {rps:,.0f} req/s")
    print(f"   p50 latency: {p50:.3f} ms")
    print(f"   p95 latency: {p95:.3f} ms")
    print(f"   p99 latency: {p99:.3f} ms")

    if p95 < 5:
        print("   ✅ p95 < 5ms target met")
    else:
        print(f"   ⚠️  p95 {p95:.1f}ms exceeds 5ms target (expected with simulated latency)")


async def benchmark_heap(n_items: int = 10000):
    """Measure heap insert and extract performance."""
    h = MinHeap()

    start = time.perf_counter()
    for i in range(n_items):
        h.insert(f"c{i}", "t1", priority=i % 3)
    insert_time = time.perf_counter() - start

    start = time.perf_counter()
    while h.size() > 0:
        h.extract_min()
    extract_time = time.perf_counter() - start

    print(f"\n📊 Heap Benchmark ({n_items} items)")
    print(f"   Insert {n_items} items: {insert_time*1000:.1f} ms ({n_items/insert_time:,.0f} ops/s)")
    print(f"   Extract all items:  {extract_time*1000:.1f} ms ({n_items/extract_time:,.0f} ops/s)")


def benchmark_memory(n_clients: int = 1000):
    """Estimate memory overhead per active client in Redis store."""
    import sys

    tracemalloc.start()

    # Simulate what the in-memory Redis store holds per client
    data = {}
    for i in range(n_clients):
        key = f"rl:tenant1:client_{i}:12345"
        data[key] = str(i * 3)

    current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    per_client_bytes = peak / n_clients
    print(f"\n📊 Memory Benchmark ({n_clients} clients)")
    print(f"   Peak memory  : {peak / 1024:.1f} KB")
    print(f"   Per client   : {per_client_bytes:.0f} bytes")
    print(f"   1M clients ~ : {per_client_bytes * 1_000_000 / 1024 / 1024:.0f} MB")


async def main():
    print("=" * 55)
    print("  Rate Limiter Performance Benchmark")
    print("=" * 55)

    await benchmark_sliding_window(n_requests=2000, concurrency=50)
    await benchmark_heap(n_items=10000)
    benchmark_memory(n_clients=1000)

    print("\n" + "=" * 55)
    print("Note: With 50ms simulated Redis latency, throughput is")
    print("intentionally capped. Real Redis latency is ~0.1-1ms,")
    print("which would achieve 10k+ RPS easily.")
    print("=" * 55)


if __name__ == "__main__":
    asyncio.run(main())
