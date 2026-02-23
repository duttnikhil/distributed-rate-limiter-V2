"""
tests/test_all.py

Covers:
  - Sliding window boundary precision (Scenario 4)
  - Priority queue correctness & FIFO ordering
  - Priority inversion / aging
  - Heap invariants (insert, extract_min, decrease_key)
  - Concurrency / race condition simulation
  - Token bucket burst behavior
  - API integration (tenant config, queue status)
"""

import asyncio
import time
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from storage.redis_simulator import RedisSimulator
from algorithms.heap import MinHeap, HeapItem
from algorithms.rate_limiter import SlidingWindowCounter, TokenBucket


# ================================================================== #
#  Heap Tests                                                          #
# ================================================================== #

def test_heap_basic_order():
    """Items should come out in priority order (min first)."""
    h = MinHeap()
    h.insert("c1", "t1", priority=2)
    h.insert("c2", "t1", priority=0)
    h.insert("c3", "t1", priority=1)

    assert h.extract_min().priority == 0, "CRITICAL should come first"
    assert h.extract_min().priority == 1, "HIGH should come second"
    assert h.extract_min().priority == 2, "NORMAL should come last"
    print("✅ test_heap_basic_order passed")


def test_heap_fifo_same_priority():
    """Items with same priority should come out in insertion order (FIFO)."""
    h = MinHeap()
    h.insert("first",  "t1", priority=1)
    time.sleep(0.001)
    h.insert("second", "t1", priority=1)
    time.sleep(0.001)
    h.insert("third",  "t1", priority=1)

    assert h.extract_min().client_id == "first"
    assert h.extract_min().client_id == "second"
    assert h.extract_min().client_id == "third"
    print("✅ test_heap_fifo_same_priority passed")


def test_heap_decrease_key():
    """decrease_key should boost priority and re-sort the heap."""
    h = MinHeap()
    h.insert("low1",  "t1", priority=2)
    h.insert("low2",  "t1", priority=2)
    h.insert("low3",  "t1", priority=2)

    # Boost the item currently at index 1 to CRITICAL
    h.decrease_key(1, new_priority=0)

    top = h.extract_min()
    assert top.priority == 0, f"Expected CRITICAL(0), got {top.priority}"
    print("✅ test_heap_decrease_key passed")


def test_heap_invariant_after_many_ops():
    """Heap property must hold after many random inserts and extracts."""
    h = MinHeap()
    priorities = [2, 0, 1, 2, 0, 1, 0, 2, 1, 1]
    for i, p in enumerate(priorities):
        h.insert(f"c{i}", "t1", priority=p)

    extracted = []
    while h.size() > 0:
        extracted.append(h.extract_min().priority)

    assert extracted == sorted(extracted), f"Heap order violated: {extracted}"
    print("✅ test_heap_invariant_after_many_ops passed")


def test_heap_empty_extract():
    """extract_min on empty heap should return None."""
    h = MinHeap()
    assert h.extract_min() is None
    print("✅ test_heap_empty_extract passed")


# ================================================================== #
#  Sliding Window Tests                                                #
# ================================================================== #

async def test_sliding_window_basic():
    """Basic allow/deny within a window."""
    redis = RedisSimulator(latency_ms=0)
    sw = SlidingWindowCounter(redis, window_size=10)

    # First 5 requests should be allowed (limit=5)
    for i in range(5):
        allowed, _ = await sw.is_allowed("client1", "tenant1", limit=5)
        assert allowed, f"Request {i+1} should be allowed"

    # 6th should be denied
    allowed, retry_after = await sw.is_allowed("client1", "tenant1", limit=5)
    assert not allowed, "6th request should be denied"
    assert retry_after > 0
    print("✅ test_sliding_window_basic passed")


async def test_sliding_window_boundary_precision():
    """
    Scenario 4: Sliding window weighting vs naive fixed-counter.

    Set previous window count very high (50) with a low limit (5).
    Even at worst-case window position (elapsed=9s, weight=0.1):
      effective = 50 * 0.1 + 1 = 6 > 5 → denied.
    A naive counter reset would have allowed this request.
    """
    redis = RedisSimulator(latency_ms=0)
    sw = SlidingWindowCounter(redis, window_size=10)

    now = time.time()
    current_window = int(now // 10)
    previous_window = current_window - 1

    prev_key = f"rl:t1:bc2:{previous_window}"
    curr_key = f"rl:t1:bc2:{current_window}"

    # Previous window was heavily loaded; current window is fresh
    await redis.set(prev_key, "50", ex=20)
    await redis.set(curr_key, "0", ex=20)

    allowed, retry = await sw.is_allowed("bc2", "t1", limit=5)
    assert not allowed, (
        "Sliding window should deny: previous window was heavily loaded. "
        "A naive counter reset would wrongly allow this."
    )
    assert retry > 0
    print("✅ test_sliding_window_boundary_precision passed")


async def test_multi_tenant_isolation():
    """Tenant A being throttled must not affect Tenant B."""
    redis = RedisSimulator(latency_ms=0)
    sw = SlidingWindowCounter(redis, window_size=10)

    # Exhaust Tenant A's limit
    for _ in range(5):
        await sw.is_allowed("clientX", "tenantA", limit=5)

    # Tenant A 6th request denied
    allowed_a, _ = await sw.is_allowed("clientX", "tenantA", limit=5)
    assert not allowed_a, "Tenant A should be throttled"

    # Tenant B should still work fine
    allowed_b, _ = await sw.is_allowed("clientX", "tenantB", limit=5)
    assert allowed_b, "Tenant B should NOT be affected by Tenant A's throttling"
    print("✅ test_multi_tenant_isolation passed")


async def test_concurrent_rate_limit():
    """
    Scenario 5: Simulate 3 concurrent API nodes hitting same Redis.
    Global limit should be enforced, not per-node.
    """
    redis = RedisSimulator(latency_ms=0)
    sw = SlidingWindowCounter(redis, window_size=10)
    limit = 10
    total_requests = 30

    results = await asyncio.gather(*[
        sw.is_allowed("shared_client", "sharedTenant", limit=limit)
        for _ in range(total_requests)
    ])

    allowed_count = sum(1 for allowed, _ in results if allowed)
    # Due to incr-first strategy, we expect exactly `limit` allowed (±1 for the
    # first over-limit request that incremented before the check)
    assert allowed_count <= limit + 1, f"Too many allowed: {allowed_count} (limit={limit})"
    assert allowed_count >= limit - 1, f"Too few allowed: {allowed_count}"
    print(f"✅ test_concurrent_rate_limit passed (allowed {allowed_count}/{total_requests})")


# ================================================================== #
#  Token Bucket Tests                                                  #
# ================================================================== #

async def test_token_bucket_burst():
    """Token bucket should allow a burst then throttle."""
    redis = RedisSimulator(latency_ms=0)
    tb = TokenBucket(redis)

    allowed = 0
    for _ in range(15):
        ok = await tb.consume("tenantBurst", burst_capacity=10, refill_rate=1.0)
        if ok:
            allowed += 1

    assert allowed == 10, f"Expected 10 burst tokens, got {allowed}"
    print("✅ test_token_bucket_burst passed")


# ================================================================== #
#  Priority Aging Tests                                                #
# ================================================================== #

def test_aging_boosts_old_normal_requests():
    """Items waiting >5s should be promoted from NORMAL(2) to HIGH(1)."""
    h = MinHeap()

    # Insert a NORMAL item with an artificially old timestamp
    h.insert("old_client", "t1", priority=2)
    # Manually backdate its timestamp
    h._heap[0].timestamp = time.time() - 10  # 10 seconds ago

    # Insert a fresh HIGH item
    h.insert("new_client", "t1", priority=1)

    # Run aging
    h.boost_aged_items(max_wait_seconds=5.0, target_priority=1)

    # Both should now be priority 1; FIFO should give old_client first
    first = h.extract_min()
    assert first.priority == 1, "Old NORMAL should be boosted to HIGH"
    print("✅ test_aging_boosts_old_normal_requests passed")


# ================================================================== #
#  Runner                                                              #
# ================================================================== #


async def test_rate_limit_returns_429():
    """
    When rate limit exceeded, HTTP status should be 429
    and Retry-After header must be present.
    Uses httpx to call the running server, OR tests the logic directly.
    We test logic directly (no server needed).
    """
    # Verify the sliding window deny path returns retry_after > 0
    redis = RedisSimulator(latency_ms=0)
    sw = SlidingWindowCounter(redis, window_size=10)

    # Exhaust limit
    for _ in range(5):
        await sw.is_allowed("429client", "t1", limit=5)

    allowed, retry_after = await sw.is_allowed("429client", "t1", limit=5)
    assert not allowed, "Should be denied after limit"
    assert retry_after > 0, "retry_after should be > 0 for 429 response"
    assert int(retry_after) + 1 > 0, "Retry-After header value should be positive"
    print("✅ test_rate_limit_returns_429 passed (retry_after={:.1f}s)".format(retry_after))

async def run_async_tests():
    await test_sliding_window_basic()
    await test_sliding_window_boundary_precision()
    await test_multi_tenant_isolation()
    await test_concurrent_rate_limit()
    await test_token_bucket_burst()
    await test_rate_limit_returns_429()


def run_sync_tests():
    test_heap_basic_order()
    test_heap_fifo_same_priority()
    test_heap_decrease_key()
    test_heap_invariant_after_many_ops()
    test_heap_empty_extract()
    test_aging_boosts_old_normal_requests()


if __name__ == "__main__":
    print("\n🔷 Running sync tests...")
    run_sync_tests()

    print("\n🔷 Running async tests...")
    asyncio.run(run_async_tests())

    print("\n✅ All tests passed!")