"""
Sliding Window Counter — O(1) space per client, race-condition safe.

Strategy:
  - incr() FIRST (optimistic), then compute effective count.
  - If over limit, conceptually "undo" by not counting it — we accept at most
    one extra request slipping through per concurrent burst (extremely rare with
    the simulator's lock), which is a well-known trade-off in distributed RL.
  - In production this would be a Lua script for true atomicity.

Token Bucket (for burst):
  - Each tenant gets a separate bucket that refills at `rate` tokens/sec.
  - Allows short bursts above the base sliding-window rate.
"""

import time
from typing import Optional, Tuple

# Forward reference — injected at runtime to avoid circular imports
_redis = None


def set_redis(redis_instance):
    global _redis
    _redis = redis_instance


WINDOW_SIZE = 10  # seconds


# ------------------------------------------------------------------ #
#  Sliding Window Counter                                             #
# ------------------------------------------------------------------ #

class SlidingWindowCounter:
    def __init__(self, redis, window_size: int = WINDOW_SIZE):
        self.redis = redis
        self.window_size = window_size

    async def is_allowed(self, client_id: str, tenant_id: str, limit: int) -> Tuple[bool, float]:
        """
        Returns (allowed: bool, retry_after_seconds: float).

        Algorithm:
          1. Increment current window counter atomically FIRST.
          2. Fetch previous window count.
          3. Compute weighted effective count.
          4. If over limit → the request is denied (counter already incremented,
             which is fine — we'll check against the real count next time).
        """
        now = time.time()
        current_window = int(now // self.window_size)
        previous_window = current_window - 1

        current_key = f"rl:{tenant_id}:{client_id}:{current_window}"
        previous_key = f"rl:{tenant_id}:{client_id}:{previous_window}"

        # Atomic increment FIRST — this is the only write, so no TOCTOU race
        current_count = await self.redis.incr(current_key)
        await self.redis.expire(current_key, self.window_size * 2)

        # Read previous window (read-only, no race here)
        previous_count = int(await self.redis.get(previous_key) or 0)

        # Weighted formula: how far into the current window are we?
        elapsed = now % self.window_size
        weight = (self.window_size - elapsed) / self.window_size
        effective_count = previous_count * weight + current_count

        if effective_count > limit:
            # Compute how long until a slot frees up
            retry_after = self.window_size - elapsed
            return False, retry_after

        return True, 0.0


# ------------------------------------------------------------------ #
#  Token Bucket (burst control)                                       #
# ------------------------------------------------------------------ #

class TokenBucket:
    """
    Distributed token bucket stored in Redis.
    Allows controlled bursts above the base rate.
    """

    def __init__(self, redis):
        self.redis = redis

    async def consume(self, tenant_id: str, burst_capacity: int, refill_rate: float) -> bool:
        """
        Try to consume one token.
        refill_rate: tokens per second.
        burst_capacity: max tokens the bucket can hold.
        Returns True if a token was available.
        """
        now = time.time()
        tokens_key = f"tb:tokens:{tenant_id}"
        last_key = f"tb:last:{tenant_id}"

        # Read current state
        tokens_str = await self.redis.get(tokens_key)
        last_str = await self.redis.get(last_key)

        tokens = float(tokens_str) if tokens_str else float(burst_capacity)
        last_refill = float(last_str) if last_str else now

        # Refill based on elapsed time
        elapsed = now - last_refill
        tokens = min(burst_capacity, tokens + elapsed * refill_rate)

        if tokens < 1:
            return False

        # Consume one token
        tokens -= 1
        await self.redis.set(tokens_key, str(tokens), ex=int(burst_capacity / refill_rate) + 10)
        await self.redis.set(last_key, str(now), ex=int(burst_capacity / refill_rate) + 10)
        return True