"""
main.py — Distributed Rate Limiter with Priority Queue
Senior Backend Engineer Challenge

Endpoints:
  POST /v1/rate-limit/check      — Check & queue requests
  GET  /v1/queue/status          — Queue depth & health per tenant
  PUT  /v1/tenant/config         — Dynamically update tenant limits
  POST /v1/queue/process         — Manually process next item (demo/testing)
  GET  /v1/processed/log         — View auto-worker processed log
"""

import asyncio
import time
from contextlib import asynccontextmanager
from typing import Optional, Dict

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from storage.redis_simulator import RedisSimulator
from algorithms.rate_limiter import SlidingWindowCounter, TokenBucket
from algorithms.heap import MinHeap

# ------------------------------------------------------------------ #
#  Shared State                                                        #
# ------------------------------------------------------------------ #

redis = RedisSimulator(latency_ms=50)
sliding_window = SlidingWindowCounter(redis)
token_bucket = TokenBucket(redis)
priority_queue = MinHeap()
queue_lock: asyncio.Lock = None       # initialized in lifespan
worker_running: bool = False

# Processed requests log (last 100)
processed_log = []

# Default tenant configs
tenant_configs: Dict[str, dict] = {
    "tenantA": {"limit": 100, "burst_capacity": 200, "burst_rate": 20.0},
    "tenantB": {"limit": 20,  "burst_capacity": 40,  "burst_rate": 5.0},
    "tenantC": {"limit": 50,  "burst_capacity": 100, "burst_rate": 10.0},
}

PRIORITY_NORMAL   = 2
PRIORITY_HIGH     = 1
PRIORITY_CRITICAL = 0

PRIORITY_NAMES = {
    PRIORITY_CRITICAL: "CRITICAL",
    PRIORITY_HIGH:     "HIGH",
    PRIORITY_NORMAL:   "NORMAL",
}


# ------------------------------------------------------------------ #
#  Background Tasks                                                    #
# ------------------------------------------------------------------ #

async def aging_task():
    """Every second: promote NORMAL requests waiting >5s to HIGH."""
    while True:
        await asyncio.sleep(1)
        async with queue_lock:
            priority_queue.boost_aged_items(
                max_wait_seconds=5.0,
                target_priority=PRIORITY_HIGH
            )


async def auto_worker_task():
    """
    Automatic queue worker — runs every 0.1 seconds.
    Picks highest-priority queued request, re-checks rate limit,
    processes if allowed, otherwise puts back in queue.
    """
    global worker_running
    worker_running = True
    while True:
        await asyncio.sleep(0.1)

        async with queue_lock:
            if priority_queue.size() == 0:
                continue
            item = priority_queue.extract_min()

        if item is None:
            continue

        config = tenant_configs.get(
            item.tenant_id,
            {"limit": 10, "burst_capacity": 20, "burst_rate": 2.0}
        )

        allowed, _ = await sliding_window.is_allowed(
            client_id=item.client_id,
            tenant_id=item.tenant_id,
            limit=config["limit"],
        )

        if allowed:
            burst_ok = await token_bucket.consume(
                tenant_id=item.tenant_id,
                burst_capacity=config["burst_capacity"],
                refill_rate=config["burst_rate"],
            )
            if burst_ok:
                entry = {
                    "client_id":      item.client_id,
                    "tenant_id":      item.tenant_id,
                    "priority":       PRIORITY_NAMES.get(item.priority, item.priority),
                    "waited_seconds": round(time.time() - item.timestamp, 2),
                    "processed_at":   round(time.time(), 2),
                }
                processed_log.append(entry)
                if len(processed_log) > 100:
                    processed_log.pop(0)
                continue

        # Still limited — put back
        async with queue_lock:
            priority_queue.insert(item.client_id, item.tenant_id, item.priority)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global queue_lock
    queue_lock = asyncio.Lock()
    t1 = asyncio.create_task(aging_task())
    t2 = asyncio.create_task(auto_worker_task())
    yield
    t1.cancel()
    t2.cancel()


app = FastAPI(title="Distributed Rate Limiter", lifespan=lifespan)


# ------------------------------------------------------------------ #
#  Pydantic Models                                                     #
# ------------------------------------------------------------------ #

class RateLimitRequest(BaseModel):
    client_id: str
    tenant_id: str
    priority: int = PRIORITY_NORMAL


class TenantConfigRequest(BaseModel):
    tenant_id: str
    limit: int
    burst_capacity: int
    burst_rate: float


# ------------------------------------------------------------------ #
#  Endpoints                                                           #
# ------------------------------------------------------------------ #

@app.get("/")
async def home():
    return {
        "message":         "Rate Limiter Running",
        "queue_size":      priority_queue.size(),
        "worker_running":  worker_running,
        "processed_total": len(processed_log),
    }


@app.post("/v1/rate-limit/check")
async def check_rate_limit(req: RateLimitRequest):
    """
    Returns 200 if allowed, 429 with Retry-After header if rate limited.
    Queued requests are automatically retried by the background worker.
    """
    if req.priority not in (PRIORITY_NORMAL, PRIORITY_HIGH, PRIORITY_CRITICAL):
        raise HTTPException(status_code=400, detail="priority must be 0, 1, or 2")

    config = tenant_configs.get(
        req.tenant_id,
        {"limit": 10, "burst_capacity": 20, "burst_rate": 2.0}
    )

    allowed, retry_after = await sliding_window.is_allowed(
        client_id=req.client_id,
        tenant_id=req.tenant_id,
        limit=config["limit"],
    )

    if allowed:
        burst_ok = await token_bucket.consume(
            tenant_id=req.tenant_id,
            burst_capacity=config["burst_capacity"],
            refill_rate=config["burst_rate"],
        )
        if burst_ok:
            return JSONResponse(
                status_code=200,
                content={
                    "status":    "allowed",
                    "client_id": req.client_id,
                    "tenant_id": req.tenant_id,
                }
            )
        reason = "burst_limit_exceeded"
        retry_after = 1.0
    else:
        reason = "rate_limit_exceeded"

    # Enqueue
    async with queue_lock:
        priority_queue.insert(req.client_id, req.tenant_id, req.priority)

    retry_secs = int(retry_after) + 1

    return JSONResponse(
        status_code=429,
        headers={
            "Retry-After":           str(retry_secs),
            "X-RateLimit-Reason":    reason,
            "X-RateLimit-Queue-Size": str(priority_queue.size()),
        },
        content={
            "status":      "queued",
            "reason":      reason,
            "queue_size":  priority_queue.size(),
            "retry_after": round(retry_after, 2),
            "message":     f"Request queued. Retry after {retry_secs} seconds.",
        }
    )


@app.get("/v1/queue/status")
async def queue_status(tenant_id: Optional[str] = Query(default=None)):
    async with queue_lock:
        items = (
            priority_queue.items_for_tenant(tenant_id)
            if tenant_id
            else list(priority_queue._heap)
        )
        now = time.time()
        count = len(items)
        oldest_wait = round(
            max((now - item.timestamp for item in items), default=0), 2
        )
        breakdown = {"CRITICAL": 0, "HIGH": 0, "NORMAL": 0}
        for item in items:
            breakdown[PRIORITY_NAMES.get(item.priority, "NORMAL")] += 1

        next_item = None
        top = priority_queue.peek()
        if top and (tenant_id is None or top.tenant_id == tenant_id):
            next_item = {
                "client_id":    top.client_id,
                "priority":     PRIORITY_NAMES.get(top.priority, top.priority),
                "wait_seconds": round(now - top.timestamp, 2),
            }

    return {
        "tenant_id":           tenant_id or "all",
        "queue_depth":         count,
        "oldest_wait_seconds": oldest_wait,
        "priority_breakdown":  breakdown,
        "next_to_process":     next_item,
        "worker_running":      worker_running,
    }


@app.put("/v1/tenant/config")
async def update_tenant_config(req: TenantConfigRequest):
    if req.limit <= 0 or req.burst_capacity <= 0 or req.burst_rate <= 0:
        raise HTTPException(status_code=400, detail="All values must be positive")
    tenant_configs[req.tenant_id] = {
        "limit":          req.limit,
        "burst_capacity": req.burst_capacity,
        "burst_rate":     req.burst_rate,
    }
    return {
        "message": f"Config updated for {req.tenant_id}",
        "config":  tenant_configs[req.tenant_id],
    }


@app.post("/v1/queue/process")
async def process_next():
    """Manually dequeue next item. Auto-worker does this automatically."""
    async with queue_lock:
        item = priority_queue.extract_min()
    if item is None:
        return {"message": "Queue is empty"}
    waited = round(time.time() - item.timestamp, 2)
    return {
        "processed": {
            "client_id":      item.client_id,
            "tenant_id":      item.tenant_id,
            "priority":       PRIORITY_NAMES.get(item.priority, item.priority),
            "waited_seconds": waited,
        },
        "remaining_queue_size": priority_queue.size(),
    }


@app.get("/v1/processed/log")
async def get_processed_log():
    """View last 100 requests processed from queue by auto-worker."""
    return {
        "total_processed": len(processed_log),
        "log": list(reversed(processed_log)),
    }