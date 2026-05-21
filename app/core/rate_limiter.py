"""
Distributed token bucket rate limiter backed by Redis.

Uses a Lua script so the read-modify-write is atomic across multiple
worker processes sharing the same Redis instance.

Bucket state is stored as two keys per tenant:
  rate_limit:{tenant_id}:tokens   – current token count (float, stored as string)
  rate_limit:{tenant_id}:last_ts  – unix timestamp of last refill (float)
"""

import time
from dataclasses import dataclass

import redis.asyncio as aioredis

from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)

# Lua script: atomically refill bucket based on elapsed time, then consume tokens.
# Returns: [allowed (0|1), tokens_remaining (float string)]
_LUA_SCRIPT = """
local tokens_key = KEYS[1]
local ts_key     = KEYS[2]
local capacity   = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now        = tonumber(ARGV[3])
local requested  = tonumber(ARGV[4])

-- Load current state (default to full bucket on first call)
local tokens  = tonumber(redis.call('GET', tokens_key)) or capacity
local last_ts = tonumber(redis.call('GET', ts_key))    or now

-- Refill tokens based on elapsed time
local elapsed = math.max(0, now - last_ts)
tokens = math.min(capacity, tokens + elapsed * refill_rate)

if tokens >= requested then
    tokens = tokens - requested
    redis.call('SET', tokens_key, tokens, 'EX', 3600)
    redis.call('SET', ts_key,     now,    'EX', 3600)
    return {1, tostring(tokens)}
else
    -- Still update timestamp and tokens so refill continues correctly
    redis.call('SET', tokens_key, tokens, 'EX', 3600)
    redis.call('SET', ts_key,     now,    'EX', 3600)
    return {0, tostring(tokens)}
end
"""


@dataclass
class RateLimitResult:
    allowed: bool
    tokens_remaining: float


class TokenBucketLimiter:
    """
    Per-tenant token bucket.  One instance is shared across the process;
    the Redis Lua script guarantees atomicity across all workers.
    """

    def __init__(self, redis_client: aioredis.Redis) -> None:
        self._redis = redis_client
        # Use eval directly for broad Redis compatibility
        self._settings = get_settings()

    async def consume(
        self,
        tenant_id: str,
        tokens: int = 1,
        capacity: int | None = None,
        refill_rate: float | None = None,
    ) -> RateLimitResult:
        """
        Try to consume `tokens` from the bucket.

        Args:
            tenant_id: Identifies the bucket.
            tokens:     How many tokens to consume (default 1).
            capacity:   Bucket capacity override; defaults to settings value.
            refill_rate: Tokens/second override; defaults to settings value.

        Returns:
            RateLimitResult with `allowed` flag and remaining token count.
        """
        cap = capacity or self._settings.default_rate_limit_capacity
        rate = refill_rate or self._settings.default_rate_limit_refill_rate
        now = time.time()

        keys = [
            f"rate_limit:{tenant_id}:tokens",
            f"rate_limit:{tenant_id}:last_ts",
        ]
        result = await self._redis.eval(_LUA_SCRIPT, 2, *keys, cap, rate, now, tokens)
        allowed, remaining = bool(int(result[0])), float(result[1])

        logger.debug(
            "rate_limit_check",
            tenant_id=tenant_id,
            allowed=allowed,
            tokens_remaining=remaining,
            requested=tokens,
        )
        return RateLimitResult(allowed=allowed, tokens_remaining=remaining)

    async def get_remaining(self, tenant_id: str) -> float:
        """Return current token count without consuming."""
        val = await self._redis.get(f"rate_limit:{tenant_id}:tokens")
        return float(val) if val else float(get_settings().default_rate_limit_capacity)