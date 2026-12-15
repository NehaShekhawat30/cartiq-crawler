import json

import pytest

from models.domain import RateLimitType
from services import rate_limiter as rate_limiter_module
from services.rate_limiter import RateLimiter


class FakeAsyncRedis:
    """Small async Redis fake that stores values as bytes, like redis-py."""

    def __init__(self):
        self.values = {}
        self.ttls = {}

    async def get(self, key):
        return self.values.get(key)

    async def setex(self, key, ttl, value):
        self.values[key] = value.encode() if isinstance(value, str) else value
        self.ttls[key] = ttl


@pytest.fixture
def limiter(monkeypatch):
    redis = FakeAsyncRedis()
    instance = RateLimiter(redis)

    async def settings(_domain):
        return RateLimitType.MINUTE, 2

    monkeypatch.setattr(instance, "_get_domain_settings", settings)
    return instance, redis


@pytest.mark.asyncio
async def test_first_request_consumes_token_and_stores_valid_json(limiter, monkeypatch):
    instance, redis = limiter
    monkeypatch.setattr(rate_limiter_module.time, "time", lambda: 100.0)

    assert await instance.is_rate_limited("shop.example") is False

    key = instance._get_redis_key("shop.example", RateLimitType.MINUTE)
    stored = redis.values[key]
    bucket = json.loads(stored)
    assert bucket == {"tokens": 1, "last_update": 100.0}
    assert redis.ttls[key] == 60


@pytest.mark.asyncio
async def test_second_request_reads_bucket_and_consumes_last_token(limiter, monkeypatch):
    instance, redis = limiter
    now = [100.0]
    monkeypatch.setattr(rate_limiter_module.time, "time", lambda: now[0])

    assert await instance.is_rate_limited("shop.example") is False
    # Keep time fixed: this test checks token consumption, not refill behavior.
    assert await instance.is_rate_limited("shop.example") is False

    key = instance._get_redis_key("shop.example", RateLimitType.MINUTE)
    bucket = json.loads(redis.values[key])
    assert bucket["tokens"] == pytest.approx(0)


@pytest.mark.asyncio
async def test_exhausted_bucket_is_rate_limited(limiter, monkeypatch):
    instance, redis = limiter
    now = [100.0]
    monkeypatch.setattr(rate_limiter_module.time, "time", lambda: now[0])

    assert await instance.is_rate_limited("shop.example") is False
    now[0] = 101.0
    assert await instance.is_rate_limited("shop.example") is False
    now[0] = 102.0
    assert await instance.is_rate_limited("shop.example") is True


@pytest.mark.asyncio
async def test_bucket_refills_over_time(limiter, monkeypatch):
    instance, redis = limiter
    now = [100.0]
    monkeypatch.setattr(rate_limiter_module.time, "time", lambda: now[0])

    assert await instance.is_rate_limited("shop.example") is False
    now[0] = 101.0
    assert await instance.is_rate_limited("shop.example") is False
    now[0] = 131.0  # 30 seconds at 2 tokens per 60 seconds refills one token.
    assert await instance.is_rate_limited("shop.example") is False


@pytest.mark.asyncio
async def test_throttle_guidance_for_empty_bucket(limiter, monkeypatch):
    instance, _redis = limiter
    monkeypatch.setattr(rate_limiter_module.time, "time", lambda: 100.0)

    guidance = await instance.get_throttle_guidance("shop.example")
    assert guidance == {
        "should_throttle": False,
        "delay_seconds": 0,
        "rate_limit_type": "minute",
        "rate_limit_value": 2,
    }


@pytest.mark.asyncio
async def test_throttle_guidance_for_nearly_empty_bucket(limiter, monkeypatch):
    instance, redis = limiter
    monkeypatch.setattr(rate_limiter_module.time, "time", lambda: 100.0)
    key = instance._get_redis_key("shop.example", RateLimitType.MINUTE)
    await redis.setex(key, 60, json.dumps({"tokens": 0.5, "last_update": 100.0}))

    guidance = await instance.get_throttle_guidance("shop.example")
    assert guidance["should_throttle"] is True
    assert guidance["delay_seconds"] == pytest.approx(15.0)
    assert guidance["rate_limit_type"] == "minute"
    assert guidance["rate_limit_value"] == 2
