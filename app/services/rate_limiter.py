import logging
import json
from typing import Optional, Tuple, Dict
import time
from models.domain import RateLimitType
from database import AsyncSessionLocal
from models.domain import Domain, DomainSettings
from sqlalchemy import select

logger = logging.getLogger(__name__)

class RateLimiter:
    def __init__(self, redis_client):
        self.redis = redis_client
        self._settings_cache = {}  # Cache for domain settings
        self._cache_ttl = 300  # Cache TTL in seconds (5 minutes)

    async def _get_domain_settings(self, domain: str) -> Optional[Tuple[RateLimitType, int]]:
        """Get domain rate limit settings from cache or database"""
        # Check cache first
        if domain in self._settings_cache:
            cache_time, settings = self._settings_cache[domain]
            if time.time() - cache_time < self._cache_ttl:
                return settings

        # If not in cache or expired, get from database
        async with AsyncSessionLocal() as db:
            # Get domain using select
            domain_stmt = select(Domain).where(Domain.domain == domain)
            domain_result = await db.execute(domain_stmt)
            domain_obj = domain_result.scalar_one_or_none()
            
            if not domain_obj:
                return None

            # Get settings using select
            settings_stmt = select(DomainSettings).where(DomainSettings.domain_id == domain_obj.id)
            settings_result = await db.execute(settings_stmt)
            settings = settings_result.scalar_one_or_none()
            
            if not settings:
                return None

            # Cache the settings
            self._settings_cache[domain] = (time.time(), (settings.rate_limit_type, settings.rate_limit_value))
            return settings.rate_limit_type, settings.rate_limit_value

    def _get_redis_key(self, domain: str, rate_limit_type: RateLimitType) -> str:
        """Generate Redis key for rate limiting"""
        return f"rate_limit:{domain}:{rate_limit_type.value}"

    async def is_rate_limited(self, domain: str) -> bool:
        """Check if a domain is currently rate limited using leaky bucket algorithm"""
        settings = await self._get_domain_settings(domain)
        if not settings:
            return False  # No rate limit settings found, allow request

        rate_limit_type, rate_limit_value = settings
        redis_key = self._get_redis_key(domain, rate_limit_type)
        now = time.time()

        # Get current bucket state
        bucket_data = await self.redis.get(redis_key)
        if bucket_data is None:
            # Initialize bucket
            # The first request consumes one token, just like every subsequent request.
            bucket = {
                'tokens': max(0, rate_limit_value - 1),
                'last_update': now
            }
            await self.redis.setex(
                redis_key,
                self._get_ttl_seconds(rate_limit_type),
                json.dumps(bucket),
            )
            return rate_limit_value < 1

        # Parse bucket data
        bucket = json.loads(bucket_data)
        time_passed = now - bucket['last_update']
        
        # Calculate token refill based on time passed
        refill_rate = rate_limit_value / self._get_ttl_seconds(rate_limit_type)
        new_tokens = bucket['tokens'] + (time_passed * refill_rate)
        
        # Cap tokens at rate limit value
        bucket['tokens'] = min(rate_limit_value, new_tokens)
        bucket['last_update'] = now

        # Check if we have enough tokens
        if bucket['tokens'] < 1:
            return True

        # Consume a token
        bucket['tokens'] -= 1
        await self.redis.setex(redis_key, self._get_ttl_seconds(rate_limit_type), json.dumps(bucket))
        return False

    async def get_throttle_guidance(self, domain: str) -> Dict:
        """Get guidance on how to throttle requests for a domain"""
        settings = await self._get_domain_settings(domain)
        if not settings:
            return {
                "should_throttle": False,
                "delay_seconds": 0,
                "rate_limit_type": None,
                "rate_limit_value": None
            }

        rate_limit_type, rate_limit_value = settings
        redis_key = self._get_redis_key(domain, rate_limit_type)
        
        # Get current bucket state
        bucket_data = await self.redis.get(redis_key)
        if bucket_data is None:
            return {
                "should_throttle": False,
                "delay_seconds": 0,
                "rate_limit_type": rate_limit_type.value,
                "rate_limit_value": rate_limit_value
            }

        # Parse bucket data
        import json
        bucket = json.loads(bucket_data)
        now = time.time()
        time_passed = now - bucket['last_update']
        
        # Calculate token refill rate and current tokens
        refill_rate = rate_limit_value / self._get_ttl_seconds(rate_limit_type)
        new_tokens = bucket['tokens'] + (time_passed * refill_rate)
        bucket['tokens'] = min(rate_limit_value, new_tokens)
        
        if bucket['tokens'] < 1:
            # Calculate delay needed to get one token
            delay = (1 - bucket['tokens']) / refill_rate
            return {
                "should_throttle": True,
                "delay_seconds": delay,
                "rate_limit_type": rate_limit_type.value,
                "rate_limit_value": rate_limit_value
            }
        
        return {
            "should_throttle": False,
            "delay_seconds": 0,
            "rate_limit_type": rate_limit_type.value,
            "rate_limit_value": rate_limit_value
        }

    def _get_ttl_seconds(self, rate_limit_type: RateLimitType) -> int:
        """Get TTL in seconds based on rate limit type"""
        if rate_limit_type == RateLimitType.MINUTE:
            return 60
        elif rate_limit_type == RateLimitType.HOUR:
            return 3600
        elif rate_limit_type == RateLimitType.DAY:
            return 86400
        return 60  # Default to 1 minute 