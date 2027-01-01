from aiip_kit.errors import DependencyUnavailableError
from redis.asyncio import Redis
from redis.exceptions import RedisError


class HealthService:
    def __init__(self, redis: Redis) -> None:
        self._redis = redis

    async def check_readiness(self) -> None:
        try:
            if not await self._redis.ping():
                raise DependencyUnavailableError("dragonfly")
        except (RedisError, OSError) as exc:
            raise DependencyUnavailableError("dragonfly") from exc
