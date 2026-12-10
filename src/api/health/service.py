from redis.asyncio import Redis


class HealthService:
    def __init__(self, redis: Redis) -> None:
        self._redis = redis

    async def check_readiness(self) -> None:
        await self._redis.ping()
