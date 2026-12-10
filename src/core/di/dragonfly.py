from collections.abc import AsyncIterator

from dishka import Provider, Scope, provide
from redis.asyncio import Redis

from src.core.config import cfg
from src.core.dragonfly.limiter import DragonflyProjectLimiter, ProjectLimiter


class DragonflyProvider(Provider):
    scope = Scope.APP

    limiter = provide(DragonflyProjectLimiter, provides=ProjectLimiter)

    @provide
    async def redis(self) -> AsyncIterator[Redis]:
        redis = Redis.from_url(
            cfg.cache.url,
            decode_responses=True,
            socket_connect_timeout=cfg.cache.timeout,
            socket_timeout=cfg.cache.timeout,
        )
        try:
            yield redis
        finally:
            await redis.aclose()
