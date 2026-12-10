from collections.abc import AsyncIterator

from aiip_kit.messaging.publisher import AmqpPublisher, Publisher
from dishka import Provider, Scope, provide

from src.core.config import cfg
from src.core.rabbitmq.service import RabbitmqService
from src.core.token_usage import TokenUsage


class RabbitmqProvider(Provider):
    scope = Scope.APP

    rabbitmq = provide(RabbitmqService)
    token_usage = provide(TokenUsage)

    @provide
    async def publisher(self) -> AsyncIterator[Publisher]:
        publisher = AmqpPublisher(cfg.rabbitmq.url)
        try:
            yield publisher
        finally:
            await publisher.close()
