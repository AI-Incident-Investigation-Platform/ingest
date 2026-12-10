from aiip_kit.errors import DependencyUnavailableError
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.publisher import Publisher
from aiip_kit.messaging.topology import Destination
from aio_pika.exceptions import DeliveryError, PublishError
from opentelemetry.propagate import inject
from pamqp.commands import Basic

from src.core.rabbitmq.exc import PublishNackError


class RabbitmqService:
    def __init__(self, publisher: Publisher) -> None:
        self._publisher = publisher

    async def publish(self, destination: Destination, message: MessageV1) -> None:
        headers: dict[str, str] = {}
        inject(headers)
        try:
            await self._publisher.publish(
                destination, message.model_dump_json().encode(), message, headers
            )
        except DependencyUnavailableError as exc:
            cause = exc.__cause__
            if (
                isinstance(cause, DeliveryError)
                and not isinstance(cause, PublishError)
                and isinstance(cause.frame, Basic.Nack)
            ):
                raise PublishNackError("rabbitmq") from exc
            raise
