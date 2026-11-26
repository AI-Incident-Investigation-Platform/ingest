import asyncio
import logging
from datetime import UTC, datetime
from uuid import UUID

from aiip_kit.errors import DependencyUnavailableError
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.publisher import Publisher
from aiip_kit.messaging.topology import Destination

log = logging.getLogger(__name__)

MAX_TOKENS_PER_BATCH = 10_000
FLUSH_INTERVAL = 60


class TokenUsage:
    """Отметки успешного приёма в памяти одного процесса ingest."""

    def __init__(self, publisher: Publisher) -> None:
        self._publisher = publisher
        self._latest: dict[UUID, datetime] = {}

    def record(self, token_id: UUID) -> None:
        previous = self._latest.pop(token_id, None)
        now = datetime.now(UTC)
        if len(self._latest) >= MAX_TOKENS_PER_BATCH:
            del self._latest[next(iter(self._latest))]
        self._latest[token_id] = max(previous, now) if previous is not None else now

    async def flush(self) -> None:
        if not self._latest:
            return
        batch, self._latest = self._latest, {}
        message = MessageV1.command(
            "token.used",
            "ingest",
            {
                "items": [
                    {"token_id": str(token_id), "last_used_at": used_at.isoformat()}
                    for token_id, used_at in batch.items()
                ]
            },
            actor=Actor(kind="service", id="ingest"),
        )
        try:
            await self._publisher.publish(
                Destination.command("projects", "token.used"),
                message.model_dump_json().encode(),
                message,
                {},
            )
        except DependencyUnavailableError:
            log.warning("token_usage.publish_failed", extra={"batch_size": len(batch)})

    async def run(self) -> None:
        while True:
            await asyncio.sleep(FLUSH_INTERVAL)
            await self.flush()
