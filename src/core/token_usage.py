import asyncio
import logging
from collections import OrderedDict
from datetime import UTC, datetime
from uuid import UUID

from aiip_kit.errors import DependencyUnavailableError
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.publisher import Publisher
from aiip_kit.messaging.topology import Destination

from src.core.config import cfg

log = logging.getLogger(__name__)


class TokenUsage:
    """Отметки успешного приёма в памяти одного процесса ingest."""

    def __init__(self, publisher: Publisher) -> None:
        self._publisher = publisher
        self._latest: OrderedDict[UUID, datetime] = OrderedDict()
        self._pending = asyncio.Event()

    def record(self, token_id: UUID) -> None:
        previous = self._latest.get(token_id)
        now = datetime.now(UTC)
        if previous is not None:
            self._latest.move_to_end(token_id)
        elif len(self._latest) >= cfg.token_usage.max_tokens:
            self._latest.popitem(last=False)
        self._latest[token_id] = max(previous, now) if previous is not None else now
        self._pending.set()

    async def flush(self) -> None:
        if not self._latest:
            return
        batch, self._latest = self._latest, OrderedDict()
        self._pending.clear()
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
        batch_size = len(batch)
        del batch
        try:
            await self._publisher.publish(
                Destination.command("projects", "token.used"),
                message.model_dump_json().encode(),
                message,
                {},
            )
        except DependencyUnavailableError:
            log.warning("token_usage.publish_failed", extra={"batch_size": batch_size})

    async def run(self) -> None:
        while True:
            await self._pending.wait()
            await asyncio.sleep(cfg.token_usage.flush_interval)
            await self.flush()
