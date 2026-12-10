import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from uuid import UUID

from aiip_kit.api_tokens.reader import ApiTokenInfo, ApiTokenReader
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination

from src.api.exc.ingest import (
    AlertQueueFullError,
    EnvironmentMismatchError,
    InvalidKeyError,
    MissingEnvironmentError,
    MissingKeyError,
    ProjectMismatchError,
    ProjectRateLimitedError,
    ScopeDeniedError,
)
from src.api.ingest.dto import AlertmanagerBatch, ScopedFact
from src.core.dragonfly.limiter import ProjectLimiter
from src.core.rabbitmq.exc import PublishNackError
from src.core.rabbitmq.service import RabbitmqService
from src.core.token_usage import TokenUsage


class IngestService:
    def __init__(
        self,
        tokens: ApiTokenReader,
        publisher: RabbitmqService,
        limiter: ProjectLimiter,
        token_usage: TokenUsage,
    ) -> None:
        self._tokens = tokens
        self._publisher = publisher
        self._limiter = limiter
        self._token_usage = token_usage

    async def alert(self, key: str | None, read_body: Callable[[], Awaitable[ScopedFact]]) -> UUID:
        token = await self._authenticate(key, "alert.ingest")
        fact = await read_body()
        self._validate_identity(token, fact)
        return await self._publish_alert(
            token,
            "aiip",
            fact.payload,
        )

    async def alertmanager(
        self, key: str | None, read_body: Callable[[], Awaitable[AlertmanagerBatch]]
    ) -> tuple[UUID, ...]:
        token = await self._authenticate(key, "alert.ingest")
        batch = await read_body()
        if token.environment_id is None:
            raise MissingEnvironmentError
        receipts = []
        for alert in batch.alerts:
            receipt_id = uuid.uuid5(
                token.token_id,
                f"alertmanager:{batch.receiver}:{alert.fingerprint}:"
                f"{alert.started_at.isoformat()}:{alert.status}",
            )
            receipts.append(
                await self._publish_alert(
                    token, "alertmanager", alert.payload, receipt_id=receipt_id
                )
            )
        return tuple(receipts)

    async def deployment(
        self, key: str | None, read_body: Callable[[], Awaitable[ScopedFact]]
    ) -> UUID:
        token = await self._authenticate(key, "deployment.ingest")
        fact = await read_body()
        self._validate_identity(token, fact)
        return await self._publish(
            token,
            "projects",
            "deployment.received",
            {
                "token_id": str(token.token_id),
                "environment_id": str(token.environment_id),
                "payload": fact.payload,
            },
        )

    async def _authenticate(self, key: str | None, scope: str) -> ApiTokenInfo:
        if not key:
            raise MissingKeyError
        token = await self._tokens.resolve(key)
        now = datetime.now(UTC)
        if (
            token is None
            or token.state != "active"
            or (token.expires_at and now >= token.expires_at)
        ):
            raise InvalidKeyError
        if scope not in token.scopes:
            raise ScopeDeniedError
        if not await self._limiter.allow(token.project_id):
            raise ProjectRateLimitedError(retry_after_seconds=1)
        return token

    @staticmethod
    def _validate_identity(token: ApiTokenInfo, fact: ScopedFact) -> None:
        if fact.project_id != token.project_id:
            raise ProjectMismatchError
        if token.environment_id is None or fact.environment_id != token.environment_id:
            raise EnvironmentMismatchError

    async def _publish_alert(
        self,
        token: ApiTokenInfo,
        alert_format: str,
        payload: dict[str, object],
        *,
        receipt_id: UUID | None = None,
    ) -> UUID:
        try:
            return await self._publish(
                token,
                "incidents",
                "alert.received",
                {
                    "token_id": str(token.token_id),
                    "environment_id": str(token.environment_id),
                    "format": alert_format,
                    "payload": payload,
                    "received_at": datetime.now(UTC).isoformat(),
                },
                receipt_id=receipt_id,
            )
        except PublishNackError as exc:
            raise AlertQueueFullError(retry_after_seconds=1) from exc

    async def _publish(
        self,
        token: ApiTokenInfo,
        target: str,
        command: str,
        data: dict[str, object],
        *,
        receipt_id: UUID | None = None,
    ) -> UUID:
        receipt_id = receipt_id or uuid.uuid7()
        message = MessageV1.command(
            command,
            "ingest",
            {"receipt_id": str(receipt_id), **data},
            project_id=token.project_id,
            lifecycle_version=token.lifecycle_version,
            actor=Actor(kind="service", id="ingest"),
            correlation_id=receipt_id,
        )
        await self._publisher.publish(Destination.command(target, command), message)
        self._token_usage.record(token.token_id)
        return receipt_id
