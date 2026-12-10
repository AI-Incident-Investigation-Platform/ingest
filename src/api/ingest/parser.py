from fastapi import Request
from pydantic import BaseModel, ValidationError

from src.api.exc.ingest import BodyTooLargeError, InvalidBodyError
from src.api.ingest.dto import AlertmanagerBatch, AlertmanagerFact, ScopedFact
from src.api.ingest.schemas import AlertIngest, AlertmanagerWebhook, DeploymentIngest


class IngestBodyParser:
    @staticmethod
    async def alert(request: Request) -> ScopedFact:
        alert = await IngestBodyParser._parse(request, AlertIngest)
        return ScopedFact(alert.project_id, alert.environment_id, alert.model_dump(mode="json"))

    @staticmethod
    async def deployment(request: Request) -> ScopedFact:
        deployment = await IngestBodyParser._parse(request, DeploymentIngest)
        return ScopedFact(
            deployment.project_id,
            deployment.environment_id,
            deployment.model_dump(mode="json"),
        )

    @staticmethod
    async def alertmanager(request: Request) -> AlertmanagerBatch:
        webhook = await IngestBodyParser._parse(request, AlertmanagerWebhook)
        return AlertmanagerBatch(
            receiver=webhook.receiver,
            alerts=tuple(
                AlertmanagerFact(
                    fingerprint=alert.fingerprint,
                    started_at=alert.startsAt,
                    status=alert.status,
                    payload=alert.model_dump(mode="json"),
                )
                for alert in webhook.alerts
            ),
        )

    @staticmethod
    async def _parse[Model: BaseModel](request: Request, model: type[Model]) -> Model:
        max_bytes = 256 * 1024
        length = request.headers.get("Content-Length")
        if length and length.isdigit() and int(length) > max_bytes:
            raise BodyTooLargeError

        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > max_bytes:
                raise BodyTooLargeError
            body.extend(chunk)
        try:
            return model.model_validate_json(body)
        except ValidationError as exc:
            raise InvalidBodyError from exc
