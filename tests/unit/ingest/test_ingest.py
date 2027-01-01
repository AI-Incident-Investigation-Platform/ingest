import asyncio
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from uuid import UUID

import httpx
import pytest
from aiip_kit.api_tokens.reader import ApiTokenInfo, FakeApiTokenReader
from aiip_kit.errors import DependencyUnavailableError
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.publisher import FakePublisher
from aiip_kit.messaging.topology import Destination
from aio_pika.exceptions import DeliveryError
from pamqp.commands import Basic
from redis.asyncio import Redis
from redis.exceptions import RedisError
from starlette.types import Message

from src.core.config import cfg
from src.core.token_usage import TokenUsage
from tests.conftest import AppFactory

PROJECT_ID = UUID("11111111-1111-4111-8111-111111111111")
ENVIRONMENT_ID = UUID("22222222-2222-4222-8222-222222222222")
TOKEN_ID = UUID("33333333-3333-4333-8333-333333333333")


@pytest.mark.asyncio
@pytest.mark.case(id="ING-019")
async def test_readiness(make_app: AppFactory, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = 0

    async def ping(self: Redis) -> bool:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ConnectionError
        if calls == 2:
            raise RedisError
        return calls != 3

    monkeypatch.setattr(Redis, "ping", ping)
    app = make_app(FakeApiTokenReader(), FakePublisher())
    transport = httpx.ASGITransport(app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        assert (await client.get("/health")).status_code == 200
        assert calls == 0
        statuses = [(await client.get("/ready")).status_code for _ in range(4)]
        assert statuses == [503, 503, 503, 200]
        assert calls == 4


def token(*scopes: str) -> ApiTokenInfo:
    now = datetime.now(UTC)
    return ApiTokenInfo(
        state="active",
        token_id=TOKEN_ID,
        project_id=PROJECT_ID,
        environment_id=ENVIRONMENT_ID,
        scopes=frozenset(scopes),
        lifecycle_version=1,
        ver=1,
        expires_at=now + timedelta(hours=1),
        observed_at_ms=0,
        fresh_until_ms=0,
    )


def alert() -> dict[str, object]:
    return {
        "source": "prometheus",
        "source_event_id": "alert-1",
        "project_id": str(PROJECT_ID),
        "environment_id": str(ENVIRONMENT_ID),
        "service_ids": [],
        "severity": "high",
        "title": "HTTP 500",
        "started_at": "2026-11-05T10:00:00Z",
    }


@pytest.mark.asyncio
@pytest.mark.case(id="ING-021")
@pytest.mark.parametrize("record_before_failure", [True, False])
async def test_usage_after_failed_window(record_before_failure: bool) -> None:
    started, release = asyncio.Event(), asyncio.Event()

    class Publisher(FakePublisher):
        async def publish(
            self,
            destination: Destination,
            body: bytes,
            message: MessageV1,
            headers: Mapping[str, str],
        ) -> None:
            if not started.is_set():
                started.set()
                await release.wait()
                raise DependencyUnavailableError("rabbitmq")
            await super().publish(destination, body, message, headers)

    publisher = Publisher()
    usage = TokenUsage(publisher)
    usage.record(TOKEN_ID)
    ids = [UUID(int=i) for i in range(cfg.token_usage.max_tokens + 1)]

    def fill_window() -> None:
        for token_id in ids[:-1]:
            usage.record(token_id)
        usage.record(ids[0])
        usage.record(ids[-1])

    async with asyncio.timeout(5):
        sending = asyncio.create_task(usage.flush())
        await started.wait()
        if record_before_failure:
            fill_window()
        release.set()
        await sending
        if not record_before_failure:
            fill_window()
        await usage.flush()
        await usage.flush()
    [(_, message, _)] = publisher.published
    assert [UUID(item["token_id"]) for item in message.data["items"]] == [
        *ids[2:-1],
        ids[0],
        ids[-1],
    ]


@pytest.mark.asyncio
@pytest.mark.case(id="ING-015")
async def test_confirmed_ingest_records_one_usage_per_token(make_app: AppFactory) -> None:
    publisher = FakePublisher()
    tokens = FakeApiTokenReader({"key": token("alert.ingest")})
    app = make_app(tokens, publisher)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        for _ in range(2):
            response = await client.post(
                "/api/v1/ingest/alerts", headers={"X-Ingest-Key": "key"}, json=alert()
            )
            assert response.status_code == 202
        assert [message.type for _, message, _ in publisher.published] == [
            "alert.received",
            "alert.received",
        ]
        usage = await app.state.dishka_container.get(TokenUsage)
        await usage.flush()
        destination, message, _ = publisher.published[-1]
        assert destination == Destination.command("projects", "token.used")
        items = message.data["items"]
        assert len(items) == 1
        assert items[0]["token_id"] == str(TOKEN_ID)
        assert datetime.fromisoformat(items[0]["last_used_at"]).tzinfo

        publisher.fail_next = 1
        response = await client.post(
            "/api/v1/ingest/alerts", headers={"X-Ingest-Key": "key"}, json=alert()
        )
        assert response.status_code == 503
        await usage.flush()
        assert len(publisher.published) == 3

        response = await client.post(
            "/api/v1/ingest/alerts", headers={"X-Ingest-Key": "key"}, json=alert()
        )
        assert response.status_code == 202
        publisher.fail_next = 1
        await usage.flush()
        assert len(publisher.published) == 4


@pytest.mark.asyncio
@pytest.mark.case(id="ING-001")
async def test_unknown_token_is_rejected_before_body_is_read(make_app: AppFactory) -> None:
    app = make_app(FakeApiTokenReader(), FakePublisher())
    body_reads = 0

    async def receive() -> dict[str, object]:
        nonlocal body_reads
        body_reads += 1
        return {"type": "http.request", "body": b"invalid", "more_body": False}

    sent: list[Message] = []

    async def send(message: Message) -> None:
        sent.append(message)

    await app(
        {
            "type": "http",
            "method": "POST",
            "path": "/api/v1/ingest/alerts",
            "raw_path": b"/api/v1/ingest/alerts",
            "query_string": b"",
            "headers": [(b"x-ingest-key", b"bad")],
            "http_version": "1.1",
            "scheme": "http",
            "server": ("test", 80),
            "client": ("test", 1234),
            "root_path": "",
        },
        receive,
        send,
    )
    assert sent[0]["status"] == 401
    assert body_reads == 0


@pytest.mark.asyncio
@pytest.mark.case(id="ING-002")
async def test_alert_ack_requires_broker_confirm(make_app: AppFactory) -> None:
    publisher = FakePublisher()
    app = make_app(FakeApiTokenReader({"secret": token("alert.ingest")}), publisher)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        publisher.fail_next = 1
        failed = await client.post(
            "/api/v1/ingest/alerts", json=alert(), headers={"X-Ingest-Key": "secret"}
        )
        accepted = await client.post(
            "/api/v1/ingest/alerts", json=alert(), headers={"X-Ingest-Key": "secret"}
        )
    assert failed.status_code == 503
    assert accepted.status_code == 202
    assert accepted.json()["status"] == "queued"
    assert len(publisher.published) == 1
    destination, message, _ = publisher.published[0]
    assert (destination.exchange, destination.routing_key) == (
        "incidents.commands",
        "alert.received",
    )
    assert message.project_id == PROJECT_ID
    assert message.data["token_id"] == str(TOKEN_ID)
    assert message.data["receipt_id"] == accepted.json()["receipt_id"]


@pytest.mark.asyncio
@pytest.mark.case(id="ING-003")
async def test_alertmanager_limit_is_50_alerts(make_app: AppFactory) -> None:
    publisher = FakePublisher()
    app = make_app(FakeApiTokenReader({"secret": token("alert.ingest")}), publisher)
    payload = {
        "receiver": "aiip",
        "status": "firing",
        "alerts": [
            {
                "status": "firing",
                "labels": {},
                "startsAt": "2026-11-05T10:00:00Z",
                "fingerprint": str(i),
            }
            for i in range(51)
        ],
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/v1/ingest/alertmanager", json=payload, headers={"X-Ingest-Key": "secret"}
        )
    assert response.status_code == 422
    assert not publisher.published


@pytest.mark.asyncio
@pytest.mark.case(id="ING-004")
async def test_body_larger_than_256_kib_is_rejected(make_app: AppFactory) -> None:
    publisher = FakePublisher()
    app = make_app(FakeApiTokenReader({"secret": token("alert.ingest")}), publisher)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/v1/ingest/alerts",
            content=b"x" * (256 * 1024 + 1),
            headers={"X-Ingest-Key": "secret"},
        )
    assert response.status_code == 413
    assert not publisher.published


@pytest.mark.asyncio
@pytest.mark.case(id="ING-005")
async def test_deployment_goes_to_projects_with_deployment_scope(make_app: AppFactory) -> None:
    publisher = FakePublisher()
    app = make_app(FakeApiTokenReader({"secret": token("deployment.ingest")}), publisher)
    payload = {
        "source_event_id": "deploy-1",
        "project_id": str(PROJECT_ID),
        "environment_id": str(ENVIRONMENT_ID),
        "service_id": "44444444-4444-4444-8444-444444444444",
        "version": "v1",
        "deployed_at": "2026-11-05T10:00:00Z",
        "status": "succeeded",
        "source": "github",
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/v1/ingest/deployments", json=payload, headers={"X-Ingest-Key": "secret"}
        )
    assert response.status_code == 202
    destination, message, _ = publisher.published[0]
    assert (destination.exchange, destination.routing_key) == (
        "projects.commands",
        "deployment.received",
    )
    assert message.data["receipt_id"] == response.json()["receipt_id"]


@pytest.mark.asyncio
@pytest.mark.case(id="ING-006")
async def test_wrong_scope_is_rejected_without_publish(make_app: AppFactory) -> None:
    publisher = FakePublisher()
    app = make_app(FakeApiTokenReader({"secret": token("deployment.ingest")}), publisher)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/v1/ingest/alerts", json=alert(), headers={"X-Ingest-Key": "secret"}
        )
    assert response.status_code == 403
    assert not publisher.published


@pytest.mark.asyncio
@pytest.mark.case(id="ING-007")
async def test_project_rate_limit_returns_retry_after(make_app: AppFactory) -> None:
    publisher = FakePublisher()
    app = make_app(
        FakeApiTokenReader({"secret": token("alert.ingest")}),
        publisher,
        allowed=False,
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/v1/ingest/alerts", json=alert(), headers={"X-Ingest-Key": "secret"}
        )
    assert response.status_code == 429
    assert response.headers["Retry-After"] == "1"
    assert not publisher.published


@pytest.mark.asyncio
@pytest.mark.case(id="ING-008")
async def test_foreign_project_is_rejected(make_app: AppFactory) -> None:
    publisher = FakePublisher()
    app = make_app(FakeApiTokenReader({"secret": token("alert.ingest")}), publisher)
    payload = alert()
    payload["project_id"] = "99999999-9999-4999-8999-999999999999"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/v1/ingest/alerts", json=payload, headers={"X-Ingest-Key": "secret"}
        )
    assert response.status_code == 422
    assert not publisher.published


@pytest.mark.asyncio
@pytest.mark.case(id="ING-009")
async def test_alertmanager_returns_receipt_for_each_alert(make_app: AppFactory) -> None:
    publisher = FakePublisher()
    app = make_app(FakeApiTokenReader({"secret": token("alert.ingest")}), publisher)
    payload = {
        "receiver": "aiip",
        "status": "firing",
        "alerts": [
            {
                "status": "firing",
                "labels": {},
                "startsAt": "2026-11-05T10:00:00Z",
                "fingerprint": str(i),
            }
            for i in range(2)
        ],
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/v1/ingest/alertmanager", json=payload, headers={"X-Ingest-Key": "secret"}
        )
    assert response.status_code == 202
    assert len(response.json()["receipt_ids"]) == 2
    assert len(publisher.published) == 2


@pytest.mark.asyncio
@pytest.mark.case(id="ING-010")
async def test_error_request_id_matches_header_and_is_not_zero(make_app: AppFactory) -> None:
    app = make_app(FakeApiTokenReader(), FakePublisher())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        response = await client.post("/api/v1/ingest/alerts", content=b"invalid")
    assert response.status_code == 401
    assert response.headers["X-Request-ID"] == response.json()["error"]["request_id"]
    assert response.headers["X-Request-ID"] != "0" * 32


@pytest.mark.asyncio
@pytest.mark.case(id="ING-011")
async def test_alertmanager_retry_keeps_receipt_after_partial_publish(make_app: AppFactory) -> None:
    class FailSecondPublisher(FakePublisher):
        def __init__(self) -> None:
            super().__init__()
            self.calls = 0

        async def publish(
            self,
            destination: Destination,
            body: bytes,
            message: MessageV1,
            headers: Mapping[str, str],
        ) -> None:
            self.calls += 1
            if self.calls == 2:
                raise DependencyUnavailableError("rabbitmq")
            await super().publish(destination, body, message, headers)

    publisher = FailSecondPublisher()
    app = make_app(FakeApiTokenReader({"secret": token("alert.ingest")}), publisher)
    payload = {
        "receiver": "aiip",
        "status": "firing",
        "alerts": [
            {
                "status": "firing",
                "labels": {},
                "startsAt": "2026-11-05T10:00:00Z",
                "fingerprint": str(i),
            }
            for i in range(2)
        ],
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        first = await client.post(
            "/api/v1/ingest/alertmanager", json=payload, headers={"X-Ingest-Key": "secret"}
        )
        second = await client.post(
            "/api/v1/ingest/alertmanager", json=payload, headers={"X-Ingest-Key": "secret"}
        )
    assert first.status_code == 503
    assert second.status_code == 202
    assert len(publisher.published) == 3
    receipt_ids = second.json()["receipt_ids"]
    assert publisher.published[0][1].data["receipt_id"] == receipt_ids[0]
    assert [message.data["receipt_id"] for _, message, _ in publisher.published[1:]] == receipt_ids


@pytest.mark.asyncio
@pytest.mark.case(id="ING-018")
@pytest.mark.parametrize("failure", [None, 429, 503])
async def test_alertmanager_waits_for_inflight_confirms(
    make_app: AppFactory, monkeypatch: pytest.MonkeyPatch, failure: int | None
) -> None:
    monkeypatch.setattr(cfg.rabbitmq, "alertmanager_window", 3)
    release = asyncio.Event()
    third_done = asyncio.Event()
    started: dict[str, str] = {}

    class DelayedPublisher(FakePublisher):
        async def publish(
            self,
            destination: Destination,
            body: bytes,
            message: MessageV1,
            headers: Mapping[str, str],
        ) -> None:
            fingerprint = message.data["payload"]["fingerprint"]
            started[fingerprint] = message.data["receipt_id"]
            if fingerprint == "0":
                await release.wait()
            if fingerprint == "1" and failure:
                if failure == 429:
                    raise DependencyUnavailableError("rabbitmq") from DeliveryError(
                        None, Basic.Nack()
                    )
                raise DependencyUnavailableError("rabbitmq")
            await super().publish(destination, body, message, headers)
            if fingerprint == "2":
                third_done.set()

    publisher = DelayedPublisher()
    app = make_app(FakeApiTokenReader({"secret": token("alert.ingest")}), publisher)
    payload = {
        "receiver": "aiip",
        "status": "firing",
        "alerts": [
            {
                "status": "firing",
                "labels": {},
                "startsAt": "2026-11-05T10:00:00Z",
                "fingerprint": str(i),
            }
            for i in range(5)
        ],
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        pending = asyncio.create_task(
            client.post(
                "/api/v1/ingest/alertmanager", json=payload, headers={"X-Ingest-Key": "secret"}
            )
        )
        try:
            await asyncio.wait_for(third_done.wait(), timeout=2)
            assert not pending.done()
            assert set(started) == {"0", "1", "2"}
        finally:
            release.set()
            response = await pending
    if failure:
        assert response.status_code == failure
        assert set(started) == {"0", "1", "2"}
        assert len(publisher.published) == 2
        if failure == 429:
            assert response.headers["Retry-After"] == "1"
    else:
        assert response.status_code == 202
        assert response.json()["receipt_ids"] == [started[str(i)] for i in range(5)]


@pytest.mark.asyncio
@pytest.mark.case(id="ING-012")
async def test_alertmanager_ignores_unneeded_native_fields(make_app: AppFactory) -> None:
    publisher = FakePublisher()
    app = make_app(FakeApiTokenReader({"secret": token("alert.ingest")}), publisher)
    payload = {
        "receiver": "aiip",
        "status": "firing",
        "version": "4",
        "alerts": [
            {
                "status": "firing",
                "labels": {},
                "startsAt": "2026-11-05T10:00:00Z",
                "fingerprint": "abc",
                "generatorURL": "https://example.com",
            }
        ],
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/v1/ingest/alertmanager", json=payload, headers={"X-Ingest-Key": "secret"}
        )
    assert response.status_code == 202
    assert "generatorURL" not in publisher.published[0][1].data["payload"]


@pytest.mark.asyncio
@pytest.mark.case(id="ING-013")
async def test_broker_nack_for_alert_queue_returns_429(make_app: AppFactory) -> None:
    class NackingPublisher(FakePublisher):
        async def publish(
            self,
            destination: Destination,
            body: bytes,
            message: MessageV1,
            headers: Mapping[str, str],
        ) -> None:
            raise DependencyUnavailableError("rabbitmq") from DeliveryError(None, Basic.Nack())

    app = make_app(FakeApiTokenReader({"secret": token("alert.ingest")}), NackingPublisher())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/v1/ingest/alerts", json=alert(), headers={"X-Ingest-Key": "secret"}
        )
    assert response.status_code == 429
    assert response.headers["Retry-After"] == "1"
