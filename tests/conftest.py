import os
import socket
from collections.abc import AsyncIterator
from uuid import UUID

import pytest
from aiip_kit.api_tokens.reader import ApiTokenReader
from aiip_kit.messaging.publisher import Publisher
from dishka import AsyncContainer, Provider, Scope, make_async_container
from fastapi import FastAPI

os.environ.update(
    {
        "CACHE__HOST": "cache.invalid",
        "CACHE__PASSWORD": "",
        "RABBITMQ__URL": "amqp://guest:guest@rabbitmq.invalid/",
        "AUTH__URL": "http://auth.invalid",
        "AUTH__CLIENT_SECRET": "test-secret",
        "PROJECTS__URL": "http://projects.invalid",
        "TRACING__ENABLED": "false",
    }
)


class FakeProjectLimiter:
    def __init__(self, allowed: bool) -> None:
        self._allowed = allowed

    async def allow(self, project_id: UUID) -> bool:
        return self._allowed


class AppFactory:
    def __init__(self) -> None:
        self._containers: list[AsyncContainer] = []

    def __call__(
        self, tokens: ApiTokenReader, publisher: Publisher, *, allowed: bool = True
    ) -> FastAPI:
        # Тестовый конфиг устанавливается до первого импорта приложения.
        from src.core.di import providers
        from src.core.dragonfly.limiter import ProjectLimiter
        from src.main import create_app

        overrides = Provider(scope=Scope.APP)
        overrides.provide(lambda: tokens, provides=ApiTokenReader, override=True)
        overrides.provide(lambda: publisher, provides=Publisher, override=True)
        overrides.provide(
            lambda: FakeProjectLimiter(allowed), provides=ProjectLimiter, override=True
        )
        container = make_async_container(*providers, overrides)
        self._containers.append(container)
        return create_app(container)

    async def close(self) -> None:
        for container in reversed(self._containers):
            await container.close()


@pytest.fixture
async def make_app() -> AsyncIterator[AppFactory]:
    factory = AppFactory()
    try:
        yield factory
    finally:
        await factory.close()


@pytest.fixture(autouse=True)
def restrict_network(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    connect = socket.socket.connect
    connect_ex = socket.socket.connect_ex
    integration = request.node.path.is_relative_to(request.config.rootpath / "tests/integration")

    def check(sock: socket.socket, address: tuple[str, int] | str) -> None:
        if sock.family not in {socket.AF_INET, socket.AF_INET6}:
            return
        if integration and isinstance(address, tuple) and address[0] in {"127.0.0.1", "::1"}:
            return
        raise AssertionError("Сетевое подключение вне тестового окружения")

    def guarded_connect(sock: socket.socket, address: tuple[str, int] | str) -> None:
        check(sock, address)
        connect(sock, address)

    def guarded_connect_ex(sock: socket.socket, address: tuple[str, int] | str) -> int:
        check(sock, address)
        return connect_ex(sock, address)

    monkeypatch.setattr(socket.socket, "connect", guarded_connect)
    monkeypatch.setattr(socket.socket, "connect_ex", guarded_connect_ex)
