from collections.abc import AsyncIterator

import httpx
from aiip_kit.api_tokens.reader import ApiTokenReader, DragonflyApiTokenReader
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from dishka import Provider, Scope, provide
from redis.asyncio import Redis

from src.core.config import cfg


class ProjectTokensProvider(Provider):
    scope = Scope.APP

    @provide
    async def http(self) -> AsyncIterator[httpx.AsyncClient]:
        async with httpx.AsyncClient(timeout=cfg.projects.timeout) as http:
            yield http

    @provide
    def service_tokens(self, http: httpx.AsyncClient) -> AuthServiceTokenProvider:
        return AuthServiceTokenProvider(
            http,
            cfg.auth.url,
            cfg.auth.client_id,
            cfg.auth.client_secret,
            timeout_seconds=cfg.auth.timeout,
        )

    @provide
    def token_reader(
        self, redis: Redis, http: httpx.AsyncClient, service_tokens: AuthServiceTokenProvider
    ) -> ApiTokenReader:
        return DragonflyApiTokenReader(
            redis,
            http,
            cfg.projects.url,
            lambda: service_tokens.token("projects", ["projects.tokens.read"]),
        )
