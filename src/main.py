import asyncio
import gc
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager, suppress

import uvicorn
from dishka import AsyncContainer, make_async_container
from dishka.integrations.fastapi import setup_dishka
from fastapi import FastAPI
from opentelemetry.sdk.trace import TracerProvider

from src.api import router
from src.api.exc.handler import ApiErrorHandler
from src.api.health.router import router as health_router
from src.core.config import cfg
from src.core.di import providers
from src.core.observability import setup_app_observability, setup_logging, setup_tracing
from src.core.token_usage import TokenUsage


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    container: AsyncContainer = app.state.dishka_container
    async with AsyncExitStack() as cleanup:
        tracer_provider: TracerProvider | None = app.state.tracer_provider
        if tracer_provider is not None:
            cleanup.callback(tracer_provider.shutdown)
        cleanup.push_async_callback(container.close)

        if missing := cfg.missing_required():
            raise RuntimeError(f"Отсутствуют настройки: {', '.join(missing)}")
        setup_logging()
        token_usage = await container.get(TokenUsage)
        usage_worker = asyncio.create_task(token_usage.run(), name="token-usage")
        try:
            gc.collect()
            gc.freeze()
            yield
        finally:
            usage_worker.cancel()
            with suppress(asyncio.CancelledError):
                await usage_worker


def create_app(container: AsyncContainer) -> FastAPI:
    app = FastAPI(title="AIIP ingest", version=cfg.service.version, lifespan=lifespan)
    app.state.tracer_provider = None
    setup_dishka(container, app)
    setup_app_observability(app)
    app.include_router(router)
    app.include_router(health_router)
    ApiErrorHandler.register(app)
    return app


app = create_app(make_async_container(*providers))
if cfg.tracing.enabled and cfg.tracing.otlp_endpoint:
    app.state.tracer_provider = setup_tracing(app, cfg.tracing.otlp_endpoint)


def main() -> None:
    uvicorn.run(
        "src.main:app",
        lifespan="on",
        host=cfg.service.bind_host,
        port=cfg.service.port,
        loop="uvloop",
        http="httptools",
        workers=1,
    )


if __name__ == "__main__":
    main()
