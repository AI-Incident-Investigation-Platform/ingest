import asyncio
import json
import logging
import time
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime

from fastapi import FastAPI
from fastapi.responses import Response
from fastapi.routing import iter_route_contexts
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.redis import RedisInstrumentor
from opentelemetry.sdk.resources import SERVICE_NAME, SERVICE_VERSION, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from starlette.datastructures import MutableHeaders
from starlette.routing import BaseRoute, Match
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from src.core.config import cfg
from src.core.metrics import HTTP_DURATION, HTTP_REQUESTS, HTTP_REQUESTS_ACTIVE


def trace_id() -> str:
    span_id = trace.get_current_span().get_span_context().trace_id
    return f"{span_id:032x}" if span_id else "0" * 32


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return json.dumps(
            {
                "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
                "level": record.levelname,
                "service_version": cfg.service.version,
                "src": record.name,
                "trace_id": trace_id(),
                "message": record.getMessage(),
            },
            ensure_ascii=False,
        )


def setup_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)


class ObservabilityMiddleware:
    def __init__(self, app: ASGIApp, routes: Sequence[BaseRoute]) -> None:
        self._app = app
        self._routes = tuple(iter_route_contexts(routes))
        self._static = {
            route.path for route in self._routes if route.path and "{" not in route.path
        }

    def _template(self, scope: Scope) -> str:
        path: str = scope["path"]
        if path in self._static:
            return path
        for route in self._routes:
            match, _ = route.matches(scope)
            if match != Match.NONE:
                return route.path or "unmatched"
        return "unmatched"

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in {"/health", "/ready", "/metrics"}:
            await self._app(scope, receive, send)
            return
        current_trace_id = trace_id()
        request_id = current_trace_id if current_trace_id != "0" * 32 else uuid.uuid4().hex
        scope.setdefault("state", {})["request_id"] = request_id
        method = scope["method"]
        start = time.perf_counter()

        status: int | None = None
        fallback = "500"

        async def observe(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)["X-Request-ID"] = request_id
            await send(message)
            if message["type"] == "http.response.start":
                status = message["status"]

        active = HTTP_REQUESTS_ACTIVE.labels(method)
        active.inc()
        try:
            await self._app(scope, receive, observe)
        except asyncio.CancelledError:
            fallback = "cancelled"
            logging.getLogger(__name__).warning(
                "HTTP-запрос отменён, отправленный статус: %s",
                status,
                extra={"event": "http.cancelled", "status_code": status},
            )
            raise
        except Exception as exc:
            logging.getLogger(__name__).error(
                "HTTP-запрос прерван: %s, отправленный статус: %s",
                type(exc).__name__,
                status,
                extra={"event": "http.request", "status_code": status or 500},
            )
            raise
        finally:
            active.dec()
            template = self._template(scope)
            label = str(status) if status is not None else fallback
            HTTP_REQUESTS.labels(method, template, label).inc()
            HTTP_DURATION.labels(method, template).observe(time.perf_counter() - start)


def setup_app_observability(app: FastAPI) -> None:
    app.add_middleware(ObservabilityMiddleware, routes=app.routes)

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


def setup_tracing(app: FastAPI, endpoint: str) -> TracerProvider:
    provider = TracerProvider(
        resource=Resource.create({SERVICE_NAME: "ingest", SERVICE_VERSION: cfg.service.version})
    )
    provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{endpoint.rstrip('/')}/v1/traces"))
    )
    trace.set_tracer_provider(provider)
    FastAPIInstrumentor.instrument_app(
        app,
        tracer_provider=provider,
        excluded_urls="/health,/ready,/metrics",
        exclude_spans=["receive", "send"],
    )
    RedisInstrumentor().instrument(tracer_provider=provider)
    HTTPXClientInstrumentor().instrument(tracer_provider=provider)
    return provider
