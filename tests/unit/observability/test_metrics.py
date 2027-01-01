import asyncio

import httpx
import pytest
from fastapi import APIRouter, FastAPI
from prometheus_client.parser import text_string_to_metric_families
from starlette.types import Message, Receive, Scope, Send

from src.core.observability import JsonFormatter, setup_app_observability


@pytest.mark.case(id="ING-016")
@pytest.mark.parametrize(("fail", "status"), [(False, 200), (True, 500)])
async def test_active_requests_metric(fail: bool, status: int) -> None:
    app = FastAPI()
    setup_app_observability(app)
    entered = asyncio.Event()
    release = asyncio.Event()

    @app.post("/in-flight")
    async def in_flight() -> None:
        entered.set()
        await release.wait()
        if fail:
            raise RuntimeError("Ошибка запроса")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app, raise_app_exceptions=False), base_url="http://test"
    ) as client:

        async def active_requests() -> dict[str, float]:
            metrics = await client.get("/metrics")
            return {
                sample.labels["method"]: sample.value
                for metric in text_string_to_metric_families(metrics.text)
                if metric.name == "http_requests_active"
                for sample in metric.samples
            }

        pending = asyncio.create_task(client.post("/in-flight"))
        try:
            await asyncio.wait_for(entered.wait(), timeout=2)
            active = await active_requests()
            assert active["POST"] == 1
            assert active.get("GET", 0) == 0
        finally:
            release.set()
            response = await pending

        assert response.status_code == status
        assert (await active_requests())["POST"] == 0


@pytest.mark.case(id="ING-017")
async def test_request_metrics_use_full_route_template() -> None:
    app = FastAPI()
    setup_app_observability(app)
    router = APIRouter(prefix="/v1")

    @router.get("/examples/{example_id}")
    async def example(example_id: str) -> str:
        return example_id

    app.include_router(router, prefix="/api")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        assert (await client.get("/api/v1/examples/123")).status_code == 200
        metrics = await client.get("/metrics")

    labels = 'method="GET",path="/api/v1/examples/{example_id}"'
    assert f'http_requests_total{{{labels},status="200"}} 1.0' in metrics.text
    assert f"http_request_duration_seconds_count{{{labels}}} 1.0" in metrics.text


@pytest.mark.case(id="ING-020")
@pytest.mark.parametrize("stage", ["before", "start", "body"])
@pytest.mark.parametrize("cancel", [True, False])
async def test_interrupted_response(
    stage: str, cancel: bool, caplog: pytest.LogCaptureFixture
) -> None:
    api = FastAPI()
    setup_app_observability(api)
    failure = asyncio.CancelledError() if cancel else RuntimeError("sensitive")

    @api.post("/cut/{item}", status_code=202)
    async def operation() -> None:
        if stage == "before":
            raise failure

    async def interrupt(scope: Scope, receive: Receive, send: Send) -> None:
        async def cut(message: Message) -> None:
            if scope["method"] == "POST" and message["type"] == f"http.response.{stage}":
                raise failure
            await send(message)

        await api(scope, receive, cut)

    caplog.set_level("INFO", logger="src.core.observability")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=interrupt), base_url="http://test"
    ) as client:
        before = (await client.get("/metrics")).text
        with pytest.raises(type(failure)) as caught:
            await client.post("/cut/sensitive")
        assert caught.value is failure
        after = (await client.get("/metrics")).text
    status = "202" if stage == "body" else "cancelled" if cancel else "500"
    labels = 'method="POST",path="/cut/{item}"'
    key = f'http_requests_total{{{labels},status="{status}"}} '

    def count(data: str) -> float:
        return next((float(row[len(key) :]) for row in data.splitlines() if row.startswith(key)), 0)

    assert count(after) == count(before) + 1
    assert 'http_requests_active{method="POST"} 0.0' in after
    (record,) = [r for r in caplog.records if r.name == "src.core.observability"]
    rendered = JsonFormatter().format(record)
    assert "sensitive" not in rendered
    assert ("отменён" if cancel else "RuntimeError") in rendered
