import asyncio

import httpx
import pytest
from fastapi import APIRouter, FastAPI
from prometheus_client.parser import text_string_to_metric_families

from src.core.observability import setup_app_observability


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
