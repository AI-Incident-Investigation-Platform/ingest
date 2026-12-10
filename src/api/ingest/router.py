from functools import partial

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Request, status

from src.api.ingest.parser import IngestBodyParser
from src.api.ingest.schemas import AlertmanagerAck, IngestAck
from src.api.ingest.service import IngestService

router = APIRouter(prefix="/v1/ingest", tags=["ingest"], route_class=DishkaRoute)


@router.post("/alerts", response_model=IngestAck, status_code=status.HTTP_202_ACCEPTED)
async def ingest_alert(request: Request, service: FromDishka[IngestService]) -> IngestAck:
    receipt = await service.alert(
        request.headers.get("X-Ingest-Key"), partial(IngestBodyParser.alert, request)
    )
    return IngestAck(receipt_id=receipt)


@router.post("/alertmanager", response_model=AlertmanagerAck, status_code=status.HTTP_202_ACCEPTED)
async def ingest_alertmanager(
    request: Request, service: FromDishka[IngestService]
) -> AlertmanagerAck:
    receipts = await service.alertmanager(
        request.headers.get("X-Ingest-Key"), partial(IngestBodyParser.alertmanager, request)
    )
    return AlertmanagerAck(receipt_ids=list(receipts))


@router.post("/deployments", response_model=IngestAck, status_code=status.HTTP_202_ACCEPTED)
async def ingest_deployment(request: Request, service: FromDishka[IngestService]) -> IngestAck:
    receipt = await service.deployment(
        request.headers.get("X-Ingest-Key"), partial(IngestBodyParser.deployment, request)
    )
    return IngestAck(receipt_id=receipt)
