from fastapi import APIRouter

from src.api.ingest.router import router as ingest_router

router = APIRouter(prefix="/api")
router.include_router(ingest_router)
