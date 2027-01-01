from aiip_kit.errors import DependencyUnavailableError
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from src.api.exc.ingest import BodyTooLargeError
from src.core.errors import (
    DomainError,
    ForbiddenError,
    RateLimitedError,
    RuleViolationError,
    UnauthenticatedError,
)


class ApiErrorHandler:
    @classmethod
    def register(cls, app: FastAPI) -> None:
        app.add_exception_handler(DomainError, cls.domain_error)
        app.add_exception_handler(DependencyUnavailableError, cls.dependency_error)

    @staticmethod
    async def domain_error(request: Request, exc: Exception) -> JSONResponse:
        assert isinstance(exc, DomainError)
        headers = None
        match exc:
            case UnauthenticatedError():
                status = 401
            case ForbiddenError():
                status = 403
            case BodyTooLargeError():
                status = 413
            case RuleViolationError():
                status = 422
            case RateLimitedError(retry_after_seconds=retry_after_seconds):
                status = 429
                headers = {"Retry-After": str(retry_after_seconds)}
            case _:
                raise exc
        return JSONResponse(
            {
                "error": {
                    "code": exc.code,
                    "message": exc.message,
                    "request_id": request.state.request_id,
                }
            },
            status_code=status,
            headers=headers,
        )

    @staticmethod
    async def dependency_error(request: Request, exc: Exception) -> JSONResponse:
        return JSONResponse(
            {
                "error": {
                    "code": "ingest.dependency_unavailable",
                    "message": "Зависимость недоступна",
                    "request_id": getattr(request.state, "request_id", None),
                }
            },
            status_code=503,
        )
