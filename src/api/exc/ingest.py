from src.core.errors import (
    DomainError,
    ForbiddenError,
    RateLimitedError,
    RuleViolationError,
    UnauthenticatedError,
)


class MissingKeyError(UnauthenticatedError):
    code = "ingest.invalid_key"
    message = "Ключ приёма не указан"


class InvalidKeyError(UnauthenticatedError):
    code = "ingest.invalid_key"
    message = "Ключ приёма недействителен"


class ScopeDeniedError(ForbiddenError):
    code = "ingest.scope_denied"
    message = "У ключа нет нужного права"


class BodyTooLargeError(DomainError):
    code = "ingest.body_too_large"
    message = "Тело запроса превышает 256 КиБ"


class InvalidBodyError(RuleViolationError):
    code = "request.invalid"
    message = "Неверный формат запроса"


class ProjectMismatchError(RuleViolationError):
    code = "ingest.project_mismatch"
    message = "Проект не соответствует ключу"


class EnvironmentMismatchError(RuleViolationError):
    code = "ingest.environment_mismatch"
    message = "Окружение не соответствует ключу"


class MissingEnvironmentError(RuleViolationError):
    code = "ingest.environment_mismatch"
    message = "Ключ не привязан к окружению"


class ProjectRateLimitedError(RateLimitedError):
    code = "ingest.rate_limited"
    message = "Лимит запросов превышен"


class AlertQueueFullError(RateLimitedError):
    code = "ingest.queue_full"
    message = "Очередь алертов переполнена"
