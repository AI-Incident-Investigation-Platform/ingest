class DomainError(Exception):
    code: str
    message: str


class UnauthenticatedError(DomainError):
    pass


class ForbiddenError(DomainError):
    pass


class RuleViolationError(DomainError):
    pass


class RateLimitedError(DomainError):
    def __init__(self, retry_after_seconds: int) -> None:
        super().__init__(self.message)
        self.retry_after_seconds = retry_after_seconds
