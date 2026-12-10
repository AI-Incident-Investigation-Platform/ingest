from dishka import Provider, Scope, provide

from src.api.health.service import HealthService
from src.api.ingest.service import IngestService


class ApiProvider(Provider):
    scope = Scope.REQUEST

    ingest = provide(IngestService)
    health = provide(HealthService)
