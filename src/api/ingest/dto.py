from dataclasses import dataclass
from datetime import datetime
from uuid import UUID


@dataclass(frozen=True)
class ScopedFact:
    project_id: UUID
    environment_id: UUID
    payload: dict[str, object]


@dataclass(frozen=True)
class AlertmanagerFact:
    fingerprint: str
    started_at: datetime
    status: str
    payload: dict[str, object]


@dataclass(frozen=True)
class AlertmanagerBatch:
    receiver: str
    alerts: tuple[AlertmanagerFact, ...]
