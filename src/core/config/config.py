import tomllib
from pathlib import Path
from typing import ClassVar
from urllib.parse import quote

from pydantic import BaseModel, Field
from pydantic_settings import (
    BaseSettings,
    EnvSettingsSource,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    TomlConfigSettingsSource,
)

BASE_DIR = Path(__file__).resolve().parents[3]


class Service(BaseModel):
    version: ClassVar[str] = tomllib.loads(
        (BASE_DIR / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]["version"]
    name: str = "ingest"
    port: int = 8005
    bind_host: str = "127.0.0.1"


class Cache(BaseModel):
    host: str = ""
    port: int = 6379
    password: str = ""
    db: int = 0
    timeout: float = Field(default=2.0, gt=0)

    @property
    def url(self) -> str:
        credentials = f"default:{quote(self.password, safe='')}@" if self.password else ""
        return f"redis://{credentials}{self.host}:{self.port}/{self.db}"


class Rabbitmq(BaseModel):
    url: str = ""
    alertmanager_window: int = Field(default=8, ge=1, le=50)


class Projects(BaseModel):
    url: str = "http://projects.apps:8003"
    timeout: float = Field(default=5, gt=0)


class Auth(BaseModel):
    url: str = "http://auth.apps:8001"
    client_id: str = "ingest"
    client_secret: str = ""
    timeout: float = Field(default=2.0, gt=0)


class TokenUsageConfig(BaseModel):
    max_tokens: int = Field(default=10_000, gt=0)
    flush_interval: float = Field(default=60, gt=0)


class Tracing(BaseModel):
    enabled: bool = True
    otlp_endpoint: str = ""


class Config(BaseSettings):
    model_config = SettingsConfigDict(
        extra="ignore",
        env_nested_delimiter="__",
    )

    service: Service = Field(default_factory=Service)
    cache: Cache = Field(default_factory=Cache)
    rabbitmq: Rabbitmq = Field(default_factory=Rabbitmq)
    projects: Projects = Field(default_factory=Projects)
    auth: Auth = Field(default_factory=Auth)
    token_usage: TokenUsageConfig = Field(default_factory=TokenUsageConfig)
    tracing: Tracing = Field(default_factory=Tracing)

    def missing_required(self) -> list[str]:
        required = {
            "cache.host": self.cache.host,
            "rabbitmq.url": self.rabbitmq.url,
            "auth.client_secret": self.auth.client_secret,
        }
        if self.tracing.enabled:
            required["tracing.otlp_endpoint"] = self.tracing.otlp_endpoint
        return [key for key, value in required.items() if not value]

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        path = Path(__file__).parents[3] / "config.toml"
        sources: list[PydanticBaseSettingsSource] = [EnvSettingsSource(settings_cls)]
        if path.exists():
            sources.append(TomlConfigSettingsSource(settings_cls, toml_file=path))
        return tuple(sources)
