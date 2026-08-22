"""Application settings, loaded from the environment."""

from functools import lru_cache
from typing import Any, Literal
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.services.targets import normalize_origin

#: Query parameters libpq understands but asyncpg does not. A hosted DSN such
#: as Neon's carries `?sslmode=require&channel_binding=require`, which asyncpg
#: would receive as unexpected keyword arguments and reject at startup.
LIBPQ_ONLY_QUERY_PARAMS = frozenset(
    {
        "sslmode",
        "channel_binding",
        "sslrootcert",
        "sslcert",
        "sslkey",
        "gssencmode",
        "target_session_attrs",
        "connect_timeout",
        "options",
    }
)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    project_name: str = "webhook-relay"
    environment: Literal["local", "test", "production"] = "local"

    database_url: str = "postgresql+asyncpg://relay:relay@localhost:5432/relay"
    db_echo: bool = False

    redis_url: str = "redis://localhost:6379/0"

    api_key: str = Field(
        default="dev-key-change-me",
        description="Shared key required in X-API-Key. Override in production.",
    )

    allowed_target_origins: str = Field(
        default="",
        description=(
            "Comma-separated origins a subscription may target, e.g. "
            "'https://relay.example'. Empty means no restriction. Set this "
            "wherever the API key is public, or the service is an open proxy."
        ),
    )

    # Delivery policy. See the spec's retry semantics section.
    max_attempts: int = 5
    backoff_cap_seconds: int = 60
    delivery_timeout_seconds: float = 10.0
    stall_timeout_seconds: int = 300

    @field_validator("database_url")
    @classmethod
    def normalize_database_url(cls, value: str) -> str:
        """Point the DSN at the async driver, leaving its query string intact."""
        if value.startswith("postgres://"):
            value = value.replace("postgres://", "postgresql://", 1)
        if value.startswith("postgresql://"):
            value = value.replace("postgresql://", "postgresql+asyncpg://", 1)
        return value

    @property
    def target_origin_allowlist(self) -> tuple[str, ...]:
        """The parsed allowlist, normalized so comparison is origin-to-origin.

        A plain comma-separated string rather than a list field: this is typed
        into a hosting dashboard by hand, and pydantic-settings would want JSON
        for a list, which is a quoting hazard for no benefit.
        """
        parsed = (
            normalize_origin(entry) for entry in self.allowed_target_origins.split(",")
        )
        return tuple(origin for origin in parsed if origin)

    @property
    def is_sqlite(self) -> bool:
        return self.database_url.startswith("sqlite")

    @property
    def sync_database_url(self) -> str:
        """The same database, addressed by a synchronous driver.

        Celery tasks are ordinary functions, so the worker uses psycopg rather
        than asyncpg. Deriving it here means one environment variable still
        configures both processes.
        """
        return self.database_url.replace(
            "postgresql+asyncpg://", "postgresql+psycopg://", 1
        ).replace("sqlite+aiosqlite://", "sqlite://", 1)

    @property
    def sqlalchemy_url(self) -> str:
        """The async DSN with libpq-only query parameters removed."""
        if self.is_sqlite:
            return self.database_url
        parts = urlsplit(self.database_url)
        kept = [
            (key, val)
            for key, val in parse_qsl(parts.query, keep_blank_values=True)
            if key not in LIBPQ_ONLY_QUERY_PARAMS
        ]
        return urlunsplit(parts._replace(query=urlencode(kept)))

    @property
    def database_connect_args(self) -> dict[str, Any]:
        """asyncpg connect arguments implied by the DSN."""
        if self.is_sqlite:
            return {}
        parts = urlsplit(self.database_url)
        query = dict(parse_qsl(parts.query))
        args: dict[str, Any] = {}
        sslmode = query.get("sslmode")
        if sslmode and sslmode != "disable":
            args["ssl"] = sslmode
        elif parts.hostname and parts.hostname.endswith(".neon.tech"):
            args["ssl"] = "require"
        if parts.hostname and "-pooler" in parts.hostname:
            # Transaction-mode poolers cannot hold asyncpg's prepared statements.
            args["statement_cache_size"] = 0
        return args


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
