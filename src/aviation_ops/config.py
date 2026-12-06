from functools import lru_cache
from pathlib import Path
from typing import Any, Literal, Self
from urllib.parse import quote_plus

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_INSECURE_PROD_PASSWORDS = frozenset({"", "aviation_dev"})
_INSECURE_PROD_MINIO_KEYS = frozenset({"", "minioadmin"})
_INSECURE_PROD_MINIO_SECRETS = frozenset({"", "minioadmin123"})

AdsbProvider = Literal["opensky", "adsb_lol", "airplanes_live", "multi"]
LogFormat = Literal["json", "console"]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Runtime Environment
    app_env: Literal["dev", "prod"] = "dev"

    # PostgreSQL Warehouse
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "aviation_dw"
    postgres_user: str = "aviation"
    postgres_password: str = "aviation_dev"

    # MinIO (S3-Compatible Object Storage)
    minio_endpoint: str = "http://localhost:9000"
    minio_access_key: str = "minioadmin"
    minio_secret_key: str = "minioadmin123"
    minio_bucket: str = "aviation-lake"

    # Target Airspace Bounding Box
    airspace_lamin: float = 0.8
    airspace_lamax: float = 6.5
    airspace_lomin: float = 99.5
    airspace_lomax: float = 104.8
    target_hubs: str = "WMKK,WSSS,WMKP,WMSA"

    # ADS-B Feed Provider & Optional OpenSky OAuth2 Client Credentials
    adsb_provider: AdsbProvider = "opensky"
    opensky_client_id: str | None = None
    opensky_client_secret: str | None = None
    opensky_token_url: str = (
        "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
    )
    adsb_lol_base_url: str = "https://api.adsb.lol"
    airplanes_live_base_url: str = "https://api.airplanes.live"

    # Partitioning, Structured Logging, Prometheus Metrics & Anomaly Alerting
    partition_days_ahead: int = Field(default=7, ge=1, le=90)
    log_format: LogFormat = "json"
    log_level: str = "INFO"
    metrics_enabled: bool = True
    metrics_port: int = Field(default=9108, ge=1, le=65535)
    quarantine_spike_threshold: float = Field(default=0.05, ge=0.0, le=1.0)
    zero_row_daytime_threshold: int = Field(default=3, ge=1, le=100)
    alert_webhook_url: str | None = None

    # dbt Project Directory (overridable via DBT_PROJECT_DIR for wheel/container deployments)
    dbt_project_dir: Path | None = None

    @field_validator("app_env", "adsb_provider", "log_format", mode="before")
    @classmethod
    def normalize_enum_str(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator(
        "opensky_client_id",
        "opensky_client_secret",
        "alert_webhook_url",
        mode="before",
    )
    @classmethod
    def empty_str_to_none(cls, value: Any) -> str | None:
        if value is None:
            return None
        cleaned = str(value).strip()
        return cleaned if cleaned else None

    @model_validator(mode="after")
    def validate_prod_secrets(self) -> Self:
        if self.app_env != "prod":
            return self

        insecure_fields: list[str] = []
        if self.postgres_password.strip() in _INSECURE_PROD_PASSWORDS:
            insecure_fields.append("POSTGRES_PASSWORD")
        if self.minio_access_key.strip() in _INSECURE_PROD_MINIO_KEYS:
            insecure_fields.append("MINIO_ACCESS_KEY")
        if self.minio_secret_key.strip() in _INSECURE_PROD_MINIO_SECRETS:
            insecure_fields.append("MINIO_SECRET_KEY")

        if insecure_fields:
            joined = ", ".join(insecure_fields)
            raise ValueError(
                f"Refusing to start with default or empty credentials in APP_ENV='prod': {joined}"
            )
        return self

    @property
    def has_opensky_oauth2(self) -> bool:
        return bool(self.opensky_client_id and self.opensky_client_secret)

    @property
    def target_hub_list(self) -> list[str]:
        return [hub.strip().upper() for hub in self.target_hubs.split(",") if hub.strip()]

    @property
    def resolved_dbt_project_dir(self) -> Path:
        if self.dbt_project_dir is not None:
            return self.dbt_project_dir.expanduser().resolve()
        cwd_candidate = Path.cwd() / "dbt_aviation"
        if cwd_candidate.is_dir():
            return cwd_candidate.resolve()
        return Path(__file__).resolve().parents[2] / "dbt_aviation"

    @property
    def postgres_dsn(self) -> str:
        encoded_user = quote_plus(self.postgres_user)
        encoded_password = quote_plus(self.postgres_password)
        return (
            f"postgresql://{encoded_user}:{encoded_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
