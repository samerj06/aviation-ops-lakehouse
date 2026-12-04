from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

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

    # dbt Project Directory (overridable via DBT_PROJECT_DIR for wheel/container deployments)
    dbt_project_dir: Path | None = None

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
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
