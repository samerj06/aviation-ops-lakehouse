from pathlib import Path

import pytest
from pydantic import ValidationError

from aviation_ops.config import Settings

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_postgres_dsn_url_encodes_special_character_credentials() -> None:
    cfg = Settings(
        _env_file=None,
        postgres_user="svc@aviation:ops",
        postgres_password="p@ss:w/rd?#%&+!=",
        postgres_host="db.internal",
        postgres_port=5433,
        postgres_db="aviation_dw",
    )
    assert cfg.postgres_dsn == (
        "postgresql://svc%40aviation%3Aops:p%40ss%3Aw%2Frd%3F%23%25%26%2B%21%3D"
        "@db.internal:5433/aviation_dw"
    )


def test_prod_app_env_rejects_default_or_blank_secrets() -> None:
    with pytest.raises(ValidationError, match="POSTGRES_PASSWORD"):
        Settings(
            _env_file=None,
            app_env="prod",
            postgres_password="aviation_dev",
            minio_access_key="prod-access-key",
            minio_secret_key="prod-secret-key-987654",
        )

    with pytest.raises(ValidationError, match="MINIO_ACCESS_KEY"):
        Settings(
            _env_file=None,
            app_env="prod",
            postgres_password="strong-db-password",
            minio_access_key="minioadmin",
            minio_secret_key="prod-secret-key-987654",
        )

    with pytest.raises(ValidationError, match="MINIO_SECRET_KEY"):
        Settings(
            _env_file=None,
            app_env="PROD",  # type: ignore[arg-type]
            postgres_password="strong-db-password",
            minio_access_key="prod-access-key",
            minio_secret_key="   ",
        )


def test_prod_app_env_accepts_non_default_secrets() -> None:
    cfg = Settings(
        _env_file=None,
        app_env="prod",
        postgres_password="strong-rotated-password#2026",
        minio_access_key="AKIAIOSFODNN7EXAMPLE",
        minio_secret_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    )
    assert cfg.app_env == "prod"
    assert "%23" in cfg.postgres_dsn


def test_docker_compose_pins_digests_and_quotes_minio_credentials() -> None:
    compose_text = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert ":latest-dev\n" not in compose_text
    assert compose_text.count("@sha256:") >= 3
    assert '"$$MINIO_ACCESS_KEY"' in compose_text
    assert '"$$MINIO_SECRET_KEY"' in compose_text
