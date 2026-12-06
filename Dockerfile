# syntax=docker/dockerfile:1
FROM ghcr.io/astral-sh/uv:0.6.6-python3.11-bookworm-slim AS builder

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app

# 1. Cache third-party dependencies separately from project source
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

# 2. Copy project source, Prefect config, dbt project, dashboard, scripts & replay seed
COPY README.md prefect.yaml ./
COPY src ./src
COPY dbt_aviation ./dbt_aviation
COPY dashboard ./dashboard
COPY scripts ./scripts
COPY data ./data
RUN uv sync --frozen --no-dev


FROM python:3.11-slim-bookworm AS runtime

RUN useradd --create-home --shell /bin/bash appuser \
    && mkdir -p /home/appuser/.prefect /var/lib/prefect \
    && chown -R appuser:appuser /home/appuser /var/lib/prefect

WORKDIR /app
COPY --from=builder --chown=appuser:appuser /app /app

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    DBT_PROJECT_DIR="/app/dbt_aviation" \
    PREFECT_HOME="/home/appuser/.prefect"

EXPOSE 4200 8501 9108

USER appuser
