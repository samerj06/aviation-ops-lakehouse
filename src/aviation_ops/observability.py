import contextlib
import http.server
import json
import logging
import socket
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import prometheus_client
import psycopg
import structlog

from aviation_ops.config import Settings, get_settings

METRICS_TABLE_DDL: tuple[str, ...] = (
    "CREATE SCHEMA IF NOT EXISTS raw;",
    """
    CREATE TABLE IF NOT EXISTS raw.pipeline_run_metrics (
        metric_id BIGSERIAL PRIMARY KEY,
        run_id VARCHAR(64) NOT NULL,
        component VARCHAR(32) NOT NULL,
        provider VARCHAR(32),
        status VARCHAR(16) NOT NULL,
        api_latency_ms DOUBLE PRECISION,
        rows_valid INTEGER NOT NULL DEFAULT 0,
        rows_quarantined INTEGER NOT NULL DEFAULT 0,
        quarantine_rate DOUBLE PRECISION NOT NULL DEFAULT 0.0,
        rows_read INTEGER NOT NULL DEFAULT 0,
        rows_inserted INTEGER NOT NULL DEFAULT 0,
        copy_duration_ms DOUBLE PRECISION,
        copy_rows_per_sec DOUBLE PRECISION,
        dbt_build_ms DOUBLE PRECISION,
        source_freshness_ok BOOLEAN,
        alert_triggered BOOLEAN NOT NULL DEFAULT FALSE,
        alert_reasons TEXT,
        error_message TEXT,
        recorded_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    """,
    (
        "CREATE INDEX IF NOT EXISTS idx_pipeline_run_metrics_recorded_at "
        "ON raw.pipeline_run_metrics (recorded_at_utc DESC);"
    ),
    (
        "CREATE INDEX IF NOT EXISTS idx_pipeline_run_metrics_component_recorded_at "
        "ON raw.pipeline_run_metrics (component, recorded_at_utc DESC);"
    ),
)

METRICS_REGISTRY = prometheus_client.CollectorRegistry(auto_describe=True)

INGESTION_BATCHES_TOTAL = prometheus_client.Counter(
    "aviation_ingestion_batches_total",
    "Total ingestion batches processed by source, provider, and status.",
    labelnames=("source", "provider", "status"),
    registry=METRICS_REGISTRY,
)
INGESTION_ROWS_VALID_TOTAL = prometheus_client.Counter(
    "aviation_ingestion_rows_valid_total",
    "Total validated records emitted to Bronze storage.",
    labelnames=("source",),
    registry=METRICS_REGISTRY,
)
INGESTION_ROWS_QUARANTINED_TOTAL = prometheus_client.Counter(
    "aviation_ingestion_rows_quarantined_total",
    "Total malformed records routed to dead-letter quarantine.",
    labelnames=("source",),
    registry=METRICS_REGISTRY,
)
INGESTION_QUARANTINE_RATIO = prometheus_client.Gauge(
    "aviation_ingestion_quarantine_ratio",
    "Latest batch quarantine ratio (0.0 to 1.0) by source.",
    labelnames=("source",),
    registry=METRICS_REGISTRY,
)
API_REQUEST_LATENCY_MS = prometheus_client.Histogram(
    "aviation_api_request_latency_ms",
    "Upstream aviation API fetch latency in milliseconds.",
    labelnames=("source", "provider"),
    buckets=(25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0, 20000.0),
    registry=METRICS_REGISTRY,
)
CONSECUTIVE_ZERO_ROW_POLLS = prometheus_client.Gauge(
    "aviation_consecutive_zero_row_polls",
    "Consecutive daytime zero-row polls observed per source.",
    labelnames=("source",),
    registry=METRICS_REGISTRY,
)
LOADER_ROWS_READ_TOTAL = prometheus_client.Counter(
    "aviation_loader_rows_read_total",
    "Total Bronze Parquet rows read by PostgreSQL raw loader.",
    labelnames=("table",),
    registry=METRICS_REGISTRY,
)
LOADER_ROWS_INSERTED_TOTAL = prometheus_client.Counter(
    "aviation_loader_rows_inserted_total",
    "Total net-new or upserted rows written into PostgreSQL raw tables.",
    labelnames=("table",),
    registry=METRICS_REGISTRY,
)
LOADER_COPY_DURATION_MS = prometheus_client.Histogram(
    "aviation_loader_copy_duration_ms",
    "PostgreSQL bulk CSV COPY load duration in milliseconds.",
    labelnames=("table",),
    buckets=(5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0),
    registry=METRICS_REGISTRY,
)
LOADER_COPY_ROWS_PER_SEC = prometheus_client.Gauge(
    "aviation_loader_copy_rows_per_sec",
    "Latest PostgreSQL bulk CSV COPY throughput in rows per second.",
    labelnames=("table",),
    registry=METRICS_REGISTRY,
)
DBT_BUILD_DURATION_MS = prometheus_client.Gauge(
    "aviation_dbt_build_duration_ms",
    "Duration of the most recent dbt build execution in milliseconds.",
    registry=METRICS_REGISTRY,
)
DBT_SOURCE_FRESHNESS_OK = prometheus_client.Gauge(
    "aviation_dbt_source_freshness_ok",
    "1 if the latest dbt source freshness check passed, 0 if stale.",
    registry=METRICS_REGISTRY,
)
ALERTS_DISPATCHED_TOTAL = prometheus_client.Counter(
    "aviation_alerts_dispatched_total",
    "Total operational anomaly alerts triggered by alert type.",
    labelnames=("alert_type",),
    registry=METRICS_REGISTRY,
)

_STATE_LOCK = threading.Lock()
_LOGGING_CONFIGURED = False
_ZERO_ROW_STREAKS: dict[str, int] = {}
_DB_UNREACHABLE_UNTIL: dict[tuple[str, int], float] = {}
_ACTIVE_METRICS_SERVER: http.server.ThreadingHTTPServer | None = None


def configure_logging(*, json_output: bool = True, log_level: str = "INFO") -> None:
    """Configure structlog for structured JSON or console operational logging."""
    global _LOGGING_CONFIGURED
    level_num = getattr(logging, log_level.strip().upper(), logging.INFO)
    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=level_num,
    )

    renderer: Any = (
        structlog.processors.JSONRenderer()
        if json_output
        else structlog.dev.ConsoleRenderer()
    )
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.stdlib.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(level_num),
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=False,
    )
    with _STATE_LOCK:
        _LOGGING_CONFIGURED = True


def get_logger(name: str) -> Any:
    """Return a structured logger auto-initialized with current environment settings."""
    if not _LOGGING_CONFIGURED:
        cfg = get_settings()
        configure_logging(
            json_output=cfg.log_format == "json",
            log_level=cfg.log_level,
        )
    return structlog.get_logger(logger_name=name)


def reset_observability_state() -> None:
    """Clear in-memory streak counters and DB circuit-breaker cache for isolated unit tests."""
    with _STATE_LOCK:
        _ZERO_ROW_STREAKS.clear()
        _DB_UNREACHABLE_UNTIL.clear()


def _is_postgres_reachable(settings: Settings) -> bool:
    """Fast TCP probe with 5-second negative cache so offline unit tests never stall."""
    addr = (settings.postgres_host, settings.postgres_port)
    now_mono = time.monotonic()
    with _STATE_LOCK:
        blocked_until = _DB_UNREACHABLE_UNTIL.get(addr, 0.0)
        if now_mono < blocked_until:
            return False

    try:
        with socket.create_connection(addr, timeout=0.2):
            return True
    except OSError:
        with _STATE_LOCK:
            _DB_UNREACHABLE_UNTIL[addr] = now_mono + 5.0
        return False


def ensure_metrics_table(conn: psycopg.Connection[Any]) -> None:
    """Ensure raw.pipeline_run_metrics and its indexes exist idempotently."""
    with conn.cursor() as cur:
        for stmt in METRICS_TABLE_DDL:
            cur.execute(stmt)


def is_local_daytime(
    obs_utc: datetime,
    *,
    lomin: float,
    lomax: float,
) -> bool:
    """Determine whether obs_utc falls inside local commercial daytime (06:00-22:00 solar time)."""
    ts_utc = obs_utc.astimezone(UTC) if obs_utc.tzinfo is not None else obs_utc.replace(tzinfo=UTC)
    center_lon = (lomin + lomax) / 2.0
    solar_offset_hours = round(center_lon / 15.0)
    local_dt = ts_utc + timedelta(hours=solar_offset_hours)
    return 6 <= local_dt.hour < 22


def dispatch_alert(
    *,
    alert_type: str,
    message: str,
    details: dict[str, Any] | None = None,
    settings: Settings | None = None,
) -> bool:
    """Record an anomaly alert in Prometheus/logs and POST to Slack or Discord webhook if set."""
    cfg = settings or get_settings()
    log = get_logger(__name__)
    ALERTS_DISPATCHED_TOTAL.labels(alert_type=alert_type).inc()
    log.warning(
        "pipeline_anomaly_alert",
        alert_type=alert_type,
        message=message,
        details=details or {},
    )

    webhook_url = cfg.alert_webhook_url
    if not webhook_url:
        return False

    formatted = f"[Aviation Ops Alert - {alert_type}] {message}"
    if details:
        formatted = f"{formatted} | {json.dumps(details, default=str)}"

    lower_url = webhook_url.lower()
    payload: dict[str, str] = (
        {"content": formatted}
        if ("discord.com" in lower_url or "discordapp.com" in lower_url)
        else {"text": formatted}
    )

    try:
        with httpx.Client(timeout=5.0) as client:
            resp = client.post(webhook_url, json=payload)
            resp.raise_for_status()
        return True
    except httpx.HTTPError as exc:
        log.error("webhook_alert_delivery_failed", alert_type=alert_type, error=str(exc))
        return False


def _recent_db_zero_row_streak(
    settings: Settings,
    source: str,
    max_lookback: int,
) -> int | None:
    """Query recent raw.pipeline_run_metrics rows so streaks persist across subprocesses."""
    if not _is_postgres_reachable(settings):
        return None
    try:
        with (
            psycopg.connect(settings.postgres_dsn, connect_timeout=1) as conn,
            conn.cursor() as cur,
        ):
            cur.execute(
                "SELECT rows_valid FROM raw.pipeline_run_metrics "
                "WHERE component = %s AND status = 'success' "
                "ORDER BY recorded_at_utc DESC, metric_id DESC LIMIT %s;",
                (source, max_lookback),
            )
            rows = cur.fetchall()
    except psycopg.Error:
        return None

    streak = 0
    for (rows_valid,) in rows:
        if rows_valid == 0:
            streak += 1
        else:
            break
    return streak


def evaluate_ingestion_anomalies(
    *,
    source: str,
    provider: str,
    batch_id: str,
    rows_valid: int,
    rows_quarantined: int,
    poll_ts_utc: datetime | None = None,
    settings: Settings | None = None,
) -> tuple[float, list[str]]:
    """Evaluate quarantine spike (>5%) and consecutive daytime zero-row poll anomalies."""
    cfg = settings or get_settings()
    ts = poll_ts_utc or datetime.now(UTC)
    total_rows = rows_valid + rows_quarantined
    quarantine_rate = (rows_quarantined / total_rows) if total_rows > 0 else 0.0

    triggered_reasons: list[str] = []

    if total_rows > 0 and quarantine_rate > cfg.quarantine_spike_threshold:
        reason = (
            f"{source} quarantine rate {quarantine_rate:.1%} exceeded threshold "
            f"{cfg.quarantine_spike_threshold:.1%} ({rows_quarantined}/{total_rows} rows)"
        )
        triggered_reasons.append(reason)
        dispatch_alert(
            alert_type="quarantine_spike",
            message=reason,
            details={
                "source": source,
                "provider": provider,
                "batch_id": batch_id,
                "rows_valid": rows_valid,
                "rows_quarantined": rows_quarantined,
                "quarantine_rate": round(quarantine_rate, 4),
            },
            settings=cfg,
        )

    daytime = is_local_daytime(ts, lomin=cfg.airspace_lomin, lomax=cfg.airspace_lomax)
    if rows_valid == 0 and daytime:
        prior_db = _recent_db_zero_row_streak(cfg, source, cfg.zero_row_daytime_threshold)
        with _STATE_LOCK:
            mem_next = _ZERO_ROW_STREAKS.get(source, 0) + 1
            streak = max(mem_next, (prior_db + 1) if prior_db is not None else mem_next)
            _ZERO_ROW_STREAKS[source] = streak
    elif rows_valid > 0:
        with _STATE_LOCK:
            _ZERO_ROW_STREAKS[source] = 0
            streak = 0
    else:
        with _STATE_LOCK:
            streak = _ZERO_ROW_STREAKS.get(source, 0)

    CONSECUTIVE_ZERO_ROW_POLLS.labels(source=source).set(float(streak))

    if rows_valid == 0 and daytime and streak >= cfg.zero_row_daytime_threshold:
        zero_reason = (
            f"{source} returned 0 valid rows for {streak} consecutive daytime polls "
            f"(threshold={cfg.zero_row_daytime_threshold})"
        )
        triggered_reasons.append(zero_reason)
        dispatch_alert(
            alert_type="consecutive_zero_row_daytime_polls",
            message=zero_reason,
            details={
                "source": source,
                "provider": provider,
                "batch_id": batch_id,
                "consecutive_polls": streak,
            },
            settings=cfg,
        )

    return quarantine_rate, triggered_reasons


def record_ingestion_batch_metrics(
    *,
    source: str,
    provider: str,
    batch_id: str,
    status: str,
    api_latency_ms: float,
    rows_valid: int,
    rows_quarantined: int,
    poll_ts_utc: datetime | None = None,
    error_message: str | None = None,
    settings: Settings | None = None,
) -> None:
    """Record Prometheus SLIs, evaluate ingestion anomalies, and persist to PostgreSQL."""
    cfg = settings or get_settings()
    INGESTION_BATCHES_TOTAL.labels(source=source, provider=provider, status=status).inc()
    API_REQUEST_LATENCY_MS.labels(source=source, provider=provider).observe(
        max(api_latency_ms, 0.0)
    )

    if rows_valid > 0:
        INGESTION_ROWS_VALID_TOTAL.labels(source=source).inc(rows_valid)
    if rows_quarantined > 0:
        INGESTION_ROWS_QUARANTINED_TOTAL.labels(source=source).inc(rows_quarantined)

    quarantine_rate = 0.0
    alert_reasons: list[str] = []
    if status == "success":
        quarantine_rate, alert_reasons = evaluate_ingestion_anomalies(
            source=source,
            provider=provider,
            batch_id=batch_id,
            rows_valid=rows_valid,
            rows_quarantined=rows_quarantined,
            poll_ts_utc=poll_ts_utc,
            settings=cfg,
        )
    INGESTION_QUARANTINE_RATIO.labels(source=source).set(quarantine_rate)

    record_run_metric(
        run_id=batch_id,
        component=source,
        provider=provider,
        status=status,
        api_latency_ms=api_latency_ms,
        rows_valid=rows_valid,
        rows_quarantined=rows_quarantined,
        quarantine_rate=quarantine_rate,
        alert_triggered=bool(alert_reasons),
        alert_reasons="; ".join(alert_reasons) if alert_reasons else None,
        error_message=error_message,
        settings=cfg,
    )


def record_loader_table_metrics(
    *,
    table_name: str,
    rows_read: int,
    rows_inserted: int,
    copy_duration_ms: float,
) -> None:
    """Update Prometheus loader counters, histogram, and throughput gauge."""
    if rows_read > 0:
        LOADER_ROWS_READ_TOTAL.labels(table=table_name).inc(rows_read)
    if rows_inserted > 0:
        LOADER_ROWS_INSERTED_TOTAL.labels(table=table_name).inc(rows_inserted)
    LOADER_COPY_DURATION_MS.labels(table=table_name).observe(max(copy_duration_ms, 0.0))
    rps = rows_read / max(copy_duration_ms / 1000.0, 1e-9) if rows_read > 0 else 0.0
    LOADER_COPY_ROWS_PER_SEC.labels(table=table_name).set(rps)


def record_dbt_metrics(
    *,
    dbt_build_ms: float | None = None,
    source_freshness_ok: bool | None = None,
) -> None:
    """Update Prometheus dbt build latency and source freshness gauges."""
    if dbt_build_ms is not None:
        DBT_BUILD_DURATION_MS.set(max(dbt_build_ms, 0.0))
    if source_freshness_ok is not None:
        DBT_SOURCE_FRESHNESS_OK.set(1.0 if source_freshness_ok else 0.0)


def _insert_metric_row(
    conn: psycopg.Connection[Any],
    params: tuple[Any, ...],
) -> None:
    ensure_metrics_table(conn)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO raw.pipeline_run_metrics (
                run_id,
                component,
                provider,
                status,
                api_latency_ms,
                rows_valid,
                rows_quarantined,
                quarantine_rate,
                rows_read,
                rows_inserted,
                copy_duration_ms,
                copy_rows_per_sec,
                dbt_build_ms,
                source_freshness_ok,
                alert_triggered,
                alert_reasons,
                error_message
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            );
            """,
            params,
        )


def record_run_metric(
    *,
    run_id: str,
    component: str,
    status: str,
    provider: str | None = None,
    api_latency_ms: float | None = None,
    rows_valid: int = 0,
    rows_quarantined: int = 0,
    quarantine_rate: float = 0.0,
    rows_read: int = 0,
    rows_inserted: int = 0,
    copy_duration_ms: float | None = None,
    copy_rows_per_sec: float | None = None,
    dbt_build_ms: float | None = None,
    source_freshness_ok: bool | None = None,
    alert_triggered: bool = False,
    alert_reasons: str | None = None,
    error_message: str | None = None,
    settings: Settings | None = None,
    conn: psycopg.Connection[Any] | None = None,
) -> bool:
    """Persist a batch SLI record to raw.pipeline_run_metrics without blocking on DB errors."""
    cfg = settings or get_settings()
    if not cfg.metrics_enabled:
        return False

    params: tuple[Any, ...] = (
        run_id,
        component,
        provider,
        status,
        round(api_latency_ms, 3) if api_latency_ms is not None else None,
        rows_valid,
        rows_quarantined,
        round(quarantine_rate, 6),
        rows_read,
        rows_inserted,
        round(copy_duration_ms, 3) if copy_duration_ms is not None else None,
        round(copy_rows_per_sec, 3) if copy_rows_per_sec is not None else None,
        round(dbt_build_ms, 3) if dbt_build_ms is not None else None,
        source_freshness_ok,
        alert_triggered,
        alert_reasons,
        error_message,
    )

    try:
        if conn is not None and isinstance(conn, psycopg.Connection):
            with conn.transaction():
                _insert_metric_row(conn, params)
            return True

        if not _is_postgres_reachable(cfg):
            return False

        with (
            psycopg.connect(cfg.postgres_dsn, connect_timeout=1) as owned_conn,
            owned_conn.transaction(),
        ):
            _insert_metric_row(owned_conn, params)
        return True
    except psycopg.Error as exc:
        get_logger(__name__).warning(
            "metrics_db_persistence_skipped",
            component=component,
            error=str(exc),
        )
        return False


def sync_prometheus_gauges_from_db(settings: Settings | None = None) -> None:
    """Hydrate latest SLI gauges from raw.pipeline_run_metrics across worker subprocesses."""
    cfg = settings or get_settings()
    if not _is_postgres_reachable(cfg):
        return

    with (
        contextlib.suppress(psycopg.Error),
        psycopg.connect(cfg.postgres_dsn, connect_timeout=1) as conn,
        conn.cursor() as cur,
    ):
        cur.execute(
            """
            SELECT DISTINCT ON (component)
                component,
                quarantine_rate,
                copy_rows_per_sec,
                dbt_build_ms,
                source_freshness_ok
            FROM raw.pipeline_run_metrics
            ORDER BY component, recorded_at_utc DESC, metric_id DESC;
            """
        )
        for comp, q_rate, copy_rps, dbt_ms, fresh_ok in cur.fetchall():
            if comp in ("opensky", "metar") and q_rate is not None:
                INGESTION_QUARANTINE_RATIO.labels(source=comp).set(float(q_rate))
            if comp == "loader" and copy_rps is not None:
                LOADER_COPY_ROWS_PER_SEC.labels(table="all").set(float(copy_rps))
            if comp == "pipeline":
                if dbt_ms is not None:
                    DBT_BUILD_DURATION_MS.set(float(dbt_ms))
                if fresh_ok is not None:
                    DBT_SOURCE_FRESHNESS_OK.set(1.0 if fresh_ok else 0.0)


def generate_metrics_text(*, sync_from_db: bool = False) -> bytes:
    """Render Prometheus text exposition format payload for /metrics."""
    if sync_from_db:
        sync_prometheus_gauges_from_db()
    return prometheus_client.generate_latest(METRICS_REGISTRY)


class _MetricsRequestHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path.startswith("/metrics"):
            payload = generate_metrics_text(sync_from_db=True)
            self.send_response(200)
            self.send_header("Content-Type", prometheus_client.CONTENT_TYPE_LATEST)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        if self.path.startswith("/health"):
            body = b'{"status":"ok"}\n'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        self.send_response(404)
        self.end_headers()

    def log_message(self, format: str, *args: Any) -> None:
        return


def start_metrics_server(
    *,
    host: str = "0.0.0.0",
    port: int | None = None,
) -> http.server.ThreadingHTTPServer | None:
    """Start the background Prometheus /metrics HTTP server idempotently."""
    global _ACTIVE_METRICS_SERVER
    with _STATE_LOCK:
        if _ACTIVE_METRICS_SERVER is not None:
            return _ACTIVE_METRICS_SERVER

        resolved_port = port if port is not None else get_settings().metrics_port
        try:
            server = http.server.ThreadingHTTPServer((host, resolved_port), _MetricsRequestHandler)
        except OSError as exc:
            get_logger(__name__).warning(
                "metrics_server_bind_skipped",
                host=host,
                port=resolved_port,
                error=str(exc),
            )
            return None

        thread = threading.Thread(
            target=server.serve_forever,
            name="aviation-prometheus-metrics",
            daemon=True,
        )
        thread.start()
        _ACTIVE_METRICS_SERVER = server
        get_logger(__name__).info("metrics_server_started", host=host, port=resolved_port)
        return server


def run_metrics_server_forever(*, host: str = "0.0.0.0", port: int = 9108) -> None:
    """Run the Prometheus /metrics HTTP exporter in the foreground."""
    server = http.server.ThreadingHTTPServer((host, port), _MetricsRequestHandler)
    get_logger(__name__).info("metrics_server_listening", host=host, port=port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.server_close()
