{{
    config(
        materialized='view',
        pre_hook="{{ ensure_pipeline_metrics_table() }}"
    )
}}

with run_metrics as (
    select * from {{ source('raw', 'pipeline_run_metrics') }}
)

select
    metric_id,
    run_id,
    component,
    provider,
    status,
    round(api_latency_ms::numeric, 2)::double precision as api_latency_ms,
    rows_valid,
    rows_quarantined,
    round((quarantine_rate * 100.0)::numeric, 2)::double precision as quarantine_rate_pct,
    rows_read,
    rows_inserted,
    round(copy_duration_ms::numeric, 2)::double precision as copy_duration_ms,
    round(copy_rows_per_sec::numeric, 2)::double precision as copy_rows_per_sec,
    round(dbt_build_ms::numeric, 2)::double precision as dbt_build_ms,
    source_freshness_ok,
    alert_triggered,
    alert_reasons,
    error_message,
    recorded_at_utc
from run_metrics
