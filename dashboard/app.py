from typing import SupportsFloat, cast

import plotly.express
import plotly.graph_objects
import polars
import psycopg
import psycopg.errors
import streamlit

from aviation_ops.config import get_settings

PHASE_COLORS = {
    "GROUND": "#6c757d",
    "CLIMB": "#2ca02c",
    "CRUISE": "#1f77b4",
    "DESCENT": "#ff7f0e",
}

LATEST_TELEMETRY_PRUNED_SQL = """
select
    t.telemetry_sk,
    t.icao24,
    coalesce(t.callsign, t.icao24) as display_callsign,
    t.nearest_hub_icao,
    t.snapshot_ts_utc,
    t.latitude_deg,
    t.longitude_deg,
    t.altitude_m,
    t.velocity_ms,
    t.vertical_rate_ms,
    t.flight_phase,
    t.distance_to_hub_km
from marts.fct_aircraft_telemetry as t
where t.snapshot_ts_utc >= now() - interval '24 hours'
  and t.snapshot_ts_utc = (
      select max(snapshot_ts_utc)
      from marts.fct_aircraft_telemetry
      where snapshot_ts_utc >= now() - interval '24 hours'
  )
"""

LATEST_TELEMETRY_REPLAY_FALLBACK_SQL = """
select
    t.telemetry_sk,
    t.icao24,
    coalesce(t.callsign, t.icao24) as display_callsign,
    t.nearest_hub_icao,
    t.snapshot_ts_utc,
    t.latitude_deg,
    t.longitude_deg,
    t.altitude_m,
    t.velocity_ms,
    t.vertical_rate_ms,
    t.flight_phase,
    t.distance_to_hub_km
from marts.fct_aircraft_telemetry as t
where t.snapshot_ts_utc = (
    select max(snapshot_ts_utc)
    from marts.fct_aircraft_telemetry
)
"""


def _query_polars(sql: str) -> polars.DataFrame:
    """Execute a read-only SQL query against PostgreSQL marts and return a Polars DataFrame."""
    dsn = get_settings().postgres_dsn
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(sql)
        columns = [desc.name for desc in cur.description or []]
        rows = cur.fetchall()
    if not rows:
        return polars.DataFrame(schema=columns)
    return polars.DataFrame(rows, schema=columns, orient="row", infer_schema_length=None)


@streamlit.cache_data(ttl=60)
def load_latest_telemetry() -> polars.DataFrame:
    pruned_df = _query_polars(LATEST_TELEMETRY_PRUNED_SQL)
    if pruned_df.height > 0:
        return pruned_df
    return _query_polars(LATEST_TELEMETRY_REPLAY_FALLBACK_SQL)


@streamlit.cache_data(ttl=60)
def load_target_hubs() -> polars.DataFrame:
    return _query_polars(
        """
        select
            airport_icao,
            airport_name,
            iso_country,
            latitude_deg,
            longitude_deg,
            elevation_ft
        from marts.dim_airports
        where is_target_hub is true
        order by airport_icao
        """
    )


@streamlit.cache_data(ttl=60)
def load_hub_congestion() -> polars.DataFrame:
    return _query_polars(
        """
        select
            airport_icao,
            airport_name,
            obs_hour_utc,
            unique_aircraft_count,
            descending_count,
            climbing_count,
            cruising_count,
            ground_count,
            avg_approach_speed_ms,
            temp_c,
            wind_speed_kt,
            visibility_sm,
            flight_category,
            is_adverse_weather
        from marts.mart_hub_congestion_hourly
        order by obs_hour_utc asc, airport_icao asc
        """
    )


@streamlit.cache_data(ttl=60)
def load_latest_weather() -> polars.DataFrame:
    return _query_polars(
        """
        with ranked as (
            select
                w.airport_icao,
                a.airport_name,
                w.obs_time_utc,
                w.obs_hour_utc,
                w.temp_c,
                w.wind_speed_kt,
                w.visibility_sm,
                w.flight_category,
                w.raw_metar,
                row_number() over (
                    partition by w.airport_icao
                    order by w.obs_time_utc desc
                ) as rn
            from marts.fct_weather_hourly as w
            left join marts.dim_airports as a
                on w.airport_icao = a.airport_icao
        )
        select
            airport_icao,
            airport_name,
            obs_time_utc,
            temp_c,
            wind_speed_kt,
            visibility_sm,
            flight_category,
            raw_metar
        from ranked
        where rn = 1
        order by airport_icao
        """
    )


@streamlit.cache_data(ttl=30)
def load_pipeline_sla_metrics() -> polars.DataFrame:
    try:
        return _query_polars(
            """
            select
                recorded_at_utc,
                component,
                provider,
                status,
                api_latency_ms,
                rows_valid,
                rows_quarantined,
                quarantine_rate_pct,
                rows_read,
                rows_inserted,
                copy_duration_ms,
                copy_rows_per_sec,
                dbt_build_ms,
                source_freshness_ok,
                alert_triggered,
                alert_reasons
            from marts.mart_pipeline_sla_monitor
            where recorded_at_utc >= now() - interval '24 hours'
            order by recorded_at_utc desc, metric_id desc
            limit 100
            """
        )
    except psycopg.errors.UndefinedTable:
        return polars.DataFrame()


def _series_mean_float(series: polars.Series) -> float:
    mean_val = series.mean()
    if mean_val is None:
        return 0.0
    return float(cast(SupportsFloat, mean_val))


def _series_sum_int(series: polars.Series) -> int:
    sum_val = series.fill_null(0).sum()
    if sum_val is None:
        return 0
    return int(float(cast(SupportsFloat, sum_val)))


def _compute_map_center(
    hubs_view: polars.DataFrame,
    telemetry_view: polars.DataFrame,
) -> dict[str, float]:
    """Compute map center dynamically from active hubs, telemetry, or configured bbox."""
    if hubs_view.height > 0:
        return {
            "lat": _series_mean_float(hubs_view["latitude_deg"]),
            "lon": _series_mean_float(hubs_view["longitude_deg"]),
        }
    if telemetry_view.height > 0:
        return {
            "lat": _series_mean_float(telemetry_view["latitude_deg"]),
            "lon": _series_mean_float(telemetry_view["longitude_deg"]),
        }
    settings = get_settings()
    return {
        "lat": (settings.airspace_lamin + settings.airspace_lamax) / 2.0,
        "lon": (settings.airspace_lomin + settings.airspace_lomax) / 2.0,
    }


def _count_adverse_hubs(congestion_view: polars.DataFrame) -> int:
    """Count hubs whose latest observed (non-null) weather hour is flagged adverse."""
    if congestion_view.height == 0:
        return 0
    observed = congestion_view.filter(polars.col("is_adverse_weather").is_not_null())
    if observed.height == 0:
        return 0
    return (
        observed.group_by("airport_icao")
        .agg(
            polars.col("is_adverse_weather")
            .cast(polars.Boolean)
            .sort_by("obs_hour_utc")
            .last()
            .alias("adverse")
        )
        .filter(polars.col("adverse").eq(True))
        .height
    )


def _summarize_sla_kpis(sla_df: polars.DataFrame) -> dict[str, str | int]:
    """Compute headline SLI metrics from marts.mart_pipeline_sla_monitor."""
    if sla_df.height == 0:
        return {
            "latest_dbt_ms": "N/A",
            "latest_copy_rps": "N/A",
            "quarantine_pct_24h": "0.00%",
            "alerts_24h": 0,
        }

    dbt_rows = sla_df.filter(polars.col("dbt_build_ms").is_not_null())
    latest_dbt = (
        f"{float(cast(SupportsFloat, dbt_rows['dbt_build_ms'][0])):,.0f} ms"
        if dbt_rows.height > 0
        else "N/A"
    )

    copy_rows = sla_df.filter(
        polars.col("copy_rows_per_sec").is_not_null() & (polars.col("copy_rows_per_sec") > 0)
    )
    latest_copy = (
        f"{float(cast(SupportsFloat, copy_rows['copy_rows_per_sec'][0])):,.0f} rows/s"
        if copy_rows.height > 0
        else "N/A"
    )

    ingest_rows = sla_df.filter(polars.col("component").is_in(["opensky", "metar"]))
    if ingest_rows.height > 0:
        valid_sum = _series_sum_int(ingest_rows["rows_valid"])
        quar_sum = _series_sum_int(ingest_rows["rows_quarantined"])
        denom = valid_sum + quar_sum
        q_pct = f"{(quar_sum / denom) * 100.0:.2f}%" if denom > 0 else "0.00%"
    else:
        q_pct = "0.00%"

    alerts_count = sla_df.filter(polars.col("alert_triggered").eq(True)).height
    return {
        "latest_dbt_ms": latest_dbt,
        "latest_copy_rps": latest_copy,
        "quarantine_pct_24h": q_pct,
        "alerts_24h": alerts_count,
    }


def _render_sla_monitor_section(sla_df: polars.DataFrame) -> None:
    streamlit.subheader("5. Pipeline SLA & Quarantine Monitor (Last 24 Hours)")
    kpis = _summarize_sla_kpis(sla_df)
    s1, s2, s3, s4 = streamlit.columns(4)
    s1.metric("Latest dbt Build Latency", kpis["latest_dbt_ms"])
    s2.metric("Latest Bulk COPY Speed", kpis["latest_copy_rps"])
    s3.metric("24h Quarantine Ratio", kpis["quarantine_pct_24h"])
    s4.metric("SLA Alerts Triggered (24h)", kpis["alerts_24h"])

    if sla_df.height > 0:
        streamlit.dataframe(sla_df, width="stretch", hide_index=True)
    else:
        streamlit.info("No pipeline SLI telemetry rows recorded in the last 24 hours.")


def main() -> None:
    streamlit.set_page_config(
        page_title="Live Aviation Operations & Flight Delay Lakehouse",
        page_icon="✈️",
        layout="wide",
    )
    settings = get_settings()
    hubs_label = ", ".join(settings.target_hub_list) if settings.target_hub_list else "All Hubs"
    streamlit.title("✈️ Live Aviation Operations & Flight Delay Lakehouse")
    streamlit.caption(
        f"Monitored Target Hubs ({hubs_label}) -- "
        "Powered exclusively by modeled PostgreSQL `marts.*` tables."
    )

    with streamlit.sidebar:
        streamlit.header("Operations Controls")
        if streamlit.button("🔄 Refresh Live Data", width="stretch"):
            streamlit.cache_data.clear()
            streamlit.rerun()

    try:
        telemetry_df = load_latest_telemetry()
        hubs_df = load_target_hubs()
        congestion_df = load_hub_congestion()
        weather_df = load_latest_weather()
        sla_df = load_pipeline_sla_metrics()
    except psycopg.Error as exc:
        streamlit.error(
            "Unable to query PostgreSQL `marts.*` tables. Ensure Docker services are running "
            "(`docker compose up -d --wait`) and the pipeline has built the warehouse "
            "(`python -m aviation_ops.orchestration.flows`).\n\n"
            f"Database error: `{exc}`"
        )
        streamlit.stop()
        return

    all_hubs = hubs_df["airport_icao"].to_list() if hubs_df.height > 0 else []
    with streamlit.sidebar:
        selected_hubs = streamlit.multiselect(
            "Filter Target Hubs",
            options=all_hubs,
            default=all_hubs,
        )

    if selected_hubs:
        telemetry_view = telemetry_df.filter(polars.col("nearest_hub_icao").is_in(selected_hubs))
        hubs_view = hubs_df.filter(polars.col("airport_icao").is_in(selected_hubs))
        congestion_view = congestion_df.filter(polars.col("airport_icao").is_in(selected_hubs))
        weather_view = weather_df.filter(polars.col("airport_icao").is_in(selected_hubs))
    else:
        telemetry_view = telemetry_df
        hubs_view = hubs_df
        congestion_view = congestion_df
        weather_view = weather_df

    latest_ts = (
        str(telemetry_view["snapshot_ts_utc"].max())[:19] + " UTC"
        if telemetry_view.height > 0
        else "N/A"
    )
    adverse_count = _count_adverse_hubs(congestion_view)

    k1, k2, k3, k4 = streamlit.columns(4)
    k1.metric("Tracked Aircraft (Latest)", telemetry_view.height)
    k2.metric("Monitored Hubs", hubs_view.height)
    k3.metric("Hubs w/ Adverse Weather", adverse_count)
    k4.metric("Latest ADS-B Snapshot", latest_ts)

    streamlit.divider()

    # View 1: Live Airspace Map
    streamlit.subheader("1. Live Airspace Map (Latest Snapshot)")
    if telemetry_view.height > 0:
        map_fig = plotly.express.scatter_map(
            telemetry_view,
            lat="latitude_deg",
            lon="longitude_deg",
            color="flight_phase",
            color_discrete_map=PHASE_COLORS,
            hover_name="display_callsign",
            hover_data={
                "icao24": True,
                "nearest_hub_icao": True,
                "distance_to_hub_km": True,
                "altitude_m": True,
                "velocity_ms": True,
                "latitude_deg": False,
                "longitude_deg": False,
            },
            zoom=5.5,
            center=_compute_map_center(hubs_view, telemetry_view),
            map_style="open-street-map",
            height=480,
        )
        map_fig.update_traces(marker={"size": 10})

        if hubs_view.height > 0:
            map_fig.add_trace(
                plotly.graph_objects.Scattermap(
                    lat=hubs_view["latitude_deg"].to_list(),
                    lon=hubs_view["longitude_deg"].to_list(),
                    mode="markers+text",
                    marker={"size": 14, "color": "#d62728"},
                    text=hubs_view["airport_icao"].to_list(),
                    textposition="top right",
                    name="Target Hubs",
                    hovertext=hubs_view["airport_name"].to_list(),
                )
            )
        map_fig.update_layout(margin={"r": 0, "t": 10, "l": 0, "b": 0})
        streamlit.plotly_chart(map_fig, width="stretch")
    else:
        streamlit.info(
            "No aircraft telemetry found. Run `python -m aviation_ops.orchestration.flows` first."
        )

    # Views 2 & 3 side-by-side
    col_left, col_right = streamlit.columns(2)

    with col_left:
        streamlit.subheader("2. Hub Congestion Timeline (Within 50 km)")
        if congestion_view.height > 0:
            congestion_chart_df = congestion_view.with_columns(
                polars.col("obs_hour_utc").dt.strftime("%Y-%m-%d %H:%M").alias("hour_label")
            )
            congestion_fig = plotly.express.bar(
                congestion_chart_df,
                x="hour_label",
                y="unique_aircraft_count",
                color="airport_icao",
                barmode="group",
                labels={
                    "hour_label": "Observation Hour (UTC)",
                    "unique_aircraft_count": "Unique Aircraft (<= 50 km)",
                    "airport_icao": "Hub ICAO",
                },
                height=380,
            )
            streamlit.plotly_chart(congestion_fig, width="stretch")
        else:
            streamlit.info("No hourly congestion rows available yet.")

    with col_right:
        streamlit.subheader("3. Flight Phase Breakdown by Hub")
        if telemetry_view.height > 0:
            phase_df = (
                telemetry_view.group_by(["nearest_hub_icao", "flight_phase"])
                .len()
                .rename({"len": "aircraft_count"})
                .sort(["nearest_hub_icao", "flight_phase"])
            )
            phase_fig = plotly.express.bar(
                phase_df,
                x="nearest_hub_icao",
                y="aircraft_count",
                color="flight_phase",
                color_discrete_map=PHASE_COLORS,
                barmode="stack",
                labels={
                    "nearest_hub_icao": "Nearest Target Hub",
                    "aircraft_count": "Aircraft Count",
                    "flight_phase": "Flight Phase",
                },
                height=380,
            )
            streamlit.plotly_chart(phase_fig, width="stretch")
        else:
            streamlit.info("No telemetry available for flight-phase breakdown.")

    streamlit.divider()

    # View 4: Weather & METAR Monitor
    streamlit.subheader("4. Weather & METAR Monitor (Latest Hourly Observations)")
    if weather_view.height > 0:
        streamlit.dataframe(weather_view, width="stretch", hide_index=True)
    else:
        streamlit.info("No METAR weather observations available yet.")

    streamlit.divider()

    # View 5: Pipeline SLA & Quarantine Monitor
    _render_sla_monitor_section(sla_df)


if __name__ == "__main__":
    main()
