import plotly.express as px
import plotly.graph_objects as go
import polars as pl
import psycopg
import streamlit as st

from aviation_ops.config import get_settings

PHASE_COLORS = {
    "GROUND": "#6c757d",
    "CLIMB": "#2ca02c",
    "CRUISE": "#1f77b4",
    "DESCENT": "#ff7f0e",
}


def _query_polars(sql: str) -> pl.DataFrame:
    """Execute a read-only SQL query against PostgreSQL marts and return a Polars DataFrame."""
    dsn = get_settings().postgres_dsn
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            columns = [desc.name for desc in cur.description or []]
            rows = cur.fetchall()
    if not rows:
        return pl.DataFrame(schema=columns)
    return pl.DataFrame(rows, schema=columns, orient="row", infer_schema_length=None)


@st.cache_data(ttl=60)
def load_latest_telemetry() -> pl.DataFrame:
    return _query_polars(
        """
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
    )


@st.cache_data(ttl=60)
def load_target_hubs() -> pl.DataFrame:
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


@st.cache_data(ttl=60)
def load_hub_congestion() -> pl.DataFrame:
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


@st.cache_data(ttl=60)
def load_latest_weather() -> pl.DataFrame:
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


def _compute_map_center(
    hubs_view: pl.DataFrame,
    telemetry_view: pl.DataFrame,
) -> dict[str, float]:
    """Compute map center dynamically from active hubs, telemetry, or configured bbox."""
    if hubs_view.height > 0:
        return {
            "lat": float(hubs_view["latitude_deg"].mean()),
            "lon": float(hubs_view["longitude_deg"].mean()),
        }
    if telemetry_view.height > 0:
        return {
            "lat": float(telemetry_view["latitude_deg"].mean()),
            "lon": float(telemetry_view["longitude_deg"].mean()),
        }
    settings = get_settings()
    return {
        "lat": (settings.airspace_lamin + settings.airspace_lamax) / 2.0,
        "lon": (settings.airspace_lomin + settings.airspace_lomax) / 2.0,
    }


def _count_adverse_hubs(congestion_view: pl.DataFrame) -> int:
    """Count hubs whose latest observed (non-null) weather hour is flagged adverse."""
    if congestion_view.height == 0:
        return 0
    observed = congestion_view.filter(pl.col("is_adverse_weather").is_not_null())
    if observed.height == 0:
        return 0
    return (
        observed.group_by("airport_icao")
        .agg(
            pl.col("is_adverse_weather")
            .cast(pl.Boolean)
            .sort_by("obs_hour_utc")
            .last()
            .alias("adverse")
        )
        .filter(pl.col("adverse").eq(True))
        .height
    )


def main() -> None:
    st.set_page_config(
        page_title="Live Aviation Operations & Flight Delay Lakehouse",
        page_icon="✈️",
        layout="wide",
    )
    settings = get_settings()
    hubs_label = ", ".join(settings.target_hub_list) if settings.target_hub_list else "All Hubs"
    st.title("✈️ Live Aviation Operations & Flight Delay Lakehouse")
    st.caption(
        f"Monitored Target Hubs ({hubs_label}) — "
        "Powered exclusively by modeled PostgreSQL `marts.*` tables."
    )

    with st.sidebar:
        st.header("Operations Controls")
        if st.button("🔄 Refresh Live Data", width="stretch"):
            st.cache_data.clear()
            st.rerun()

    try:
        telemetry_df = load_latest_telemetry()
        hubs_df = load_target_hubs()
        congestion_df = load_hub_congestion()
        weather_df = load_latest_weather()
    except psycopg.Error as exc:
        st.error(
            "Unable to query PostgreSQL `marts.*` tables. Ensure Docker services are running "
            "(`docker compose up -d --wait`) and the pipeline has built the warehouse "
            "(`python -m aviation_ops.orchestration.flows`).\n\n"
            f"Database error: `{exc}`"
        )
        st.stop()
        return

    all_hubs = hubs_df["airport_icao"].to_list() if hubs_df.height > 0 else []
    with st.sidebar:
        selected_hubs = st.multiselect(
            "Filter Target Hubs",
            options=all_hubs,
            default=all_hubs,
        )

    if selected_hubs:
        telemetry_view = telemetry_df.filter(pl.col("nearest_hub_icao").is_in(selected_hubs))
        hubs_view = hubs_df.filter(pl.col("airport_icao").is_in(selected_hubs))
        congestion_view = congestion_df.filter(pl.col("airport_icao").is_in(selected_hubs))
        weather_view = weather_df.filter(pl.col("airport_icao").is_in(selected_hubs))
    else:
        telemetry_view = telemetry_df
        hubs_view = hubs_df
        congestion_view = congestion_df
        weather_view = weather_df

    # Top KPI Strip
    latest_ts = (
        str(telemetry_view["snapshot_ts_utc"].max())[:19] + " UTC"
        if telemetry_view.height > 0
        else "N/A"
    )
    adverse_count = _count_adverse_hubs(congestion_view)

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Tracked Aircraft (Latest)", telemetry_view.height)
    k2.metric("Monitored Hubs", hubs_view.height)
    k3.metric("Hubs w/ Adverse Weather", adverse_count)
    k4.metric("Latest ADS-B Snapshot", latest_ts)

    st.divider()

    # View 1: Live Airspace Map
    st.subheader("1. Live Airspace Map (Latest Snapshot)")
    if telemetry_view.height > 0:
        map_fig = px.scatter_map(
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
                go.Scattermap(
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
        st.plotly_chart(map_fig, width="stretch")
    else:
        st.info(
            "No aircraft telemetry found. Run `python -m aviation_ops.orchestration.flows` first."
        )

    # Views 2 & 3 side-by-side
    col_left, col_right = st.columns(2)

    with col_left:
        st.subheader("2. Hub Congestion Timeline (Within 50 km)")
        if congestion_view.height > 0:
            congestion_chart_df = congestion_view.with_columns(
                pl.col("obs_hour_utc").dt.strftime("%Y-%m-%d %H:%M").alias("hour_label")
            )
            congestion_fig = px.bar(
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
            st.plotly_chart(congestion_fig, width="stretch")
        else:
            st.info("No hourly congestion rows available yet.")

    with col_right:
        st.subheader("3. Flight Phase Breakdown by Hub")
        if telemetry_view.height > 0:
            phase_df = (
                telemetry_view.group_by(["nearest_hub_icao", "flight_phase"])
                .len()
                .rename({"len": "aircraft_count"})
                .sort(["nearest_hub_icao", "flight_phase"])
            )
            phase_fig = px.bar(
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
            st.plotly_chart(phase_fig, width="stretch")
        else:
            st.info("No telemetry available for flight-phase breakdown.")

    st.divider()

    # View 4: Weather & METAR Monitor
    st.subheader("4. Weather & METAR Monitor (Latest Hourly Observations)")
    if weather_view.height > 0:
        st.dataframe(weather_view, width="stretch", hide_index=True)
    else:
        st.info("No METAR weather observations available yet.")


if __name__ == "__main__":
    main()
