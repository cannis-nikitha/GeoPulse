"""Executive overview: headline air-quality picture for the selected city and period."""

from datetime import datetime

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import data
from src.etl.schema import AQI_CATEGORY_ORDER, CORE_POLLUTANTS, POLLUTANTS
from src.ops import health
from ui import charts, theme
from ui.components import (empty_state, fmt_int, fmt_num, note, page_header, panel_title,
                           status_rows)

df = data.city_day()
if df is None:
    page_header("Monitor", "Executive overview", "Headline air-quality intelligence.",
                services=data.services_summary())
    empty_state("Processed data not found", "Run `python run_etl.py` from the project root, then reload.")
    st.stop()

cities = sorted(df["City"].unique())

# ------------------------------------------------------------------ header + controls
page_header("Monitor", "Executive overview",
            "Headline air-quality picture across 26 Indian cities from historical CPCB monitoring records.",
            chips=data.header_chips(), services=data.services_summary())
c1, c2, _ = st.columns([1.2, 1.6, 3])
with c1:
    city = data.city_select(cities, key="ov_city")
with c2:
    start, end = data.range_select(key="ov_range")


period = df[(df["Date"] >= pd.Timestamp(start)) & (df["Date"] <= pd.Timestamp(end))]
city_df = period[period["City"] == city].sort_values("Date")

# provenance strip: three distinct clocks
hourly_summary = (data.report("etl_quality_summary.json") or {}).get("steps", {})
inspection = data.report("dataset_inspection_report.json") or {}
latest_hourly = inspection.get("files", {}).get("city_hour", {}).get("time_max", "—")
producer = health.read_json(health.PRODUCER_STATUS) or {}
replayed = producer.get("last_observed_at")
note(f"<b>Historical data.</b> Latest recorded source observation: <b>{latest_hourly} IST</b> (city_hour.csv). "
     f"App run time: <b>{datetime.now():%Y-%m-%d %H:%M}</b> (local clock). "
     f"Latest replayed event: <b>{replayed[:16].replace('T', ' ') + ' IST (its observation time)' if replayed else 'none - no Kafka replay has run'}</b>. "
     "Replaying records through Kafka demonstrates streaming; it does not make them live measurements.")

if period.empty:
    empty_state("No observations in this period", "Widen the date range to see data.")
    st.stop()

# ------------------------------------------------------------------ KPIs
valid_aqi = city_df.dropna(subset=["AQI"])
latest = valid_aqi.iloc[-1] if not valid_aqi.empty else None
completeness = period[CORE_POLLUTANTS + ["AQI"]].notna().to_numpy().mean()
sd = data.station_day()
stations_meta = data.stations()
n_stations = (sd[(sd["Date"] >= pd.Timestamp(start)) & (sd["Date"] <= pd.Timestamp(end))]["StationId"].nunique()
              if sd is not None else None)

span_days = (period["Date"].max() - period["Date"].min()).days + 1
KPI = dict(border=True, delta_arrow="off", delta_color="off")
k = st.columns(6)
k[0].metric(f"Latest AQI · {city}", fmt_int(latest["AQI"]) if latest is not None else "—",
            f"{latest['AQI_Category']} · {latest['Date']:%d %b %Y}" if latest is not None else "no AQI in period",
            **KPI, help=(f"Most recent non-missing daily AQI for {city} in the selected period. "
                         "Historical CPCB record, not a live reading. Category derived with CPCB thresholds."))
k[1].metric("Valid AQI records", fmt_int(period["AQI"].notna().sum()), f"of {len(period):,} daily rows",
            **KPI, help="city_day rows in the selected period with a valid (non-null, validated) AQI, all cities.")
k[2].metric("Cities", fmt_int(period["City"].nunique()), f"of {df['City'].nunique()} in dataset", **KPI,
            help="Distinct cities with at least one city_day record in the period.")
k[3].metric("Stations reporting", fmt_int(n_stations),
            f"of {len(stations_meta) if stations_meta is not None else '—'} catalogued", **KPI,
            help="Distinct StationIds with station_day records in the period, out of the stations listed in stations.csv.")
k[4].metric("Coverage", f"{period['Date'].min():%Y} – {period['Date'].max():%Y}", f"{span_days:,} days", **KPI,
            help=f"First and last city_day dates in the period: "
                 f"{period['Date'].min():%Y-%m-%d} → {period['Date'].max():%Y-%m-%d}.")
k[4 + 1].metric("Core completeness", f"{completeness:.1%}", "7 core fields", **KPI,
                help="Data-quality metric = non-null validated cells in (PM2.5, PM10, NO2, SO2, CO, O3, AQI) "
                     "÷ (rows × 7), over the selected period, all cities. Out-of-range readings were nulled by ETL.")

# ------------------------------------------------------------------ trend + categories
a, b = st.columns([2.1, 1])
with a, st.container(border=True):
    panel_title(f"AQI trend · {city}", "daily AQI with 30-day rolling mean · CPCB bands shaded")
    if valid_aqi.empty:
        empty_state("No AQI values", f"{city} has no recorded AQI in this period.")
    else:
        fig = go.Figure()
        fig.add_scatter(x=city_df["Date"], y=city_df["AQI"], mode="lines", name="Daily AQI",
                        line=dict(color=theme.SKY, width=1), opacity=0.55, connectgaps=False,
                        hovertemplate="%{y:.0f}")
        roll = city_df.set_index("Date")["AQI"].rolling("30D", min_periods=10).mean()
        fig.add_scatter(x=roll.index, y=roll.values, mode="lines", name="30-day mean",
                        line=dict(color=theme.TEAL, width=2.2), hovertemplate="%{y:.0f}")
        charts.aqi_bands(fig, ymax=max(520, float(city_df["AQI"].max()) * 1.05))
        fig.update_yaxes(title="AQI")
        charts.show(fig, height=310)

with b, st.container(border=True):
    panel_title("AQI category distribution", f"{city} · days")
    counts = city_df["AQI_Category"].value_counts().reindex(AQI_CATEGORY_ORDER, fill_value=0)
    total = int(counts.sum())
    if total == 0:
        empty_state("No categorised days", "AQI missing for every day in the period.")
    else:
        fig = go.Figure(go.Bar(
            x=counts.values, y=counts.index, orientation="h",
            marker_color=[charts.CATEGORY_COLOR_MAP[c] for c in counts.index],
            text=[f"{v:,} · {v / total:.0%}" for v in counts.values], textposition="outside",
            textfont=dict(color=theme.MUTED, size=11), hovertemplate="%{y}: %{x:,} days<extra></extra>"))
        fig.update_yaxes(autorange="reversed", showgrid=False)
        fig.update_xaxes(showgrid=False, showticklabels=False, range=[0, counts.max() * 1.35])
        fig.update_layout(hovermode="closest", bargap=0.35)
        charts.show(fig, height=310)
        st.caption(f"{total:,} days with AQI · categories derived from AQI using CPCB thresholds.")

# ------------------------------------------------------------------ ranking + pollutants
a, b = st.columns(2)
with a, st.container(border=True):
    panel_title("City ranking", "mean AQI in period · highest first")
    rank = (period.groupby("City")
            .agg(mean_aqi=("AQI", "mean"), days=("AQI", "count"))
            .dropna(subset=["mean_aqi"]).sort_values("mean_aqi", ascending=True))
    colors = [charts.aqi_color(v) for v in rank["mean_aqi"]]
    line_w = [2 if c == city else 0 for c in rank.index]
    fig = go.Figure(go.Bar(
        x=rank["mean_aqi"], y=rank.index, orientation="h", marker=dict(color=colors, line=dict(
            color=theme.TEXT, width=line_w)), customdata=rank["days"],
        hovertemplate="%{y}: mean AQI %{x:.0f} over %{customdata:,} days<extra></extra>"))
    fig.update_layout(hovermode="closest", bargap=0.25)
    fig.update_xaxes(title="Mean AQI")
    fig.update_yaxes(showgrid=False, tickfont=dict(size=10))
    charts.show(fig, height=max(320, 15 * len(rank)))

with b, st.container(border=True):
    panel_title("Pollutant comparison", f"{city} vs mean of all cities · period averages")
    pols = [p for p in CORE_POLLUTANTS if p != "CO"]
    city_means = city_df[pols].mean()
    all_means = period.groupby("City")[pols].mean().mean()
    fig = go.Figure()
    fig.add_bar(name=city, x=pols, y=city_means.values, marker_color=theme.TEAL,
                hovertemplate="%{x}: %{y:.1f} µg/m³")
    fig.add_bar(name="All-city mean", x=pols, y=all_means.values, marker_color="#3B4A63",
                hovertemplate="%{x}: %{y:.1f} µg/m³")
    fig.update_layout(barmode="group", bargap=0.3)
    fig.update_yaxes(title="µg/m³")
    charts.show(fig, height=290)
    co_c, co_a = city_df["CO"].mean(), period.groupby("City")["CO"].mean().mean()
    st.caption(f"CO is reported in mg/m³ and shown separately: {city} {fmt_num(co_c, 2)} vs all-city "
               f"{fmt_num(co_a, 2)} mg/m³. City means weight each city equally.")

# ------------------------------------------------------------------ recent + pipeline
a, b = st.columns([2.1, 1])
with a, st.container(border=True):
    panel_title(f"Recent observations · {city}", "latest 12 daily records in period (IST dates)")
    cols = ["Date", "AQI", "AQI_Category"] + CORE_POLLUTANTS
    recent = city_df[cols].tail(12).iloc[::-1]
    st.dataframe(
        recent, hide_index=True, height=360,
        column_config={
            "Date": st.column_config.DateColumn("Date", format="YYYY-MM-DD"),
            "AQI": st.column_config.NumberColumn("AQI", format="%.0f"),
            "AQI_Category": st.column_config.TextColumn("Category"),
            **{p: st.column_config.NumberColumn(f"{p} ({POLLUTANTS[p]})", format="%.1f") for p in CORE_POLLUTANTS},
        })

with b, st.container(border=True):
    panel_title("Pipeline status", "live checks")
    by = {c["name"]: c for c in data.health_checks()}
    status_rows([by[n] for n in ("Processed data (ETL)", "Apache Spark", "Kafka broker",
                                 "Spark Structured Streaming", "HBase (Thrift)", "Spark ML model artifacts")
                 if n in by])
    st.page_link("views/status.py", label="Open system status", icon=":material/arrow_forward:")
