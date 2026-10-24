"""Air quality explorer: filterable pollutant time series, comparisons, extremes and export."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import data
from src.etl.schema import AQI_CATEGORY_ORDER, POLLUTANTS
from ui import charts, theme
from ui.components import empty_state, fmt_int, note, page_header, panel_title

SOURCES = {
    "City · daily": ("city_day", "City", "Date", ["Daily", "Monthly"]),
    "City · hourly": ("city_hour", "City", "Datetime", ["Hourly", "Daily", "Monthly"]),
    "Station · daily": ("station_day", "StationId", "Date", ["Daily", "Monthly"]),
}
RULE = {"Hourly": None, "Daily": "D", "Monthly": "MS"}
LOADERS = {"city_day": data.city_day, "city_hour": data.city_hour, "station_day": data.station_day}

page_header("Monitor", "Air quality explorer",
            "Slice the cleaned CPCB observations by source, location, period, pollutant and AQI category.",
            chips=data.header_chips(), services=data.services_summary())

# ------------------------------------------------------------------ controls
with st.container(border=True, key="gp_controls_explorer"):
    r1 = st.columns([1.9, 1.1, 1.5, 1.05], vertical_alignment="bottom")
    with r1[0]:
        source_label = st.segmented_control("Source", list(SOURCES), default="City · daily", key="ex_source")
    source_label = source_label or "City · daily"
    name, entity_col, time_col, grains = SOURCES[source_label]
    df_all = LOADERS[name]()
    if df_all is None:
        empty_state("Source not processed", f"{name}.parquet is missing - run `python run_etl.py`.")
        st.stop()

    cities = sorted(df_all["City"].dropna().unique())
    with r1[1]:
        city = data.city_select(cities, key="ex_city")
    with r1[2]:
        start, end = data.range_select(key="ex_range")
    with r1[3]:
        grain = st.segmented_control("Aggregation", grains, default=grains[0], key=f"ex_grain_{name}") or grains[0]

    r2 = st.columns([1.9, 2.6, 1.05], vertical_alignment="bottom")
    station = None
    with r2[0]:
        if entity_col == "StationId":
            sts = (df_all[df_all["City"] == city][["StationId", "StationName"]].drop_duplicates()
                   .sort_values("StationId"))
            if sts.empty:
                st.selectbox("Station", ["—"], disabled=True)
            else:
                labels = {r.StationId: f"{r.StationId} · {r.StationName}" for r in sts.itertuples()}
                station = st.selectbox("Station", list(labels), format_func=labels.get, key="ex_station")
        else:
            st.text_input("Entity", value=f"City aggregate · {city}", disabled=True)
    available = [p for p in POLLUTANTS if p in df_all.columns]
    with r2[1]:
        pollutants = st.multiselect("Pollutants", available, default=["PM2.5", "PM10", "NO2"], key="ex_pols")
    with r2[2]:
        cats = st.multiselect("AQI category", AQI_CATEGORY_ORDER, default=[], key="ex_cats",
                              placeholder="All categories",
                              help="Filter observations by CPCB category derived from AQI. "
                                   "Rows without AQI are excluded when a category is selected.")

# ------------------------------------------------------------------ filtering
mask = (df_all[time_col] >= pd.Timestamp(start)) & (df_all[time_col] < pd.Timestamp(end) + pd.Timedelta(days=1))
period_all = df_all[mask]
sel = period_all[period_all["City"] == city]
if station:
    sel = sel[sel["StationId"] == station]
if cats:
    sel = sel[sel["AQI_Category"].isin(cats)]
    period_all = period_all[period_all["AQI_Category"].isin(cats)]
sel = sel.sort_values(time_col)

entity_label = station or city
note(f"<b>{source_label}</b> · {entity_label} · {start:%d %b %Y} – {end:%d %b %Y} · "
     f"{fmt_int(len(sel))} observation(s) after filters"
     + (f" · categories: {', '.join(cats)}" if cats else "")
     + ". Timestamps are Indian Standard Time as published by CPCB.", "teal")

if sel.empty:
    empty_state("No observations match these filters",
                "Try a wider date range, another station, or clear the AQI category filter.")
    st.stop()


def aggregate(frame: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    rule = RULE[grain]
    series = frame.set_index(time_col)[cols]
    if rule is None:
        return series
    return series.resample(rule).mean()


# ------------------------------------------------------------------ AQI over time
with st.container(border=True):
    panel_title(f"AQI over time · {entity_label}", f"{grain.lower()} mean · gaps shown where no data")
    if "AQI" not in sel or sel["AQI"].notna().sum() == 0:
        empty_state("No AQI values", "This selection has no recorded AQI.")
    else:
        agg = aggregate(sel, ["AQI"])
        fig = go.Figure(go.Scatter(x=agg.index, y=agg["AQI"], mode="lines", line=dict(color=theme.TEAL, width=1.6),
                                   name="AQI", hovertemplate="AQI %{y:.0f}<extra></extra>"))
        charts.aqi_bands(fig, ymax=max(520, float(agg["AQI"].max()) * 1.05))
        charts.show(fig, height=280)

# ------------------------------------------------------------------ pollutant trends
a, b = st.columns(2)
with a, st.container(border=True):
    pm = [p for p in ("PM2.5", "PM10") if p in sel]
    panel_title("Particulate matter", "PM2.5 and PM10 · µg/m³")
    agg = aggregate(sel, pm)
    fig = go.Figure()
    for i, p in enumerate(pm):
        fig.add_scatter(x=agg.index, y=agg[p], mode="lines", name=p, line=dict(width=1.5, color=charts.SERIES[i]),
                        hovertemplate=f"{p} %{{y:.1f}} µg/m³<extra></extra>")
    fig.update_yaxes(title="µg/m³")
    charts.show(fig, height=260)

with b, st.container(border=True):
    panel_title("Selected pollutants", "units in legend")
    if not pollutants:
        empty_state("No pollutant selected", "Choose one or more pollutants above.")
    else:
        agg = aggregate(sel, pollutants)
        fig = go.Figure()
        for i, p in enumerate(pollutants):
            fig.add_scatter(x=agg.index, y=agg[p], mode="lines", name=f"{p} ({POLLUTANTS[p]})",
                            line=dict(width=1.5, color=charts.SERIES[i % len(charts.SERIES)]),
                            hovertemplate=f"{p} %{{y:.2f}} {POLLUTANTS[p]}<extra></extra>")
        charts.show(fig, height=260)

# ------------------------------------------------------------------ comparisons
a, b = st.columns([1.4, 1])
with a, st.container(border=True):
    panel_title("City comparison", f"{source_label} · same period and filters")
    metric = st.selectbox("Metric", ["AQI"] + available, key="ex_cmp", width=220)
    unit = "" if metric == "AQI" else POLLUTANTS[metric]
    comp = (period_all.groupby("City")[metric].agg(["mean", "count"]).dropna().sort_values("mean"))
    if comp.empty:
        empty_state("Nothing to compare", f"No {metric} values in this period.")
    else:
        colors = [theme.TEAL if c == city else "#33425A" for c in comp.index]
        fig = go.Figure(go.Bar(x=comp["mean"], y=comp.index, orientation="h", marker_color=colors,
                               customdata=comp["count"],
                               hovertemplate=f"%{{y}}: %{{x:.1f}} {unit} (n=%{{customdata:,}})<extra></extra>"))
        fig.update_layout(hovermode="closest")
        fig.update_xaxes(title=f"Mean {metric} {unit}".strip())
        fig.update_yaxes(tickfont=dict(size=10), showgrid=False)
        charts.show(fig, height=max(300, 16 * len(comp)))

with b, st.container(border=True):
    panel_title("AQI category distribution", f"{entity_label} · observations")
    counts = sel["AQI_Category"].value_counts().reindex(AQI_CATEGORY_ORDER, fill_value=0)
    if counts.sum() == 0:
        empty_state("No categorised observations", "AQI is missing for this selection.")
    else:
        fig = go.Figure(go.Pie(labels=counts.index, values=counts.values, hole=0.62, sort=False,
                               marker=dict(colors=[charts.CATEGORY_COLOR_MAP[c] for c in counts.index],
                                           line=dict(color=theme.PANEL, width=2)),
                               textinfo="percent", textfont=dict(size=11),
                               hovertemplate="%{label}: %{value:,} (%{percent})<extra></extra>"))
        fig.update_layout(showlegend=True, legend=dict(orientation="v", x=1, y=0.5), hovermode="closest",
                          annotations=[dict(text=f"<b>{int(counts.sum()):,}</b><br>with AQI", showarrow=False,
                                            font=dict(color=theme.TEXT, size=13))])
        charts.show(fig, height=260)

# ------------------------------------------------------------------ extremes + quality
a, b = st.columns([1.4, 1])
with a, st.container(border=True):
    panel_title("Highest and lowest recorded values", f"{entity_label} · individual observations")
    focus = st.selectbox("Measure", ["AQI"] + available, key="ex_ext", width=220)
    valid = sel.dropna(subset=[focus])
    if valid.empty:
        empty_state("No values", f"No {focus} recorded for this selection.")
    else:
        cols = [time_col, focus, "AQI", "AQI_Category", "source_line"]
        cols = list(dict.fromkeys(c for c in cols if c in valid))
        hi = valid.nlargest(5, focus)[cols].assign(Rank="Highest")
        lo = valid.nsmallest(5, focus)[cols].assign(Rank="Lowest")
        st.dataframe(pd.concat([hi, lo]), hide_index=True, column_config={
            time_col: st.column_config.DatetimeColumn("Observed (IST)", format="YYYY-MM-DD HH:mm"
                                                       if time_col == "Datetime" else "YYYY-MM-DD"),
            focus: st.column_config.NumberColumn(f"{focus}", format="%.1f"),
            "AQI": st.column_config.NumberColumn("AQI", format="%.0f"),
            "AQI_Category": "Category",
            "source_line": st.column_config.NumberColumn("Source line", format="%d",
                                                         help="1-based line number in the raw CSV")})

with b, st.container(border=True):
    panel_title("Sample counts and missing values", f"{entity_label} · after ETL validation")
    show_cols = ["AQI"] + available
    q = pd.DataFrame({
        "Recorded": sel[show_cols].notna().sum(),
        "Missing": sel[show_cols].isna().sum(),
    })
    q["Missing %"] = (100 * q["Missing"] / len(sel)).round(1)
    st.dataframe(q, column_config={
        "Missing %": st.column_config.ProgressColumn("Missing %", min_value=0, max_value=100, format="%.1f%%")})

# ------------------------------------------------------------------ export
export_cols = [c for c in [entity_col, "StationName", "City", time_col, "AQI", "AQI_Category", "AQI_Bucket",
                           *available, "source_file", "source_line"] if c in sel]
export_cols = list(dict.fromkeys(export_cols))
st.download_button("Download filtered observations (CSV)", sel[export_cols].to_csv(index=False).encode("utf-8"),
                   file_name=f"geopulse_{name}_{entity_label}_{start}_{end}.csv".replace(" ", "_"),
                   mime="text/csv", icon=":material/download:", type="primary")
st.caption(f"{len(sel):,} rows · raw (unaggregated) cleaned observations with provenance columns.")
