"""Spatial intelligence: map of cities at cited reference points, Haversine lookups, comparisons."""

import pandas as pd
import pydeck as pdk
import streamlit as st

import data
from src import config
from src.etl.schema import AQI_CATEGORIES, AQI_CATEGORY_RANGES, POLLUTANTS
from src.spatial.haversine import nearest
from ui import charts, theme
from ui.components import empty_state, fmt_int, fmt_num, kv, legend, note, page_header, panel_title

page_header("Monitor", "Spatial intelligence",
            "Geographic comparison of city air quality at verified reference coordinates, with great-circle "
            "(Haversine) proximity analysis.", chips=data.header_chips(), services=data.services_summary())

df = data.city_day()
ref, ref_report = data.city_reference()
stations = data.stations()
sd = data.station_day()
st_coords, st_report = data.station_coordinates()
if df is None:
    empty_state("Processed data not found", "Run `python run_etl.py`.")
    st.stop()

# ------------------------------------------------------------------ controls
with st.container(border=True, key="gp_controls_spatial"):
    c = st.columns([1.1, 1.6, 1.6, 2.2], vertical_alignment="bottom")
    metric = c[0].selectbox("Colour and size by", ["AQI"] + [p for p in POLLUTANTS if p in df],
                            key="sp_metric", help="Markers are always coloured by mean AQI category; "
                                                  "this selects the value shown in tooltips and tables.")
    with c[1]:
        start, end = data.range_select(key="sp_range")
    aqi_lo, aqi_hi = c[2].slider("Mean AQI range", 0, 500, (0, 500), step=10, key="sp_aqi",
                                 help="Show only cities whose mean AQI over the period falls in this range.")
    all_cities = sorted(df["City"].unique())
    chosen = c[3].multiselect("Cities", all_cities, default=[], placeholder="All cities", key="sp_cities")

period = df[(df["Date"] >= pd.Timestamp(start)) & (df["Date"] <= pd.Timestamp(end))]
agg = period.groupby("City").agg(
    mean_aqi=("AQI", "mean"), max_aqi=("AQI", "max"), days=("Date", "nunique"),
    aqi_days=("AQI", "count"), metric_mean=(metric, "mean"), last_date=("Date", "max")).reset_index()
latest = (period.dropna(subset=["AQI"]).sort_values("Date").groupby("City").tail(1)[["City", "Date", "AQI"]]
          .rename(columns={"Date": "latest_date", "AQI": "latest_aqi"}))
agg = agg.merge(latest, on="City", how="left")
if stations is not None:
    cat_counts = stations.groupby("City")["StationId"].nunique().rename("stations_catalogued")
    agg = agg.merge(cat_counts, left_on="City", right_index=True, how="left")
if sd is not None:
    rep = sd[(sd["Date"] >= pd.Timestamp(start)) & (sd["Date"] <= pd.Timestamp(end))]
    agg = agg.merge(rep.groupby("City")["StationId"].nunique().rename("stations_reporting"),
                    left_on="City", right_index=True, how="left")
for col in ("stations_catalogued", "stations_reporting"):
    agg[col] = agg.get(col, pd.Series(0, index=agg.index)).fillna(0).astype(int)

mapped = agg.merge(ref[["City", "State", "Latitude", "Longitude", "geonames_id", "geonames_name", "match_method"]],
                   on="City", how="inner")
unmapped = sorted(set(agg["City"]) - set(mapped["City"]))
visible = mapped[(mapped["mean_aqi"].between(aqi_lo, aqi_hi)) | (mapped["mean_aqi"].isna() & (aqi_lo == 0))]
if chosen:
    visible = visible[visible["City"].isin(chosen)]

# ------------------------------------------------------------------ coverage statement
n_station_coords = len(st_coords) if not st_coords.empty else 0
note(f"<b>Coordinate integrity.</b> {len(mapped)} of {len(agg)} cities are drawn at "
     f"<b>GeoNames city reference points</b> (CC BY 4.0, matched on name + state) - these locate the city, "
     f"<b>not</b> a monitoring station. "
     + (f"Not mapped: <b>{', '.join(unmapped)}</b> (no verifiable reference point; see Data quality). "
        if unmapped else "")
     + (f"{n_station_coords} station(s) plotted from data/raw/station_coordinates.csv. "
        if n_station_coords else
        f"<b>Stations are not plotted</b>: stations.csv lists {len(stations) if stations is not None else 0} "
        "stations but carries no latitude/longitude, and GeoPulse does not guess locations. "
        "Supply data/raw/station_coordinates.csv to enable station markers. ")
     + "Basemap tiles are streamed from CARTO and need internet access; analysis below works offline.", "warn")

# ------------------------------------------------------------------ map
if visible.empty:
    empty_state("No cities match the filters", "Widen the AQI range or clear the city filter.")
    st.stop()

sel_city = st.session_state.get("gp_city")
vis = visible.copy()
vis["rgb"] = vis["mean_aqi"].map(lambda v: charts.hex_to_rgb(charts.aqi_color(v)) + [215])
max_days = max(1, int(vis["days"].max()))
vis["radius"] = 7 + 9 * (vis["days"] / max_days)
vis["line"] = vis["City"].map(lambda c: [230, 237, 247, 255] if c == sel_city else [11, 17, 32, 200])
vis["mean_aqi_txt"] = vis["mean_aqi"].map(lambda v: fmt_num(v, 0))
vis["metric_txt"] = vis["metric_mean"].map(lambda v: fmt_num(v, 1))
vis["latest_txt"] = vis.apply(lambda r: f"{fmt_num(r.latest_aqi, 0)} on {r.latest_date:%Y-%m-%d}"
                              if pd.notna(r.latest_date) else "—", axis=1)
vis["coords_txt"] = vis.apply(lambda r: f"{r.Latitude:.4f}, {r.Longitude:.4f}", axis=1)
unit = "" if metric == "AQI" else f" {POLLUTANTS[metric]}"

layers = [
    pdk.Layer("ScatterplotLayer", id="cities", data=vis, get_position="[Longitude, Latitude]",
              get_fill_color="rgb", get_line_color="line", stroked=True, line_width_min_pixels=1.5,
              radius_units='"pixels"', get_radius="radius", pickable=True, auto_highlight=True,
              highlight_color=[54, 214, 197, 120]),
    pdk.Layer("TextLayer", id="labels", data=vis, get_position="[Longitude, Latitude]", get_text="City",
              get_size=11, get_color=[200, 211, 227, 210], get_pixel_offset=[0, -18],
              font_family='"Inter, Segoe UI, sans-serif"', font_weight=500,
              font_settings={"sdf": True}, outline_width=3, outline_color=[8, 13, 24, 255]),
]
if n_station_coords:
    sc = st_coords.copy()
    layers.append(pdk.Layer("ScatterplotLayer", id="stations", data=sc, get_position="[Longitude, Latitude]",
                            get_fill_color=[96, 165, 250, 230], radius_units='"pixels"', get_radius=4,
                            pickable=True))

tooltip = {
    "html": ("<div style='font-family:Inter,sans-serif;font-size:12px;line-height:1.5'>"
             "<b style='font-size:13px'>{City}</b> · {State}<br/>"
             "Mean AQI <b>{mean_aqi_txt}</b> · max {max_aqi}<br/>"
             f"Mean {metric}: <b>{{metric_txt}}</b>{unit}<br/>"
             "Latest recorded AQI: {latest_txt}<br/>"
             "Days in period: {days} · stations reporting: {stations_reporting}<br/>"
             "<span style='color:#8796AD'>City reference point {coords_txt} (GeoNames {geonames_id})<br/>"
             "Not a station location · historical data</span></div>"),
    "style": {"backgroundColor": "#0E1626", "color": "#E6EDF7", "border": "1px solid #263349",
              "borderRadius": "6px", "padding": "8px 10px"},
}
deck = pdk.Deck(layers=layers, tooltip=tooltip, map_provider="carto", map_style=config.BASEMAP_STYLE,
                initial_view_state=pdk.ViewState(latitude=22.6, longitude=80.8, zoom=3.85, pitch=0))

m, side = st.columns([2.4, 1])
with m, st.container(border=True):
    panel_title("Monitoring footprint", f"{len(vis)} cities · marker size ∝ days of data · click to select")
    event = st.pydeck_chart(deck, height=560, on_select="rerun", selection_mode="single-object", key="sp_map",
                            alt="Map of Indian cities coloured by mean AQI")
    legend([(f"{name} ({AQI_CATEGORY_RANGES[name]})", color) for _, name, color in AQI_CATEGORIES]
           + [("No AQI in period", theme.FAINT)])

picked = None
try:
    objs = event.selection.get("objects", {}).get("cities", [])
    if objs:
        picked = objs[0]["City"]
        st.session_state.gp_city = picked
except AttributeError:
    pass
focus_city = picked or (sel_city if sel_city in set(mapped["City"]) else vis.iloc[0]["City"])

with side, st.container(border=True):
    row = mapped[mapped["City"] == focus_city]
    panel_title(f"Selected · {focus_city}", "click a marker to change")
    if row.empty:
        empty_state("Not on the map", f"{focus_city} has no verified reference point.")
    else:
        r = row.iloc[0]
        st.html(f"<div style='display:flex;align-items:baseline;gap:.6rem;margin:.2rem 0 .6rem'>"
                f"<span style='font-size:2rem;font-weight:650;color:{charts.aqi_color(r.mean_aqi)}'>"
                f"{fmt_num(r.mean_aqi, 0)}</span><span style='color:{theme.MUTED};font-size:.8rem'>"
                f"mean AQI · {start:%b %Y} – {end:%b %Y}</span></div>")
        latest_txt = (f"{fmt_num(r.latest_aqi, 0)} on {r.latest_date:%Y-%m-%d}"
                      if pd.notna(r.latest_date) else "—")
        kv([("State", r.State), ("Latest recorded AQI", latest_txt),
            ("Max daily AQI", fmt_num(r.max_aqi, 0)), (f"Mean {metric}", f"{fmt_num(r.metric_mean)}{unit}"),
            ("Days with data", fmt_int(r.days)), ("Stations catalogued", fmt_int(r.stations_catalogued)),
            ("Stations reporting", fmt_int(r.stations_reporting)),
            ("Reference point", f"{r.Latitude:.4f}, {r.Longitude:.4f}"),
            ("GeoNames", f"{r.geonames_name} (id {r.geonames_id}, {r.match_method.replace('_', ' ')})")])
        if stations is not None:
            cat = stations[stations["City"] == focus_city][["StationId", "StationName", "Status"]]
            if sd is not None:
                days = (sd[(sd["City"] == focus_city) & (sd["Date"] >= pd.Timestamp(start))
                           & (sd["Date"] <= pd.Timestamp(end))].groupby("StationId")["AQI"].agg(["count", "mean"]))
                cat = cat.merge(days, left_on="StationId", right_index=True, how="left")
            st.caption(f"Station catalogue for {focus_city} (no coordinates in source data)")
            st.dataframe(cat, hide_index=True, height=210, column_config={
                "StationName": "Station", "count": st.column_config.NumberColumn("AQI days", format="%d"),
                "mean": st.column_config.NumberColumn("Mean AQI", format="%.0f")})

# ------------------------------------------------------------------ nearest lookup + comparison
a, b = st.columns([1, 1.6])
with a, st.container(border=True):
    panel_title("Nearest monitored cities", "Haversine great-circle distance")
    mode = st.segmented_control("Query point", ["Coordinates", "From a city"], default="Coordinates",
                                key="sp_mode", label_visibility="collapsed") or "Coordinates"
    if mode == "Coordinates":
        q1, q2 = st.columns(2)
        qlat = q1.number_input("Latitude", -90.0, 90.0, 28.5355, step=0.01, format="%.4f", key="sp_lat")
        qlon = q2.number_input("Longitude", -180.0, 180.0, 77.3910, step=0.01, format="%.4f", key="sp_lon")
        st.caption("Default: Noida, Uttar Pradesh (28.5355, 77.3910) - not itself in the dataset.")
        exclude = None
    else:
        src = st.selectbox("City", sorted(mapped["City"]), key="sp_from")
        sr = mapped[mapped["City"] == src].iloc[0]
        qlat, qlon, exclude = sr.Latitude, sr.Longitude, src
    pts = mapped if exclude is None else mapped[mapped["City"] != exclude]
    near = nearest(qlat, qlon, pts[["City", "State", "Latitude", "Longitude", "mean_aqi"]], k=5)
    st.dataframe(near[["City", "State", "distance_km", "mean_aqi"]], hide_index=True, column_config={
        "distance_km": st.column_config.NumberColumn("Distance (km)", format="%.1f"),
        "mean_aqi": st.column_config.NumberColumn("Mean AQI", format="%.0f")})
    st.caption("d = 2R·asin(√(sin²(Δφ/2) + cos φ₁·cos φ₂·sin²(Δλ/2))), R = 6,371.0088 km. "
               "Distances are between city reference points, not stations.")

with b, st.container(border=True):
    panel_title("City comparison", f"{start:%d %b %Y} – {end:%d %b %Y} · sorted by mean AQI")
    table = mapped.sort_values("mean_aqi", ascending=False)[
        ["City", "State", "mean_aqi", "max_aqi", "metric_mean", "aqi_days", "stations_reporting",
         "stations_catalogued", "Latitude", "Longitude"]]
    st.dataframe(table, hide_index=True, height=360, column_config={
        "mean_aqi": st.column_config.ProgressColumn("Mean AQI", min_value=0, max_value=500, format="%.0f"),
        "max_aqi": st.column_config.NumberColumn("Max AQI", format="%.0f"),
        "metric_mean": st.column_config.NumberColumn(f"Mean {metric}{unit}", format="%.1f"),
        "aqi_days": st.column_config.NumberColumn("AQI days", format="%d"),
        "stations_reporting": st.column_config.NumberColumn("Stations reporting", format="%d"),
        "stations_catalogued": st.column_config.NumberColumn("Catalogued", format="%d"),
        "Latitude": st.column_config.NumberColumn("Ref. lat", format="%.4f"),
        "Longitude": st.column_config.NumberColumn("Ref. lon", format="%.4f")})
