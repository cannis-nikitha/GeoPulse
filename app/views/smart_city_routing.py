"""Smart City: Emergency Facilities & OSRM Dispatch Routing."""

from __future__ import annotations

import pandas as pd
import pydeck as pdk
import streamlit as st

from src.db.conn import fetch_all, fetch_one
from src.facilities.routing import facility_route_analysis
from ui.components import note, page_header, panel_title

page_header("Smart City Intelligence", "Emergency Facilities & Dispatch Routing",
            "Spatial proximity analysis and OSRM road-network route optimization for 785 NYC healthcare facilities and FDNY firehouses.")

# ------------------------------------------------------------------ Facilities Map Overview
fac_summary = fetch_all("""
    SELECT facility_type, count(*) AS count FROM facilities GROUP BY facility_type ORDER BY count DESC
""")
f_cols = st.columns(len(fac_summary))
for i, r in enumerate(fac_summary):
    f_cols[i].metric(r["facility_type"].replace("_", " ").title(), f"{r['count']:,}")

# ------------------------------------------------------------------ Interactive Dispatch Simulator
panel_title("Incident-to-Facility Emergency Dispatch Simulator")
note("Select a severe traffic incident from the database or enter custom coordinates. The engine finds the closest healthcare/emergency facility and computes road-network distance ($km$) and driving duration ($min$).")

severe_incidents = fetch_all("""
    SELECT incident_id, occurred_at_local::date AS date, borough, severity,
           persons_injured, persons_killed, ST_Y(geom) AS lat, ST_X(geom) AS lon
    FROM incidents
    WHERE severity IN ('fatal', 'injury') AND geom IS NOT NULL
    ORDER BY occurred_at_local DESC
    LIMIT 20
""")

inc_options = {f"{r['incident_id']} ({r['borough']}, {r['severity']} - {r['persons_injured']} injured)": r for r in severe_incidents}
sel_key = st.selectbox("Select Severe NYPD Collision", list(inc_options.keys()))
sel_inc = inc_options[sel_key]

target_type = st.selectbox("Target Facility Type", ["hospital", "firehouse", "urgent_care"])

route_data = facility_route_analysis(lat=sel_inc["lat"], lon=sel_inc["lon"], k=5, types=[target_type])

items = route_data.get("items", [])
top_fac = items[0] if items else {}
routing_meta = route_data.get("routing", {}) or {}

m1, m2, m3, m4 = st.columns(4)
m1.metric("Nearest Facility", top_fac.get("name", "Unknown"))
dist_val = (top_fac.get("road_distance_m") / 1000) if top_fac.get("road_distance_m") is not None else (top_fac.get("straight_line_m", 0) / 1000)
dur_val = top_fac.get("road_travel_min") if top_fac.get("road_travel_min") is not None else (top_fac.get("straight_line_m", 0) / 1000 / 30 * 60)
m2.metric("Distance", f"{dist_val:.2f} km")
m3.metric("Est. Duration", f"{dur_val:.1f} min")
m4.metric("Routing Mode", routing_meta.get("engine") or "Haversine KNN")

# ------------------------------------------------------------------ Map with Route
fac_lat = top_fac.get("lat", sel_inc["lat"])
fac_lon = top_fac.get("lon", sel_inc["lon"])
points = [
    {"name": f"Incident {sel_inc['incident_id']}", "lat": sel_inc["lat"], "lon": sel_inc["lon"], "color": [239, 68, 68, 255]},
    {"name": top_fac.get("name", "Facility"), "lat": fac_lat, "lon": fac_lon, "color": [16, 185, 129, 255]}
]

view_state = pdk.ViewState(latitude=(sel_inc["lat"] + fac_lat) / 2,
                           longitude=(sel_inc["lon"] + fac_lon) / 2,
                           zoom=12.5, pitch=25)

layers = [
    pdk.Layer(
        "ScatterplotLayer",
        data=pd.DataFrame(points),
        get_position=["lon", "lat"],
        get_color="color",
        get_radius=120,
        radius_min_pixels=6,
        pickable=True
    )
]

# If route coordinates are available, add LineLayer
coords = route_data.get("route_geometry", {}).get("coordinates", [])
if coords:
    lines = []
    for i in range(len(coords) - 1):
        lines.append({
            "start": coords[i],
            "end": coords[i + 1]
        })
    layers.append(
        pdk.Layer(
            "LineLayer",
            data=pd.DataFrame(lines),
            get_source_position="start",
            get_target_position="end",
            get_color=[59, 130, 246, 200],
            get_width=4
        )
    )

st.pydeck_chart(pdk.Deck(layers=layers, initial_view_state=view_state,
                         tooltip={"text": "{name}"}, map_style=pdk.map_styles.CARTO_DARK))
