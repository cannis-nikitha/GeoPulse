"""Smart City: NYPD Traffic Collisions & Spatial Hotspots."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import pydeck as pdk
import streamlit as st

from src.db.conn import fetch_all, fetch_one
from ui import theme
from ui.components import empty_state, fmt_int, note, page_header, panel_title

page_header("Smart City Intelligence", "Traffic Collisions & Spatial Hotspots",
            "Spatial Big Data intelligence on 287,000+ NYPD collision records across New York City (2019–2023).")

# ------------------------------------------------------------------ KPIs
stats = fetch_one("""
    SELECT count(*) AS total_incidents,
           coalesce(sum(persons_injured), 0) AS total_injured,
           coalesce(sum(persons_killed), 0) AS total_killed,
           count(*) FILTER (WHERE severity = 'fatal') AS fatal_incidents
    FROM incidents
""")

k1, k2, k3, k4 = st.columns(4)
k1.metric("Total Incidents", f"{stats['total_incidents']:,}")
k2.metric("Persons Injured", f"{stats['total_injured']:,}")
k3.metric("Persons Killed", f"{stats['total_killed']:,}")
k4.metric("Fatal Collisions", f"{stats['fatal_incidents']:,}")

# ------------------------------------------------------------------ Filters
with st.container(border=True):
    f1, f2, f3 = st.columns([1.5, 1.5, 2])
    borough = f1.selectbox("Filter Borough", ["All Boroughs", "MANHATTAN", "BROOKLYN", "QUEENS", "BRONX", "STATEN ISLAND"])
    severity = f2.selectbox("Severity Level", ["All Severities", "fatal", "injury", "property_damage"])
    sample_size = f3.slider("Map Display Sample", 500, 5000, 1500, step=500,
                            help="Renders top recent incidents within selection for high-performance rendering.")

# Query filtered incidents
where_clauses = ["geom IS NOT NULL"]
params = []
if borough != "All Boroughs":
    where_clauses.append("upper(borough) = %s")
    params.append(borough)
if severity != "All Severities":
    where_clauses.append("severity = %s")
    params.append(severity)

where_sql = " AND ".join(where_clauses)
incidents_rows = fetch_all(f"""
    SELECT incident_id, occurred_at_local::date AS incident_date, borough, severity,
           persons_injured, persons_killed, ST_Y(geom) AS lat, ST_X(geom) AS lon
    FROM incidents
    WHERE {where_sql}
    ORDER BY occurred_at_local DESC
    LIMIT %s
""", (*params, sample_size))

inc_df = pd.DataFrame(incidents_rows)

# ------------------------------------------------------------------ Spatial Map
panel_title("NYC Collision Incident Map", f"Showing {len(inc_df):,} incidents")
if not inc_df.empty:
    # Color mapping: fatal = red, injury = amber, property_damage = cyan
    def get_color(sev):
        if sev == "fatal":
            return [239, 68, 68, 200]
        if sev == "injury":
            return [245, 158, 11, 180]
        return [59, 130, 246, 140]

    inc_df["color"] = inc_df["severity"].apply(get_color)

    view_state = pdk.ViewState(latitude=40.7128, longitude=-74.0060, zoom=10.5, pitch=35)
    layer = pdk.Layer(
        "ScatterplotLayer",
        data=inc_df,
        get_position=["lon", "lat"],
        get_color="color",
        get_radius=60,
        radius_min_pixels=3,
        radius_max_pixels=15,
        pickable=True,
    )

    deck = pdk.Deck(
        layers=[layer],
        initial_view_state=view_state,
        tooltip={"text": "Incident: {incident_id}\nDate: {incident_date}\nSeverity: {severity}\nInjured: {persons_injured}, Killed: {persons_killed}"},
        map_style=pdk.map_styles.CARTO_DARK,
    )
    st.pydeck_chart(deck)
else:
    empty_state("No Incidents Found", "Try adjusting the filters above.")

# ------------------------------------------------------------------ Proximity & Hotspots
col_left, col_right = st.columns(2)

with col_left:
    panel_title("Proximity Search (ST_DWithin)")
    landmarks = {
        "Times Square (Manhattan)": (40.7580, -73.9855),
        "Downtown Brooklyn": (40.6928, -73.9875),
        "Flushing Main St (Queens)": (40.7597, -73.8300),
        "Grand Concourse (Bronx)": (40.8350, -73.9200),
        "St. George (Staten Island)": (40.6430, -74.0740)
    }
    sel_landmark = st.selectbox("Select Center Point", list(landmarks.keys()))
    radius = st.slider("Search Radius (Meters)", 200, 3000, 1000, step=100)
    c_lat, c_lon = landmarks[sel_landmark]

    near_stats = fetch_one("""
        SELECT count(*) AS count,
               coalesce(sum(persons_injured), 0) AS injured,
               coalesce(sum(persons_killed), 0) AS killed
        FROM incidents
        WHERE ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(%s, %s), 4326)::geography, %s)
    """, (c_lon, c_lat, radius))

    st.write(f"**Results within {radius:,} meters of {sel_landmark}:**")
    st.metric("Incidents in Radius", f"{near_stats['count']:,}")
    st.write(f"• Casualties: **{near_stats['injured']:,}** injured, **{near_stats['killed']:,}** killed.")

with col_right:
    panel_title("Top 500m Collision Hotspots")
    from src.analytics.spatial import IncidentFilter, hotspots
    hs = hotspots(IncidentFilter(), cell_m=500, top=10)["items"]
    hs_df = pd.DataFrame(hs)
    if not hs_df.empty:
        hs_df["cell_label"] = [f"Cell ({r['gx']},{r['gy']})" for _, r in hs_df.iterrows()]
        fig = px.bar(hs_df, x="incidents", y="cell_label", orientation="h",
                     color="incidents", color_continuous_scale="Reds",
                     labels={"incidents": "Collision Count", "cell_label": "Grid Cell"},
                     title="Top High-Density Crash Clusters")
        fig.update_layout(height=320, margin=dict(l=0, r=0, t=30, b=0), template="plotly_dark",
                          yaxis=dict(autorange="reversed"))
        st.plotly_chart(fig, use_container_width=True)
