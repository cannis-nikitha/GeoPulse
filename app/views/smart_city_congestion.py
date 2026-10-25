"""Smart City: NYC DOT Road Congestion & Traffic Speeds."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from src.db.conn import fetch_all, fetch_one
from ui.components import empty_state, note, page_header, panel_title

page_header("Smart City Intelligence", "Road Congestion & Traffic Speeds",
            "NYC Department of Transportation real-time speed sensors across 137 monitored road links (250,000+ daily observations).")

# ------------------------------------------------------------------ KPIs
c_stats = fetch_one("""
    SELECT count(*) AS total_daily,
           round(avg(avg_speed_kmh)::numeric, 1) AS overall_avg_speed,
           round(min(min_speed_mph * 1.60934)::numeric, 1) AS lowest_recorded_speed,
           count(DISTINCT link_id) AS monitored_links
    FROM congestion_link_daily
""")

k1, k2, k3, k4 = st.columns(4)
k1.metric("Monitored Corridors", f"{c_stats['monitored_links']:,}")
k2.metric("Daily Observations", f"{c_stats['total_daily']:,}")
k3.metric("Citywide Avg Speed", f"{c_stats['overall_avg_speed']} km/h")
k4.metric("Slowest Bottleneck", f"{c_stats['lowest_recorded_speed']} km/h")

# ------------------------------------------------------------------ Hourly Congestion by Borough
panel_title("Hourly Traffic Speed Profile by Borough")
note("Shows average vehicle speed ($km/h$) throughout the 24-hour cycle. Notice the prominent morning (8-9 AM) and evening (4-6 PM) congestion dips.")

hourly_rows = fetch_all("""
    SELECT borough, hour_local AS hour, round(avg(avg_speed_kmh)::numeric, 1) AS avg_speed
    FROM congestion_borough_hourly
    GROUP BY borough, hour_local
    ORDER BY borough, hour_local
""")
h_df = pd.DataFrame(hourly_rows)

if not h_df.empty:
    fig = px.line(h_df, x="hour", y="avg_speed", color="borough",
                  markers=True, labels={"hour": "Hour of Day (0–23)", "avg_speed": "Avg Speed (km/h)", "borough": "Borough"},
                  title="24-Hour Diurnal Speed Curves by Borough")
    fig.update_layout(height=400, margin=dict(l=0, r=0, t=30, b=0), template="plotly_dark",
                      xaxis=dict(tickmode="linear", tick0=0, dtick=2))
    st.plotly_chart(fig, use_container_width=True)

# ------------------------------------------------------------------ Slowest Corridors & Overlap
col1, col2 = st.columns(2)

with col1:
    panel_title("Top 10 Chronic Traffic Bottlenecks")
    links_rows = fetch_all("""
        SELECT c.link_id, coalesce(r.link_name, 'Link ' || c.link_id::text) AS corridor,
               c.borough, round(avg(c.avg_speed_kmh)::numeric, 1) AS mean_speed_kmh,
               round(min(c.min_speed_mph * 1.60934)::numeric, 1) AS min_speed_kmh
        FROM congestion_link_daily c
        LEFT JOIN road_links r ON c.link_id = r.link_id
        GROUP BY c.link_id, r.link_name, c.borough
        ORDER BY mean_speed_kmh ASC
        LIMIT 10
    """)
    st.dataframe(pd.DataFrame(links_rows), use_container_width=True, hide_index=True)

with col2:
    panel_title("Adverse Condition Overlap")
    from src.analytics.correlation import overlap_conditions
    overlap_res = overlap_conditions(top=10)
    overlap_df = pd.DataFrame(overlap_res.get("items", []))
    if not overlap_df.empty:
        st.write("Neighbourhoods where **heavy traffic congestion, high collisions, and elevated pollution** simultaneously intersect:")
        st.dataframe(overlap_df[["area_id", "name", "borough", "severity_score"]], use_container_width=True, hide_index=True)
