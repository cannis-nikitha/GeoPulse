"""Smart City: Real-Time Streaming Events & Alert Rules."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from src.db.conn import fetch_all, fetch_one
from src.streaming.city_consumer import process_events_direct
from src.streaming.city_simulator import simulated_events
from ui.components import note, page_header, panel_title

page_header("Smart City Intelligence", "Real-Time Streaming & Alert Rules",
            "Continuous streaming event processing and automated alert rule evaluations (pollution thresholds, severe incident casualties, sensor staleness, and surge spikes).")

# ------------------------------------------------------------------ Stream KPIs
s_stats = fetch_one("""
    SELECT count(*) AS total_events,
           count(DISTINCT event_type) AS event_types,
           (SELECT count(*) FROM alerts) AS total_alerts,
           (SELECT count(*) FROM stream_rejects) AS rejected_events
    FROM stream_events
""")

k1, k2, k3, k4 = st.columns(4)
k1.metric("Stream Events Stored", f"{s_stats['total_events']:,}")
k2.metric("Active Alert Rules", "4 Rules")
k3.metric("Fired Alerts Count", f"{s_stats['total_alerts']:,}")
k4.metric("Validation Rejects", f"{s_stats['rejected_events']:,}")

# ------------------------------------------------------------------ Live Alerts Table
panel_title("Active Smart City Alerts")
alerts_rows = fetch_all("""
    SELECT alert_key, rule, severity, entity_id, area_id, value, threshold,
           message, created_at
    FROM alerts
    ORDER BY created_at DESC
    LIMIT 25
""")
a_df = pd.DataFrame(alerts_rows)
if not a_df.empty:
    st.dataframe(a_df, use_container_width=True, hide_index=True)
else:
    st.info("No active alerts currently stored in the database.")

# ------------------------------------------------------------------ Live Stream Burst Simulator
panel_title("Live Event Generator & Rule Trigger")
note("Inject simulated live events to test streaming ingestion, validation, and real-time alert rule evaluations without external Kafka broker dependencies.")

c1, c2 = st.columns([1, 2])
burst_count = c1.slider("Events to Simulate", 5, 50, 10)
if c2.button("🚀 Trigger Live Event Stream Burst", use_container_width=True):
    events = list(simulated_events(count=burst_count, inject_malformed=1))
    res = process_events_direct(events)
    st.success(f"Stream Burst Processed! Total: {res['total']}, Valid: {res['valid']}, Stored: {res['stored_new']}, New Alerts Fired: {res['alerts']}")
    st.rerun()

# ------------------------------------------------------------------ Sensor Health Status
panel_title("Sensor Staleness & Monitoring Health")
sensors = fetch_all("SELECT sensor_id, sensor_type, stale, data_mode, last_event_time FROM sensor_status ORDER BY sensor_id")
if sensors:
    st.dataframe(pd.DataFrame(sensors), use_container_width=True, hide_index=True)
