"""
GeoPulse - Real-Time Spatial Big Data Analytics and Air Quality Intelligence.

Entry point:  python -m streamlit run app/streamlit_app.py
"""

from __future__ import annotations

import sys
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = APP_DIR.parent
for p in (str(PROJECT_ROOT), str(APP_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import streamlit as st

st.set_page_config(page_title="GeoPulse", page_icon=str(APP_DIR / "assets" / "icon.svg"),
                   layout="wide", initial_sidebar_state="expanded")

import data  # noqa: E402
from ui import theme  # noqa: E402
from ui.components import status_badge  # noqa: E402

theme.inject_css()
st.logo(str(APP_DIR / "assets" / "logo.svg"), size="large", icon_image=str(APP_DIR / "assets" / "icon.svg"))

V = APP_DIR / "views"
pages = {
    "Smart City Intelligence": [
        st.Page(V / "smart_city_incidents.py", title="Incidents & Hotspots", icon=":material/emergency:", default=True),
        st.Page(V / "smart_city_congestion.py", title="Traffic & Congestion", icon=":material/traffic:"),
        st.Page(V / "smart_city_weather.py", title="Weather & Correlation", icon=":material/thunderstorm:"),
        st.Page(V / "smart_city_routing.py", title="Emergency Routing", icon=":material/local_hospital:"),
        st.Page(V / "smart_city_risk.py", title="Predictive Risk (ML)", icon=":material/psychology:"),
        st.Page(V / "smart_city_alerts.py", title="Live Stream & Alerts", icon=":material/notifications_active:"),
        st.Page(V / "smart_city_ask.py", title="Ask GeoPulse (AI)", icon=":material/chat:"),
    ],
    "Air Quality Monitor": [
        st.Page(V / "overview.py", title="Executive overview", icon=":material/space_dashboard:"),
        st.Page(V / "explorer.py", title="Air quality explorer", icon=":material/query_stats:"),
        st.Page(V / "spatial.py", title="Spatial intelligence", icon=":material/map:"),
    ],
    "Pipelines & Batch": [
        st.Page(V / "streaming.py", title="Streaming operations", icon=":material/stream:"),
        st.Page(V / "predictive.py", title="Predictive analytics", icon=":material/model_training:"),
        st.Page(V / "quality.py", title="Data engineering & quality", icon=":material/fact_check:"),
    ],
    "Platform": [
        st.Page(V / "architecture.py", title="Big Data architecture", icon=":material/account_tree:"),
        st.Page(V / "status.py", title="System status", icon=":material/monitor_heart:"),
    ],
}
nav = st.navigation(pages, position="sidebar", expanded=True)
data.init_state()

with st.sidebar:
    st.html('<div class="gp-side-h" style="margin-top:1.2rem">Live services</div>')
    rows = "".join(
        f'<div><i class="gp-dot" style="background:{theme.STATE_COLORS.get(s, theme.MUTED)}"></i>'
        f'<span class="lbl">{name}</span><span class="st">{status_badge(s)}</span></div>'
        for name, s in data.services_summary().items())
    st.html(f'<div class="gp-side-status">{rows}</div>')
    st.caption("Status from real broker, PostGIS, MinIO and container checks. "
               "Smart City data: NYC Collisions, DOT Speeds, Open-Meteo, EPA AQS (2019–2023).")

nav.run()
