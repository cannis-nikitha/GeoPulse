"""Smart City: Predictive Collision Risk & Machine Learning Models."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from src.db.conn import fetch_all, fetch_one
from src.ml.hotspot_risk import predict
from ui.components import note, page_header, panel_title

page_header("Smart City Intelligence", "Predictive Collision Risk & ML",
            "Supervised Machine Learning incident-risk model trained on multi-source spatial, temporal, and meteorological features across 267 NYC Neighborhood Tabulation Areas.")

# ------------------------------------------------------------------ Model Metadata
model_info = fetch_one("SELECT * FROM ml_models ORDER BY is_active DESC, created_at DESC LIMIT 1")
if model_info:
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Active Model", model_info.get("model_name", "RandomForest"))
    m2.metric("Version", model_info.get("version", "v1.0"))
    m3.metric("Target", "High Crash Risk (p90)")
    m4.metric("Status", "ACTIVE" if model_info.get("is_active") else "DEPLOYED")

# ------------------------------------------------------------------ Risk Ranking Forecast
panel_title("Neighborhood Collision Risk Forecast")
note("Estimates incident likelihood per neighborhood based on historical baselines, day-of-week traffic profiles, and forecasted precipitation.")

c1, c2 = st.columns([1, 1])
top_n = c1.slider("Show Top High-Risk Neighborhoods", 5, 50, 15, step=5)
from datetime import date
sel_date = c2.date_input("Target Evaluation Date", value=date(2023, 12, 31),
                         min_value=date(2020, 2, 1), max_value=date(2024, 1, 1))

pred_res = predict(day=sel_date, top=top_n)

pred_items = pred_res.get("items", [])
p_df = pd.DataFrame(pred_items)

if not p_df.empty:
    fig = px.bar(p_df, x="risk_score", y="name", orientation="h",
                 color="risk_score", color_continuous_scale="Viridis",
                 labels={"risk_score": "Predictive Risk Index (0–1)", "name": "Neighborhood (NTA)"},
                 title=f"Top {top_n} Highest Collision Risk Zones on {sel_date}")
    fig.update_layout(height=450, margin=dict(l=0, r=0, t=30, b=0), template="plotly_dark",
                      yaxis=dict(autorange="reversed"))
    st.plotly_chart(fig, use_container_width=True)

    st.dataframe(p_df[["area_id", "name", "borough", "risk_score", "threshold_incidents", "recent_mean_7d"]],
                 use_container_width=True, hide_index=True)
