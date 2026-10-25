"""Smart City: Weather Impact & Multi-Source Statistical Correlation."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from src.analytics.correlation import correlate, rainfall_vs_incidents
from ui.components import note, page_header, panel_title

page_header("Smart City Intelligence", "Weather Impact & Statistical Correlation",
            "Multi-source heterogeneous data correlation: Open-Meteo weather observations vs. NYPD collision frequency and DOT traffic speeds.")

# ------------------------------------------------------------------ Mann-Whitney U Wet vs Dry Days
panel_title("Rainfall Impact on Incident Frequency (Mann-Whitney U Test)")
note("Non-parametric hypothesis testing comparing collision frequencies on <b>wet days (≥ 5 mm rainfall)</b> vs. <b>dry days (&lt; 5 mm rainfall)</b> across NYC boroughs.")

wet_res = rainfall_vs_incidents()
borough_wet_data = wet_res.get("boroughs", [])
w_df = pd.DataFrame(borough_wet_data)

if not w_df.empty:
    b1, b2, b3 = st.columns(3)
    b1.metric("Wet Days Citywide Avg", f"{w_df['mean_incidents_wet'].mean():.1f} crashes/day")
    b2.metric("Dry Days Citywide Avg", f"{w_df['mean_incidents_dry'].mean():.1f} crashes/day")
    diff_pct = ((w_df['mean_incidents_wet'].mean() - w_df['mean_incidents_dry'].mean()) / w_df['mean_incidents_dry'].mean()) * 100
    b3.metric("Rain Impact Change", f"{diff_pct:+.1f}%")

    st.dataframe(w_df[["borough", "wet_days", "dry_days", "mean_incidents_wet", "mean_incidents_dry", "pct_difference", "mann_whitney_p"]],
                 use_container_width=True, hide_index=True)

# ------------------------------------------------------------------ Interactive Correlation Matrix
panel_title("Cross-Domain Metric Correlation Explorer")
c1, c2, c3 = st.columns(3)
var_x = c1.selectbox("Independent Variable (X)", ["precip_mm", "snow_cm", "temp_c", "speed_kmh", "pm25"], index=0)
var_y = c2.selectbox("Dependent Variable (Y)", ["incidents", "casualty_incidents", "speed_kmh"], index=0)
method = c3.selectbox("Statistical Method", ["spearman", "pearson"], index=0)

corr_result = correlate(x=var_x, y=var_y, method=method)

m1, m2, m3, m4 = st.columns(4)
m1.metric("Correlation (r)", f"{corr_result.get('r', 0):.4f}")
m2.metric("p-value", f"{corr_result.get('p_value', 1):.4e}")
m3.metric("Association Strength", corr_result.get("strength", "negligible").title())
m4.metric("Sample Size", f"{corr_result.get('n_pairs', 0):,} pairs")

note(f"<b>Statistical Interpretation:</b> {corr_result.get('note', '')}")
