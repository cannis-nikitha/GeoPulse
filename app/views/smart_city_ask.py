"""Smart City: Ask GeoPulse - Natural-Language Query Assistant."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import pydeck as pdk
import streamlit as st

from src.nlq.engine import ask
from ui.components import note, page_header, panel_title

page_header("Smart City Intelligence", "Ask GeoPulse (AI Analytics Assistant)",
            "Natural-Language Query assistant executing approved analytical queries, spatial aggregations, and hypothesis tests against the Big Data backend.")

# ------------------------------------------------------------------ Example Question Chips
st.write("**Click an example query or type your own question below:**")
examples = [
    "Where are the accident hotspots?",
    "Which five areas recorded the most incidents last month?",
    "How does rainfall relate to incident frequency?",
    "Which pollution stations exceeded 35?",
    "Which areas show increasing incident activity?",
    "Compare boroughs"
]

c_cols = st.columns(3)
selected_example = None
for i, ex in enumerate(examples):
    if c_cols[i % 3].button(ex, key=f"ex_{i}", use_container_width=True):
        selected_example = ex

# ------------------------------------------------------------------ Query Input
user_q = st.text_input("Enter your question in plain English:",
                       value=selected_example or "Where are the accident hotspots?",
                       placeholder="e.g. Which five areas recorded the most incidents?")

if st.button("Run Analysis", type="primary", use_container_width=True):
    with st.spinner("Analyzing data..."):
        ans = ask(user_q)

    st.divider()

    # Interpretation & Chips
    interp = ans.get("interpretation", {})
    intent = interp.get("intent", "unknown")
    slots = interp.get("slots", {})

    c1, c2, c3 = st.columns(3)
    c1.metric("Classified Intent", intent)
    c2.metric("Status", ans.get("status", "").upper())
    c3.metric("Execution Latency", f"{ans.get('elapsed_ms', 0)} ms")

    # Summary Answer
    if ans.get("summary"):
        st.info(f"**Insight:** {ans['summary']}")

    # Raw Data Visualization
    raw_data = ans.get("data")
    viz = ans.get("visualization", {})

    if isinstance(raw_data, list) and raw_data:
        df = pd.DataFrame(raw_data)

        # Map visualization if coordinates exist
        if viz.get("type") == "map" and "lat" in df.columns and "lon" in df.columns:
            panel_title("Spatial Visualization")
            view_state = pdk.ViewState(latitude=df["lat"].dropna().mean(),
                                       longitude=df["lon"].dropna().mean(), zoom=11)
            layer = pdk.Layer(
                "ScatterplotLayer",
                data=df,
                get_position=["lon", "lat"],
                get_color=[239, 68, 68, 200],
                get_radius=100,
                radius_min_pixels=4,
                pickable=True
            )
            st.pydeck_chart(pdk.Deck(layers=[layer], initial_view_state=view_state,
                                     map_style=pdk.map_styles.CARTO_DARK))

        # Bar chart if configured
        elif viz.get("type") == "bar" and viz.get("x") in df.columns and viz.get("y") in df.columns:
            panel_title("Distribution Chart")
            fig = px.bar(df, x=viz["x"], y=viz["y"], color=viz["y"], color_continuous_scale="Teal",
                         template="plotly_dark")
            st.plotly_chart(fig, use_container_width=True)

        panel_title("Query Result Data")
        st.dataframe(df, use_container_width=True, hide_index=True)

    elif isinstance(raw_data, dict):
        st.json(raw_data)

    elif ans.get("message"):
        st.warning(ans["message"])
