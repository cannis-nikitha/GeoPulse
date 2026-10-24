"""Big Data architecture: live pipeline diagram, component roles and the requirement matrix."""

from html import escape

import pandas as pd
import streamlit as st

import data
from src.ops.matrix import component_states, requirement_matrix
from ui import theme
from ui.components import legend, page_header, panel_title

page_header("Platform", "Big Data architecture",
            "How data flows from the raw CPCB files to the dashboard. Every component state is derived from real "
            "checks and recorded run artifacts.", chips=data.header_chips(), services=data.services_summary())

checks = data.health_checks()
comp = component_states(checks)

W, H = 250, 96
NODES = {  # key: (x, y, title, tech)
    "sources": (20, 24, "Historical CSV sources", "5 Kaggle CPCB files · 3.4 M rows"),
    "etl": (320, 24, "Python ETL & validation", "pandas · chunked · Parquet"),
    "spark_batch": (620, 24, "Spark RDD & Spark SQL", "Apache Spark 3.5.6 batch"),
    "kafka": (920, 24, "Kafka producer & topic", "Apache Kafka 3.9 · KRaft"),
    "streaming": (920, 214, "Structured Streaming", "Kafka source · schema · checkpoints"),
    "windows": (620, 214, "Windowed aggregation", "1 h tumbling · 2 h watermark"),
    "hbase": (320, 214, "HBase wide-column store", "HBase 2.1 · Thrift · happybase"),
    "dashboard": (20, 214, "GeoPulse dashboard", "Streamlit · Plotly · PyDeck"),
    "ml": (20, 404, "Spark ML training & evaluation", "pyspark.ml · chronological split"),
}
EDGES = [  # (path d, dashed)
    ("M270,72 L318,72", False), ("M570,72 L618,72", False), ("M870,72 L918,72", False),
    ("M1045,120 L1045,212", False), ("M920,262 L872,262", False), ("M620,262 L572,262", False),
    ("M320,262 L272,262", False),
    ("M445,120 L445,166 L295,166 L295,452 L272,452", True),     # processed Parquet -> Spark ML
    ("M145,404 L145,312", True),                                 # ML metrics -> dashboard
    ("M745,120 L745,182 L180,182 L180,212", True),               # Spark SQL tables -> dashboard
]


def node_svg(key: str) -> str:
    x, y, title, tech = NODES[key]
    state = comp[key]["state"]
    color = theme.STATE_COLORS.get(state, theme.MUTED)
    label = theme.STATE_LABELS.get(state, state).upper()
    return f"""
    <g>
      <title>{escape(comp[key]['detail'])}</title>
      <rect x="{x}" y="{y}" width="{W}" height="{H}" rx="8" fill="{theme.PANEL}" stroke="{theme.BORDER}"/>
      <rect x="{x}" y="{y}" width="3" height="{H}" rx="1.5" fill="{color}"/>
      <text x="{x + 16}" y="{y + 30}" fill="{theme.TEXT}" font-size="14" font-weight="600">{escape(title)}</text>
      <text x="{x + 16}" y="{y + 51}" fill="{theme.MUTED}" font-size="11.5">{escape(tech)}</text>
      <rect x="{x + 16}" y="{y + 64}" width="{len(label) * 7.2 + 18}" height="19" rx="4" fill="{color}22" stroke="{color}66"/>
      <circle cx="{x + 25}" cy="{y + 73.5}" r="3" fill="{color}"/>
      <text x="{x + 32}" y="{y + 77.5}" fill="{color}" font-size="10" font-weight="600" letter-spacing=".6">{label}</text>
    </g>"""


DASH = 'stroke-dasharray="5 4" '
edges = "".join(
    f'<path d="{d}" fill="none" stroke="{theme.VIOLET if dashed else theme.SKY}" stroke-width="1.6" '
    f'{DASH if dashed else ""}marker-end="url(#{"arrv" if dashed else "arr"})" opacity=".85"/>'
    for d, dashed in EDGES)
svg = f"""
<svg viewBox="0 0 1190 520" width="100%" xmlns="http://www.w3.org/2000/svg"
     style="font-family:Inter,Segoe UI,sans-serif;max-width:1190px">
  <defs>
    <marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto">
      <path d="M0,0 L10,5 L0,10 z" fill="{theme.SKY}"/></marker>
    <marker id="arrv" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto">
      <path d="M0,0 L10,5 L0,10 z" fill="{theme.VIOLET}"/></marker>
  </defs>
  <text x="20" y="14" fill="{theme.FAINT}" font-size="10.5" letter-spacing="1.2">BATCH PATH</text>
  <text x="920" y="204" fill="{theme.FAINT}" font-size="10.5" letter-spacing="1.2">STREAMING PATH</text>
  <text x="310" y="398" fill="{theme.FAINT}" font-size="10.5" letter-spacing="1.2">ML PATH (separate training &amp; evaluation)</text>
  {edges}
  {''.join(node_svg(k) for k in NODES)}
</svg>"""

with st.container(border=True):
    panel_title("Pipeline topology", "hover a component for its live check detail")
    st.markdown(f"<div style='overflow-x:auto;padding:.3rem 0'>{' '.join(svg.split())}</div>",
                unsafe_allow_html=True)
    legend([(theme.STATE_LABELS[s], theme.STATE_COLORS[s]) for s in theme.STATE_COLORS]
           + [("Solid: data flow", theme.SKY), ("Dashed: analytical outputs to the dashboard", theme.VIOLET)])

ROLES = [
    ("sources", "Historical CSV sources", "city_day, city_hour, station_day, station_hour and stations from the "
     "Kaggle CPCB dataset (2015-2020). Historical, IST timestamps, no coordinates.", "data/raw/"),
    ("etl", "Python ETL & validation", "Full chunked profiling, explicit-format IST parsing, plausibility limits "
     "(nulled, never zero-filled), natural-key dedupe, CPCB categories, provenance, Parquet + reports.",
     "src/etl/ · run_etl.py"),
    ("spark_batch", "Spark RDD & Spark SQL", "RDD transformations/actions over the cleaned CSV; Spark SQL temp "
     "views over city_day and the 2.6 M-row partitioned station_hour.", "src/spark/spark_rdd_demo.py, spark_sql_demo.py"),
    ("kafka", "Kafka producer & topic", "Replays cleaned hourly records as schema-v1 JSON keyed by entity, "
     "acks=all, delivery callbacks, configurable interval.", "src/streaming/kafka_producer.py"),
    ("streaming", "Spark Structured Streaming", "Kafka source with explicit schema; invalid messages split to "
     "their own sink with a reason; checkpointed micro-batches every 5 s.", "src/streaming/spark_streaming_consumer.py"),
    ("windows", "Windowed aggregation", "Event-time 1-hour tumbling windows per city/station with a 2-hour "
     "watermark; append mode to Parquet and HBase.", "outputs/streaming/windows/"),
    ("hbase", "HBase wide-column storage", "Row key SOURCE#ENTITY#reverse-epoch-ms for newest-first prefix "
     "scans; column families m (measurements) and meta (provenance).", "src/storage/"),
    ("ml", "Spark ML", "Next-day AQI with LinearRegression, RandomForest and GBT vs persistence; calendar-exact "
     "lags; chronological split; train-only imputation.", "src/spark/spark_ml_demo.py"),
    ("dashboard", "GeoPulse dashboard", "Eight pages reading processed data, Spark outputs, streaming sinks and "
     "live service checks.", "app/"),
]
cols = st.columns(3)
for i, (key, title, desc, files) in enumerate(ROLES):
    state = comp[key]["state"]
    color = theme.STATE_COLORS.get(state, theme.MUTED)
    with cols[i % 3], st.container(border=True):
        panel_title(title, theme.STATE_LABELS.get(state, state))
        st.html(f"<div style='font-size:.8rem;color:#B8C4D6;line-height:1.5'>{escape(desc)}</div>"
                f"<div style='font-size:.72rem;color:{theme.FAINT};margin-top:.45rem'><code>{escape(files)}</code></div>"
                f"<div style='font-size:.72rem;color:{color};margin-top:.35rem'>{escape(comp[key]['detail'][:160])}</div>")

with st.container(border=True):
    panel_title("Academic requirement matrix", "status computed from artifacts on disk and live checks")
    matrix = pd.DataFrame(requirement_matrix(checks))
    matrix["Status"] = matrix["Status"].map(lambda s: theme.STATE_LABELS.get(s, s))
    st.dataframe(matrix, hide_index=True, column_config={
        "Requirement": st.column_config.TextColumn(width="large"),
        "Expected output": st.column_config.TextColumn(width="medium")})
    st.caption("Verified = a real run succeeded and its result was recorded; Running = live now; "
               "Configured = implemented but not yet executed in this environment.")
