"""System status: every health check with its evidence and the fix when it is not healthy."""

import platform
import sys
from importlib import metadata

import pandas as pd
import streamlit as st

import data
from src import config
from src.ops import jobs
from ui import theme
from ui.components import kv, page_header, panel_title, status_rows

page_header("Platform", "System status",
            "Live reliability checks. A component is only reported healthy after a real operation succeeds - "
            "never because a Python package is installed.", chips=data.header_chips(), services=data.services_summary())

top = st.columns([4, 1], vertical_alignment="center")
if top[1].button("Re-run all checks", icon=":material/refresh:", width="stretch"):
    st.cache_data.clear()
    st.rerun()

checks = data.health_checks()
counts = pd.Series([c["state"] for c in checks]).value_counts()
top[0].html("<div style='display:flex;gap:1.2rem;flex-wrap:wrap'>" + "".join(
    f"<span style='font-size:.82rem;color:{theme.MUTED}'><i class='gp-dot' style='background:"
    f"{theme.STATE_COLORS[s]};margin-right:.4rem'></i>{theme.STATE_LABELS[s]} "
    f"<b style='color:{theme.TEXT}'>{counts.get(s, 0)}</b></span>" for s in theme.STATE_COLORS) + "</div>")

GROUPS = {
    "Data": ["Raw CPCB data", "Processed data (ETL)", "ETL reports", "Map coordinates"],
    "Compute & streaming": ["Apache Spark", "Kafka broker", "Kafka replay producer", "Spark Structured Streaming"],
    "Storage & models": ["HBase (Thrift)", "Spark ML model artifacts"],
}
by = {c["name"]: c for c in checks}
cols = st.columns(3)
for col, (group, names) in zip(cols, GROUPS.items()):
    with col, st.container(border=True):
        panel_title(group, f"{len(names)} checks")
        status_rows([by[n] for n in names if n in by], show_guidance=True)

a, b = st.columns([1.3, 1])
with a, st.container(border=True):
    panel_title("Check evidence", "raw results, as JSON")
    pick = st.selectbox("Check", list(by), key="ss_pick")
    st.json({k: v for k, v in by[pick].items() if k not in ("guidance",)}, expanded=2)
with b, st.container(border=True):
    panel_title("Environment", "this machine")

    def ver(pkg):
        try:
            return metadata.version(pkg)
        except metadata.PackageNotFoundError:
            return "not installed"

    kv([("Python", f"{sys.version.split()[0]} ({platform.system()} {platform.release()})"),
        ("streamlit", ver("streamlit")), ("pandas", ver("pandas")), ("pyarrow", ver("pyarrow")),
        ("plotly", ver("plotly")), ("pydeck", ver("pydeck")), ("kafka-python", ver("kafka-python")),
        ("happybase", ver("happybase")),
        ("Spark", "Apache Spark 3.5.6 in container geopulse-spark (not on host)"),
        ("Containers", ", ".join(f"{n.split('-')[1]}: {jobs.container_state(n) or 'absent'}"
                                 for n in ("geopulse-kafka", "geopulse-hbase", "geopulse-spark"))),
        ("Kafka bootstrap", config.KAFKA_BOOTSTRAP_SERVERS), ("Kafka topic", config.KAFKA_TOPIC),
        ("HBase Thrift", f"{config.HBASE_HOST}:{config.HBASE_THRIFT_PORT}"),
        ("Source timezone", f"{config.SOURCE_TIMEZONE} (UTC{config.SOURCE_UTC_OFFSET})")])

with st.container(border=True):
    panel_title("Recent job logs", "outputs/logs/")
    logs = sorted(config.LOGS_DIR.glob("*.log"), key=lambda p: p.stat().st_mtime, reverse=True)[:8]
    if logs:
        pick = st.selectbox("Log file", logs, format_func=lambda p: p.name, key="ss_log")
        st.code("\n".join(l for l in pick.read_text(encoding="utf-8", errors="replace").splitlines()
                          if " INFO " not in l)[-4000:], language="text", height=260)
    else:
        st.caption("No logs yet.")
