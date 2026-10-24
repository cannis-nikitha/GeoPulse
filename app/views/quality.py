"""Data engineering & quality: raw inventory, schema, missing values, validation, ETL history, outputs."""

import subprocess
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import data
from src import config
from src.etl.schema import MEASURE_COLUMNS
from src.ops import health
from ui import charts, theme
from ui.components import empty_state, fmt_int, note, page_header, panel_title, status_badge

page_header("Pipelines", "Data engineering & quality",
            "What came in, what the ETL did to it, and what came out - computed from the inspection and "
            "ETL artifacts on disk.", chips=data.header_chips(), services=data.services_summary())

inspection = data.report("dataset_inspection_report.json")
etl = data.report("etl_quality_summary.json")

top = st.columns([3, 1], vertical_alignment="center")
with top[0]:
    if etl:
        badge = {"SUCCESS": "verified", "PARTIAL": "missing", "FAILED": "failed"}.get(etl["status"], "configured")
        st.html(f"<div style='font-size:.85rem;color:{theme.MUTED}'>Last ETL run "
                f"<code>{etl['run_id']}</code> · {etl.get('completed_at_utc', '?')} UTC · "
                f"{etl.get('duration_seconds', '?')} s &nbsp; {status_badge(badge)}</div>")
    else:
        st.html(f"<div style='color:{theme.MUTED}'>No ETL run recorded yet.</div>")
with top[1]:
    if st.button("Run ETL now", icon=":material/play_arrow:", width="stretch",
                 help="Executes `python run_etl.py` on this machine (~30 s)."):
        with st.spinner("Running ETL pipeline…"):
            proc = subprocess.run([sys.executable, "run_etl.py"], cwd=config.PROJECT_ROOT,
                                  capture_output=True, text=True, encoding="utf-8", errors="replace")
        st.cache_data.clear()
        (st.success if proc.returncode == 0 else st.error)(
            f"ETL exited with code {proc.returncode}", icon=":material/terminal:")
        st.code("\n".join((proc.stdout + proc.stderr).strip().splitlines()[-14:]), language="text")

if not inspection:
    empty_state("No inspection report", "Run `python run_etl.py` (it profiles the raw files first).")
    st.stop()

files = inspection["files"]

# ------------------------------------------------------------------ raw inventory
with st.container(border=True):
    panel_title("Raw input files", f"profiled in full · {inspection['generated_at_utc']} UTC")
    inv = pd.DataFrame([{
        "File": f["file"], "Status": f["status"], "Size": f.get("size_human", "—"),
        "Rows": f.get("rows"), "Columns": f.get("column_count"),
        "Natural key": ", ".join(f.get("natural_key") or []) or "—",
        "Duplicate keys": f.get("duplicate_keys"), "Entities": f.get("entity_count"),
        "First": f.get("time_min"), "Last": f.get("time_max"),
        "Coordinates": "yes" if f.get("has_coordinates") else "no",
    } for f in files.values()])
    st.dataframe(inv, hide_index=True, column_config={
        "Rows": st.column_config.NumberColumn(format="localized"),
        "Duplicate keys": st.column_config.NumberColumn(format="%d"),
        "Entities": st.column_config.NumberColumn(format="%d")})
    bad = [f for f in files.values() if f["status"] != "OK"]
    for f in bad:
        kind = {"MISSING": "file not found", "EMPTY": "file present but contains no data rows",
                "FAILED": "file present but could not be parsed"}[f["status"]]
        note(f"<b>{f['file']}</b>: {kind}. {f.get('error', '')}", "warn")
    st.caption(inspection.get("spatial_finding", ""))

# ------------------------------------------------------------------ missing values
ok_files = {k: f for k, f in files.items() if f["status"] == "OK" and k != "stations"}
a, b = st.columns([1.5, 1])
with a, st.container(border=True):
    panel_title("Missing values in raw files", "% of rows empty per column · before validation")
    cols = [c for c in MEASURE_COLUMNS if any(c in f["missing_pct"] for f in ok_files.values())]
    z = [[f["missing_pct"].get(c) for c in cols] for f in ok_files.values()]
    fig = go.Figure(go.Heatmap(
        z=z, x=cols, y=[f["file"] for f in ok_files.values()], zmin=0, zmax=100,
        colorscale=[[0, "#0F2A33"], [0.25, "#155E63"], [0.5, theme.TEAL], [0.75, "#FACC15"], [1, "#F87171"]],
        text=[[f"{v:.0f}" if v is not None else "" for v in row] for row in z], texttemplate="%{text}",
        textfont=dict(size=10, color="#E6EDF7"), xgap=2, ygap=2,
        colorbar=dict(title=dict(text="% missing", font=dict(size=10)), thickness=10, tickfont=dict(size=10)),
        hovertemplate="%{y} · %{x}: %{z:.1f}% missing<extra></extra>"))
    fig.update_layout(hovermode="closest")
    fig.update_yaxes(autorange="reversed", showgrid=False)
    fig.update_xaxes(showgrid=False)
    charts.show(fig, height=250)

with b, st.container(border=True):
    pick = st.selectbox("Schema of", list(files), format_func=lambda k: files[k]["file"], key="dq_schema")
    f = files[pick]
    if f["status"] != "OK":
        empty_state(f["status"].title(), f.get("error", ""))
    else:
        sch = pd.DataFrame({"Column": f["columns"], "dtype": [f["dtypes"][c] for c in f["columns"]],
                            "Missing": [f["missing_counts"].get(c, 0) for c in f["columns"]],
                            "Missing %": [f["missing_pct"].get(c, 0) for c in f["columns"]]})
        st.dataframe(sch, hide_index=True, height=250, column_config={
            "Missing": st.column_config.NumberColumn(format="localized"),
            "Missing %": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.1f%%")})

# ------------------------------------------------------------------ ETL steps
if etl:
    with st.container(border=True):
        panel_title("ETL record flow and validation", "per step · from etl_quality_summary.json")
        rows = []
        for name, s in etl["steps"].items():
            q = s.get("quality") or {}
            rows.append({
                "Step": name, "Status": s["status"], "Input rows": s.get("input_rows"),
                "Output rows": s.get("output_rows", s.get("events_written")),
                "Duplicates removed": s.get("duplicates_removed"),
                "Bad timestamp": s.get("dropped_invalid_timestamp"),
                "Range violations": sum((s.get("range_violations") or {}).values()) if "range_violations" in s else None,
                "Non-numeric": sum((s.get("non_numeric_values") or {}).values()) if "non_numeric_values" in s else None,
                "AQI > 500 (flagged)": s.get("aqi_above_cpcb_scale"),
                "Bucket mismatches": s.get("aqi_bucket_mismatches"),
                "Core completeness": q.get("core_completeness"), "Seconds": s.get("seconds"),
            })
        st.dataframe(pd.DataFrame(rows), hide_index=True, column_config={
            "Input rows": st.column_config.NumberColumn(format="localized"),
            "Output rows": st.column_config.NumberColumn(format="localized"),
            "Core completeness": st.column_config.ProgressColumn(min_value=0, max_value=1, format="percent")})
        st.caption("Core completeness = non-null validated cells in (PM2.5, PM10, NO2, SO2, CO, O3, AQI) ÷ (rows × 7). "
                   "Range violations are set to null (never zero). AQI values above the 500 CPCB scale ceiling "
                   "are kept and flagged. Bucket mismatches compare the source AQI_Bucket with the category "
                   "derived from AQI.")

    a, b = st.columns(2)
    with a, st.container(border=True):
        panel_title("Validation failures by column", "values outside physical plausibility limits")
        viol = pd.DataFrame({k: s.get("range_violations", {}) for k, s in etl["steps"].items()
                             if s.get("range_violations")}).fillna(0).astype(int)
        if viol.empty:
            empty_state("No range violations", "Every numeric reading was within the plausibility limits.")
        else:
            st.dataframe(viol, column_config={c: st.column_config.NumberColumn(format="localized")
                                              for c in viol.columns})
        st.caption("Limits (inclusive): CO 0–100 mg/m³; PM10 0–1500; PM2.5, NO, NO2, NOx, NH3, SO2, O3, Toluene "
                   "0–1000; Benzene, Xylene 0–500 µg/m³; AQI ≥ 0.")
    with b, st.container(border=True):
        panel_title("ETL run history", "outputs/reports/etl_run_history.jsonl")
        hist = data.etl_history()
        if not hist:
            empty_state("No history", "Runs are appended here each time the ETL executes.")
        else:
            h = pd.DataFrame(hist[::-1])[["run_id", "status", "started_at_utc", "duration_seconds", "log_file"]]
            st.dataframe(h, hide_index=True, height=200)

# ------------------------------------------------------------------ outputs, logs, downloads
a, b = st.columns([1.2, 1])
with a, st.container(border=True):
    panel_title("Generated outputs", "data/processed · outputs/")
    paths = [p for root in (config.PROCESSED_DIR, config.REPORTS_DIR, config.TABLES_DIR, config.REFERENCE_DIR)
             for p in sorted(root.rglob("*")) if p.is_file() and p.name != ".gitkeep"]
    outs = pd.DataFrame([{"File": config.rel(p), "Size (KB)": round(p.stat().st_size / 1024, 1),
                          "Modified": datetime.fromtimestamp(p.stat().st_mtime)} for p in paths])
    if outs.empty:
        empty_state("No outputs yet", "Run the ETL.")
    else:
        st.dataframe(outs, hide_index=True, height=300, column_config={
            "Modified": st.column_config.DatetimeColumn(format="YYYY-MM-DD HH:mm")})

with b, st.container(border=True):
    panel_title("Processing log", "latest ETL log (tail)")
    logs = sorted(config.LOGS_DIR.glob("etl_*.log"))
    if logs:
        st.code("\n".join(logs[-1].read_text(encoding="utf-8").splitlines()[-16:]), language="text", height=230)
        st.caption(config.rel(logs[-1]))
    else:
        empty_state("No log yet", "Logs are written to outputs/logs/ on each run.")
    d = st.columns(2)
    for i, name in enumerate(["dataset_inspection_report.md", "etl_quality_summary.md"]):
        p = config.REPORTS_DIR / name
        if p.exists():
            d[i].download_button(name.replace("_", " ").replace(".md", ""), p.read_bytes(), file_name=name,
                                 icon=":material/download:", width="stretch", key=f"dl_{name}")

ref_rep = health.read_json(config.REFERENCE_DIR / "city_reference_points_report.json")
if ref_rep and ref_rep.get("unmatched"):
    for city, why in ref_rep["unmatched"].items():
        note(f"<b>Spatial reference · {city} not mapped.</b> {why}", "warn")
