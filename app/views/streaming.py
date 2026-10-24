"""Streaming operations: control and observe Kafka replay -> Spark Structured Streaming -> sinks/HBase."""

from datetime import date

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import data
from src import config
from src.ops import health, jobs, stream_control
from ui import charts, theme
from ui.components import (empty_state, fmt_int, fmt_num, kv, note, page_header, panel_title,
                           status_badge, status_rows)

page_header("Pipelines", "Streaming operations",
            "Historical CPCB hourly records replayed through Apache Kafka and processed by Spark Structured "
            "Streaming into validated events, 1-hour windows and HBase.",
            chips=data.header_chips(), services=data.services_summary())

note("<b>Historical replay, not live monitoring.</b> The producer publishes 2015–2020 observations in their "
     "original event-time order. <b>observed_at</b> is the original IST observation time; "
     "<b>replayed_at</b> is when the event was published. Windows are computed on observation time.")

checks = {c["name"]: c for c in data.health_checks()}
kafka_ok = checks["Kafka broker"]["state"] == "running"
spark_container = jobs.container_state("geopulse-spark")

# ------------------------------------------------------------------ controls
a, b = st.columns(2)
with a, st.container(border=True):
    running = jobs.is_running("consumer")
    panel_title("Spark Structured Streaming consumer", "runs in the spark container")
    st.html(f"<div style='margin-bottom:.5rem'>{status_badge('running' if running else checks['Spark Structured Streaming']['state'])}"
            f"<span style='color:{theme.MUTED};font-size:.78rem;margin-left:.6rem'>"
            f"{checks['Spark Structured Streaming']['detail']}</span></div>")
    o1, o2 = st.columns(2)
    reset = o1.toggle("Reset sinks & checkpoints", value=False, key="st_reset", disabled=running,
                      help="Recreates the Kafka topic and deletes outputs/streaming/{events,invalid,windows,checkpoints} "
                           "before starting. "
                           "Use it before replaying a period again: otherwise the restored watermark treats "
                           "older observations as late data and drops them from the windows.")
    use_hbase = o2.toggle("Write to HBase", value=True, key="st_hbase", disabled=running)
    c1, c2 = st.columns(2)
    if c1.button("Start consumer", icon=":material/play_arrow:", type="primary", width="stretch",
                 disabled=running or not kafka_ok or spark_container != "running", key="st_c_start"):
        try:
            info = stream_control.start_consumer(reset=reset, hbase=use_hbase)
            st.toast(f"Consumer started (pid {info['pid']}). Queries need ~20 s to initialise.",
                     icon=":material/check_circle:")
        except Exception as exc:
            st.error(f"Could not start consumer: {exc}")
        st.cache_data.clear()
        st.rerun()
    if c2.button("Stop consumer", icon=":material/stop:", width="stretch", disabled=not running, key="st_c_stop"):
        with st.spinner("Stopping queries gracefully…"):
            st.toast(f"Consumer: {stream_control.stop_consumer()}")
        st.cache_data.clear()
        st.rerun()

with b, st.container(border=True):
    p_running = jobs.is_running("producer")
    panel_title("Kafka replay producer", f"topic {config.KAFKA_TOPIC}")
    st.html(f"<div style='margin-bottom:.5rem'>{status_badge('running' if p_running else checks['Kafka replay producer']['state'])}"
            f"<span style='color:{theme.MUTED};font-size:.78rem;margin-left:.6rem'>"
            f"{checks['Kafka replay producer']['detail']}</span></div>")
    cities = ["All cities"] + (sorted(data.city_day()["City"].unique()) if data.city_day() is not None else [])
    p1, p2, p3 = st.columns([1.1, 1.6, 1])
    city = p1.selectbox("City", cities, key="st_city", disabled=p_running)
    rng = p2.date_input("Observation dates (IST)", value=(date(2020, 6, 1), date(2020, 6, 7)),
                        min_value=date(2015, 1, 1), max_value=date(2020, 7, 1), key="st_rng", disabled=p_running)
    interval = p3.number_input("Interval (s)", 0.0, 5.0, 0.2, 0.05, key="st_int", disabled=p_running,
                               help="Pause between events. 0.2 s ≈ 5 events/s.")
    inject = st.toggle("Inject 1 malformed test message every 50 events", value=True, key="st_inject",
                       disabled=p_running, help="Clearly-marked invalid messages that exercise the consumer's "
                                                 "invalid-event sink. They are never counted as observations.")
    c1, c2 = st.columns(2)
    if c1.button("Start replay", icon=":material/play_arrow:", type="primary", width="stretch",
                 disabled=p_running or not kafka_ok or len(rng) != 2, key="st_p_start"):
        try:
            info = stream_control.start_producer(None if city == "All cities" else city, str(rng[0]), str(rng[1]),
                                                 float(interval), 50 if inject else 0)
            st.toast(f"Producer started (pid {info['pid']})", icon=":material/check_circle:")
        except Exception as exc:
            st.error(f"Could not start producer: {exc}")
        st.cache_data.clear()
        st.rerun()
    if c2.button("Stop replay", icon=":material/stop:", width="stretch", disabled=not p_running, key="st_p_stop"):
        st.toast(f"Producer: {stream_control.stop_producer()}")
        st.cache_data.clear()
        st.rerun()

if not kafka_ok:
    note(f"<b>Kafka is not reachable.</b> {checks['Kafka broker']['detail']}. Start Docker Desktop (WSL2 backend), "
         "then run <code>docker compose --profile all up -d</code> in the project folder and refresh. The rest of the "
         "dashboard works without Kafka.", "warn")
if spark_container != "running":
    note("<b>Spark container is not running.</b> Run <code>docker compose --profile spark up -d</code>.", "warn")

live = jobs.is_running("consumer") or jobs.is_running("producer")


@st.fragment(run_every="3s" if live else None)
def live_panels():
    prod = health.read_json(health.PRODUCER_STATUS) or {}
    cons = health.read_json(health.CONSUMER_STATUS) or {}
    kafka = health.check_kafka()
    act = {n: (q.get("last_active_progress") or {}) for n, q in (cons.get("queries") or {}).items()}
    ev_prog = act.get("events", {})

    k = st.columns(6)
    KPI = dict(border=True, delta_arrow="off", delta_color="off")
    k[0].metric("Kafka topic messages", fmt_int(kafka.get("topic_messages")), kafka["state"], **KPI,
                help="Retained messages in the topic (end offset − beginning offset, all partitions), "
                     "from a live broker metadata request.")
    k[1].metric("Events published", fmt_int(prod.get("sent_total")),
                f"{fmt_int(prod.get('acked_total'))} acked by broker", **KPI,
                help="Producer counters; acks come from Kafka delivery callbacks (acks=all).")
    k[2].metric("Valid events (this run)", fmt_int(cons.get("valid_total")),
                f"{fmt_int(cons.get('windows_emitted'))} windows emitted", **KPI,
                help="Events that passed schema and range validation in Spark Structured Streaming.")
    k[3].metric("Invalid (this run)", fmt_int(cons.get("invalid_total")),
                f"{len(cons.get('invalid_reasons') or {})} distinct reasons", **KPI,
                help="Rejected by the consumer and written to outputs/streaming/invalid/ with a reason.")
    latest_evt = cons.get("latest_event_time") or ""
    k[4].metric("Latest event", latest_evt[:10] or "—",
                f"{latest_evt[11:16]} IST observation time" if latest_evt else "no events processed", **KPI,
                help="Maximum observed_at among processed valid events - historical time, not now.")
    k[5].metric("Throughput", fmt_num(ev_prog.get("processedRowsPerSecond"), 1) + " ev/s",
                f"producer {fmt_num(prod.get('measured_rate_eps'), 1)} ev/s", **KPI,
                help="processedRowsPerSecond of the last non-empty micro-batch (Spark StreamingQueryProgress).")

    a, b = st.columns([1.6, 1])
    win = data.stream_windows()
    with a, st.container(border=True):
        panel_title("Windowed aggregates", f"1-hour tumbling windows · watermark {cons.get('watermark', '2 hours')}")
        if win is None or win.empty:
            empty_state("No windows yet", "Windows are emitted once the event-time watermark passes their end "
                                           "(≈2 h of replayed observation time).")
        else:
            ents = sorted(win["entity_id"].unique())
            default = st.session_state.get("gp_city") if st.session_state.get("gp_city") in ents else ents[0]
            ent = st.selectbox("Entity", ents, index=ents.index(default), key="st_ent", width=240)
            w = win[win["entity_id"] == ent].sort_values("window_start")
            fig = go.Figure()
            fig.add_scatter(x=w["window_start"], y=w["avg_aqi"], mode="lines+markers", name="Mean AQI",
                            line=dict(color=theme.TEAL, width=2), marker=dict(size=4))
            fig.add_scatter(x=w["window_start"], y=w["avg_pm25"], mode="lines", name="Mean PM2.5 (µg/m³)",
                            yaxis="y2", line=dict(color=theme.SKY, width=1.4, dash="dot"))
            fig.update_layout(yaxis=dict(title="Mean AQI"), yaxis2=dict(title="PM2.5 µg/m³", overlaying="y",
                                                                       side="right", showgrid=False, rangemode="tozero"))
            charts.show(fig, height=280)
            st.dataframe(win.sort_values("window_start", ascending=False).head(12)[
                ["window_start", "entity_id", "event_count", "avg_aqi", "max_aqi", "avg_pm25", "max_pm25", "avg_no2"]],
                hide_index=True, height=250, column_config={
                    "window_start": st.column_config.DatetimeColumn("Window start (IST)", format="YYYY-MM-DD HH:mm"),
                    "entity_id": "Entity", "event_count": "Events",
                    **{c: st.column_config.NumberColumn(c.replace("_", " "), format="%.1f")
                       for c in ("avg_aqi", "max_aqi", "avg_pm25", "max_pm25", "avg_no2")}})

    with b, st.container(border=True):
        panel_title("Pipeline state", "heartbeats every 1–2 s")
        kv([("Producer", prod.get("state", "never run")),
            ("  last observation sent", (prod.get("last_observed_at") or "—").replace("T", " ")),
            ("  filter", f"{(prod.get('filter') or {}).get('city') or 'all cities'} · "
                         f"{(prod.get('filter') or {}).get('start', '—')} → {(prod.get('filter') or {}).get('end', '—')}"),
            ("  failed sends", fmt_int(prod.get("failed_total"))),
            ("Consumer", cons.get("state", "never run")),
            ("  engine", cons.get("engine", "—")),
            ("  micro-batch", f"#{ev_prog.get('batchId', '—')} · {fmt_int(ev_prog.get('numInputRows'))} rows"),
            ("  watermark", str((act.get('windows') or {}).get('watermark') or '—')),
            ("  late rows dropped", fmt_int(cons.get("late_rows_dropped_by_watermark"))),
            ("HBase rows written", " / ".join(f"{k}: {fmt_int(v)}" for k, v in
                                               (cons.get("hbase_rows_written") or {}).items()) or "—")])
        errors = [e for e in (prod.get("last_error"), prod.get("error"), cons.get("hbase_error"),
                              (cons.get("error") or "")[:400]) if e]
        if errors:
            for e in errors:
                st.error(e, icon=":material/error:")
        reasons = cons.get("invalid_reasons") or {}
        if reasons:
            st.caption("Invalid events by reason")
            st.dataframe(pd.DataFrame(sorted(reasons.items(), key=lambda kv: -kv[1]), columns=["Reason", "Events"]),
                         hide_index=True)

    a, b = st.columns([1.6, 1])
    with a, st.container(border=True):
        panel_title("Recently processed events", "from the Structured Streaming Parquet sink")
        ev = data.stream_events(["replay_seq", "event_id", "entity_id", "observed_at", "aqi", "aqi_category",
                                 "pm25", "no2", "replayed_at_utc", "partition", "offset"])
        if ev is None or ev.empty:
            empty_state("No processed events yet", "Start the consumer, then the replay.")
        else:
            st.dataframe(ev.sort_values(["replay_seq"], ascending=False).head(15), hide_index=True, height=300,
                         column_config={"observed_at": "Observed (IST)", "replayed_at_utc": "Replayed (UTC)",
                                        "aqi": st.column_config.NumberColumn("AQI", format="%.0f")})
    with b, st.container(border=True):
        panel_title("Rejected messages", "outputs/streaming/invalid/")
        inv = data.stream_invalid(20)
        if inv is None or inv.empty:
            empty_state("No rejected messages", "Enable test injection to exercise the invalid sink.")
        else:
            st.dataframe(inv[["reject_reason", "payload", "offset"]], hide_index=True, height=300,
                         column_config={"reject_reason": "Reason", "payload": "Raw payload"})


live_panels()
if live:
    st.caption("Live: panels refresh every 3 s while the producer or consumer is running.")
