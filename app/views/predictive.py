"""Predictive analytics: Spark ML next-day AQI experiment - metrics, baseline, fit, residuals, limitations."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import data
from src import config
from src.ops import jobs
from ui import charts, theme
from ui.components import empty_state, fmt_int, fmt_num, kv, note, page_header, panel_title

page_header("Pipelines", "Predictive analytics",
            "Spark ML experiment forecasting next-day city AQI, evaluated on a held-out future period against "
            "a persistence baseline.", chips=data.header_chips(), services=data.services_summary())

m = data.report("spark_ml_metrics.json")
pred_path = config.TABLES_DIR / "spark_ml_predictions.csv"

top = st.columns([3, 1], vertical_alignment="center")
with top[1]:
    if st.button("Re-run experiment in Spark", icon=":material/refresh:", width="stretch",
                 disabled=jobs.container_state("geopulse-spark") != "running",
                 help="Runs src/spark/spark_ml_demo.py with spark-submit in the spark container (~90 s)."):
        with st.spinner("Training LinearRegression, RandomForest and GBT in Spark…"):
            res = jobs.run_spark_job("ml")
        st.cache_data.clear()
        (st.success if res["ok"] else st.error)(f"spark-submit exited {res['returncode']} after {res['seconds']} s "
                                                f"· log {res['log']}")
        if not res["ok"]:
            st.code(res["tail"], language="text")

if not m:
    empty_state("No experiment results", "Run `.\\scripts\\run_spark_jobs.ps1 ml` (needs the spark container).")
    st.stop()
if m.get("status") != "SUCCESS":
    st.error(f"Last Spark ML run failed: {m.get('error')}. Retry with `.\\scripts\\run_spark_jobs.ps1 ml`.")
    st.stop()

with top[0]:
    st.html(f"<div style='font-size:.84rem;color:{theme.MUTED}'>Results from <b style='color:{theme.TEXT}'>"
            f"{m['engine']}</b> ({m['library']}) · run completed {m['completed_at_utc']} UTC · "
            f"{m['duration_seconds']} s</div>")

models = m["models"]
best = m["best_model"]
base = models["Persistence baseline"]
tr, te = m["train_period"], m["test_period"]

# ------------------------------------------------------------------ experiment card + KPIs
k = st.columns(5)
KPI = dict(border=True, delta_arrow="off", delta_color="off")
k[0].metric("Target", "AQI (t+1)", f"horizon {m['horizon_days']} day", **KPI,
            help=m["target"])
k[1].metric(f"Best MAE · {best}", fmt_num(models[best]["mae"], 1), f"baseline {fmt_num(base['mae'], 1)}", **KPI,
            help="Mean absolute error in AQI points on the test period. Model chosen by lowest test MAE.")
gain_pct = m["mae_improvement_vs_baseline_pct"]
k[2].metric("MAE vs persistence", f"{abs(gain_pct):.1f}% {'lower' if gain_pct >= 0 else 'higher'}",
            "relative to baseline MAE", **KPI,
            help="(baseline MAE − best MAE) ÷ baseline MAE. Persistence predicts AQI(t+1) = AQI(t).")
k[3].metric("Training period", f"{tr['start'][:4]} – {tr['end'][:4]}", f"{tr['start']} → {tr['end']}", **KPI,
            help=f"{fmt_int(tr['rows'])} city-days from {tr['cities']} cities.")
k[4].metric("Test period", f"{te['start'][:4]} – {te['end'][:4]}", f"{te['start']} → {te['end']}", **KPI,
            help=f"{fmt_int(te['rows'])} city-days from {te['cities']} cities, chronologically after training; "
                 "never used for fitting.")

# ------------------------------------------------------------------ metrics table + chart
a, b = st.columns([1.1, 1])
with a, st.container(border=True):
    panel_title("Model comparison", "test period · same rows for every model")
    tbl = pd.DataFrame(models).T.reset_index().rename(columns={"index": "Model", "mae": "MAE", "rmse": "RMSE", "r2": "R²"})
    tbl["Role"] = tbl["Model"].map(lambda x: "baseline" if x == "Persistence baseline" else
                                   ("selected (lowest MAE)" if x == best else "candidate"))
    st.dataframe(tbl[["Model", "Role", "MAE", "RMSE", "R²"]], hide_index=True, column_config={
        "MAE": st.column_config.NumberColumn(format="%.2f"), "RMSE": st.column_config.NumberColumn(format="%.2f"),
        "R²": st.column_config.NumberColumn(format="%.3f")})
    best_rmse = min(models, key=lambda x: models[x]["rmse"])
    st.caption(f"Lowest RMSE: {best_rmse} ({fmt_num(models[best_rmse]['rmse'], 2)}). MAE weights all errors "
               "equally; RMSE penalises large misses, so the rankings can differ.")
with b, st.container(border=True):
    panel_title("Error by model", "MAE and RMSE · AQI points")
    names = list(models)
    fig = go.Figure()
    fig.add_bar(name="MAE", x=names, y=[models[n]["mae"] for n in names],
                marker_color=[theme.MUTED if n == "Persistence baseline" else theme.TEAL for n in names])
    fig.add_bar(name="RMSE", x=names, y=[models[n]["rmse"] for n in names],
                marker_color=[("#3B4A63" if n == "Persistence baseline" else theme.SKY) for n in names])
    fig.update_layout(barmode="group", hovermode="closest", bargap=0.35)
    charts.show(fig, height=250)

# ------------------------------------------------------------------ actual vs predicted
if not pred_path.exists():
    empty_state("Predictions file missing", config.rel(pred_path))
    st.stop()
preds = pd.read_csv(pred_path, parse_dates=["date_t", "target_date"])
pcol = f"pred_{best}"
cities = sorted(preds["City"].unique())
default = st.session_state.get("gp_city") if st.session_state.get("gp_city") in cities else cities[0]

with st.container(border=True):
    panel_title("Actual vs predicted next-day AQI", "test period · historical evaluation, not a live forecast")
    city = st.selectbox("City", cities, index=cities.index(default), key="pr_city", width=240)
    p = preds[preds["City"] == city].sort_values("target_date")
    fig = go.Figure()
    fig.add_scatter(x=p["target_date"], y=p["actual_aqi_t1"], name="Actual AQI", mode="lines",
                    line=dict(color=theme.TEXT, width=1.4))
    fig.add_scatter(x=p["target_date"], y=p[pcol], name=f"{best} prediction", mode="lines",
                    line=dict(color=theme.TEAL, width=1.6))
    fig.add_scatter(x=p["target_date"], y=p["baseline_aqi_t"], name="Persistence baseline", mode="lines",
                    line=dict(color=theme.MUTED, width=1, dash="dot"), visible="legendonly")
    fig.update_yaxes(title="AQI")
    charts.show(fig, height=320)
    mae_city = (p["actual_aqi_t1"] - p[pcol]).abs().mean()
    mae_base_city = (p["actual_aqi_t1"] - p["baseline_aqi_t"]).abs().mean()
    st.caption(f"{city}: {len(p):,} test days · MAE {fmt_num(mae_city, 1)} ({best}) vs "
               f"{fmt_num(mae_base_city, 1)} (persistence). Gaps are days without a next-day AQI.")

# ------------------------------------------------------------------ residuals + per-city + importance
a, b, c = st.columns([1, 1.15, 1])
with a, st.container(border=True):
    panel_title("Residual distribution", f"{best} · actual − predicted")
    res = preds["residual_best"].dropna()
    fig = go.Figure(go.Histogram(x=res.clip(-200, 200), nbinsx=60, marker_color=theme.SKY, opacity=0.85,
                                 hovertemplate="%{x}: %{y} days<extra></extra>"))
    fig.add_vline(x=0, line_color=theme.TEAL, line_width=1)
    fig.update_layout(hovermode="closest", bargap=0.05)
    fig.update_xaxes(title="Residual (AQI points, clipped ±200)")
    charts.show(fig, height=260)
    st.caption(f"Median {fmt_num(res.median(), 1)} · mean {fmt_num(res.mean(), 1)} · "
               f"{(res.abs() > 100).mean():.1%} of days miss by > 100 AQI.")
with b, st.container(border=True):
    panel_title("Per-city MAE", f"{best} vs persistence")
    pc = pd.DataFrame(m["per_city"]).sort_values("mae_best", ascending=True)
    fig = go.Figure()
    fig.add_bar(y=pc["City"], x=pc["mae_baseline"], orientation="h", name="Persistence", marker_color="#3B4A63")
    fig.add_bar(y=pc["City"], x=pc["mae_best"], orientation="h", name=best, marker_color=theme.TEAL)
    fig.update_layout(barmode="overlay", hovermode="closest")
    fig.update_yaxes(tickfont=dict(size=10), showgrid=False)
    charts.show(fig, height=max(300, 13 * len(pc)))
with c, st.container(border=True):
    panel_title("Feature importance", "tree ensemble (impurity-based)")
    imp_model = best if best in m.get("feature_importances", {}) else next(iter(m.get("feature_importances", {})), None)
    if imp_model:
        imp = pd.Series(m["feature_importances"][imp_model]).head(10)[::-1]
        fig = go.Figure(go.Bar(x=imp.values, y=imp.index, orientation="h", marker_color=theme.VIOLET,
                               hovertemplate="%{y}: %{x:.3f}<extra></extra>"))
        fig.update_layout(hovermode="closest")
        fig.update_yaxes(showgrid=False, tickfont=dict(size=10))
        charts.show(fig, height=300)
        st.caption(f"From {imp_model}. Importances are relative within the model, not causal effects.")
    else:
        empty_state("No importances", "Only tree models report feature importance.")

# ------------------------------------------------------------------ interpretation + limitations
a, b = st.columns([1, 1.2])
with a, st.container(border=True):
    panel_title("Interpretation", "generated from the saved metrics")
    gain = m["mae_improvement_vs_baseline_pct"]
    st.markdown(
        f"- On {fmt_int(te['rows'])} unseen city-days ({te['start']} → {te['end']}), **{best}** predicts next-day "
        f"AQI with MAE **{fmt_num(models[best]['mae'], 1)}**, against **{fmt_num(base['mae'], 1)}** for simply "
        f"repeating today's AQI - a **{gain:.1f}%** reduction.\n"
        f"- R² of {fmt_num(models[best]['r2'], 3)} vs {fmt_num(base['r2'], 3)} for persistence: most of the "
        "explainable variance is already captured by today's AQI; the models add a modest, real improvement.\n"
        f"- Typical errors remain large relative to category widths (50–100 AQI points), so category-level "
        "forecasts would often be off by one category.")
    kv([("Features", ", ".join(m["features"])), ("Split", f"chronological at {m['split_date']}"),
        ("Leakage controls", "calendar-exact lags; imputer fitted on training data only")])
with b, st.container(border=True):
    panel_title("Limitations", "recorded with the experiment")
    st.markdown("\n".join(f"- {x}" for x in m.get("limitations", [])))
