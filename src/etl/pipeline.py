"""
GeoPulse ETL pipeline orchestrator.

Steps
  0. Inspect raw files (full, chunked profile)            -> outputs/reports/dataset_inspection_report.*
  1. stations.csv  -> clean metadata                      -> data/processed/stations.parquet
  2. city_day.csv  -> clean daily city observations       -> data/processed/city_day.parquet (+ .csv)
  3. city_hour.csv -> clean hourly city observations      -> data/processed/city_hour.parquet
  4. station_day.csv  -> clean + join station metadata    -> data/processed/station_day.parquet
  5. station_hour.csv -> chunked clean + join, by year    -> data/processed/station_hour/year=YYYY/*.parquet
  6. Replay events (JSON lines) for Kafka                  -> data/processed/replay_events_sample.jsonl
  7. Quality summary, run history and log                 -> outputs/reports/, outputs/logs/

Large files are streamed in chunks. Duplicates are removed globally with a
two-pass approach: pass 1 hashes only the natural-key columns of every row
(8 bytes/row), pass 2 cleans each chunk and drops the rows marked duplicate.

Usage:  python run_etl.py   (or python -m src.etl.pipeline)
"""

from __future__ import annotations

import json
import logging
import shutil
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config
from src.etl.cleaner import clean_observations, clean_stations_metadata, completeness
from src.etl.inspect_dataset import run_inspection
from src.etl.schema import CORE_POLLUTANTS, ENTITY_KEYS

CHUNK_ROWS = 250_000
PARQUET_KW = dict(index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
REPLAY_SAMPLE_DAYS = 7

log = logging.getLogger("geopulse.etl")


# ----------------------------------------------------------------------------- helpers

def _setup_logging(run_id: str) -> Path:
    config.ensure_dirs()
    log_path = config.LOGS_DIR / f"etl_{run_id}.log"
    log.setLevel(logging.INFO)
    log.handlers.clear()
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%Y-%m-%d %H:%M:%S")
    fh = logging.FileHandler(log_path, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    log.addHandler(fh)
    log.addHandler(sh)
    return log_path


def _merge_counts(total: dict, part: dict) -> dict:
    for k, v in part.items():
        total[k] = total.get(k, 0) + v
    return total


def duplicate_mask(path: Path, keys) -> np.ndarray:
    """Pass 1: boolean array (one per data row) marking duplicates to drop (keep last)."""
    parts = []
    for chunk in pd.read_csv(path, usecols=list(keys), chunksize=CHUNK_ROWS,
                             encoding="utf-8-sig", dtype="string"):
        chunk = chunk.apply(lambda s: s.str.strip())
        parts.append(pd.util.hash_pandas_object(chunk, index=False).to_numpy())
    if not parts:
        return np.zeros(0, dtype=bool)
    hashes = pd.Series(np.concatenate(parts))
    return hashes.duplicated(keep="last").to_numpy()


def _clean_with_global_lines(path: Path, granularity: str):
    """Yield raw chunks with exact source line numbers, minus rows marked duplicate in pass 1."""
    keys = ENTITY_KEYS[granularity]
    drop = duplicate_mask(path, keys)
    offset = 0
    for chunk in pd.read_csv(path, chunksize=CHUNK_ROWS, encoding="utf-8-sig", low_memory=False):
        n = len(chunk)
        chunk = chunk.copy()
        chunk["source_line"] = np.arange(n, dtype="int64") + offset + 2
        chunk = chunk.loc[~drop[offset:offset + n]]
        offset += n
        yield chunk, n


def run_chunked(path: Path, granularity: str, on_chunk) -> dict:
    agg = {"source_file": path.name, "input_rows": 0, "output_rows": 0, "duplicates_removed": 0,
           "dropped_empty_entity": 0, "dropped_invalid_timestamp": 0, "range_violations": {},
           "non_numeric_values": {}, "aqi_bucket_mismatches": 0, "aqi_above_cpcb_scale": 0,
           "missing_after_validation": {}, "missing_columns": []}
    for chunk, n_raw in _clean_with_global_lines(path, granularity):
        agg["input_rows"] += n_raw
        agg["duplicates_removed"] += n_raw - len(chunk)
        clean, clog = clean_observations(chunk, granularity, path.name, dedupe=False)
        for k in ("output_rows", "dropped_empty_entity", "dropped_invalid_timestamp",
                  "aqi_bucket_mismatches", "aqi_above_cpcb_scale"):
            agg[k] += clog[k]
        for k in ("range_violations", "non_numeric_values", "missing_after_validation"):
            _merge_counts(agg[k], clog[k])
        agg["missing_columns"] = clog["missing_columns"]
        on_chunk(clean)
    return agg


def _quality(df: pd.DataFrame, step_log: dict) -> dict:
    """Data-quality metrics shown on the dashboard (formulas documented in README)."""
    core = completeness(df, CORE_POLLUTANTS + ["AQI"])
    n_in = step_log.get("input_rows", 0) or 0
    return {
        "core_completeness": None if core is None else round(core, 4),
        "aqi_coverage": round(float(df["AQI"].notna().mean()), 4) if "AQI" in df and len(df) else None,
        "uniqueness": round(1 - step_log.get("duplicates_removed", 0) / n_in, 4) if n_in else None,
        "retained_pct": round(100.0 * step_log.get("output_rows", 0) / n_in, 2) if n_in else None,
    }


# ----------------------------------------------------------------------------- steps

def step_stations(ctx: dict) -> dict:
    path = config.RAW_DIR / config.RAW_FILES["stations"]
    raw = pd.read_csv(path, encoding="utf-8-sig")
    clean, slog = clean_stations_metadata(raw, path.name)
    clean.to_parquet(config.STATIONS_PARQUET, index=False)
    ctx["stations"] = clean
    slog["outputs"] = [config.rel(config.STATIONS_PARQUET)]
    log.info("stations: %s rows -> %s (%s cities, %s blank Status kept as 'Unknown')",
             slog["input_rows"], slog["output_rows"], slog["cities"], slog.get("status_missing"))
    return slog


def step_city_day(ctx: dict) -> dict:
    path = config.RAW_DIR / config.RAW_FILES["city_day"]
    clean, clog = clean_observations(pd.read_csv(path, encoding="utf-8-sig", low_memory=False),
                                     "city_day", path.name)
    clean.to_parquet(config.CITY_DAY_PARQUET, **PARQUET_KW)
    csv_copy = clean.copy()
    csv_copy["Date"] = csv_copy["Date"].dt.strftime("%Y-%m-%d")
    csv_copy.to_csv(config.CITY_DAY_CSV, index=False)
    clog["outputs"] = [config.rel(config.CITY_DAY_PARQUET), config.rel(config.CITY_DAY_CSV)]
    clog["quality"] = _quality(clean, clog)
    log.info("city_day: %s -> %s rows, dup=%s, range violations=%s",
             clog["input_rows"], clog["output_rows"], clog["duplicates_removed"], clog["range_violations"])
    return clog


def step_city_hour(ctx: dict) -> dict:
    path = config.RAW_DIR / config.RAW_FILES["city_hour"]
    parts: list[pd.DataFrame] = []
    clog = run_chunked(path, "city_hour", parts.append)
    clean = pd.concat(parts, ignore_index=True).sort_values(["City", "Datetime"], kind="stable")
    clean.to_parquet(config.CITY_HOUR_PARQUET, **PARQUET_KW)
    ctx["city_hour"] = clean
    clog["outputs"] = [config.rel(config.CITY_HOUR_PARQUET)]
    clog["quality"] = _quality(clean, clog)
    log.info("city_hour: %s -> %s rows (chunked), dup=%s", clog["input_rows"],
             clog["output_rows"], clog["duplicates_removed"])
    return clog


def _join_station_meta(df: pd.DataFrame, stations: pd.DataFrame | None) -> tuple[pd.DataFrame, int]:
    if stations is None:
        return df, int(len(df))
    meta = stations[["StationId", "StationName", "City", "State"]]
    out = df.merge(meta, on="StationId", how="left", validate="many_to_one")
    return out, int(out["City"].isna().sum())


def step_station_day(ctx: dict) -> dict:
    path = config.RAW_DIR / config.RAW_FILES["station_day"]
    clean, clog = clean_observations(pd.read_csv(path, encoding="utf-8-sig", low_memory=False),
                                     "station_day", path.name)
    clean, unmatched = _join_station_meta(clean, ctx.get("stations"))
    clean.to_parquet(config.STATION_DAY_PARQUET, **PARQUET_KW)
    clog["rows_without_station_metadata"] = unmatched
    clog["stations"] = int(clean["StationId"].nunique())
    clog["outputs"] = [config.rel(config.STATION_DAY_PARQUET)]
    clog["quality"] = _quality(clean, clog)
    log.info("station_day: %s -> %s rows, %s stations, %s rows unmatched to metadata",
             clog["input_rows"], clog["output_rows"], clog["stations"], unmatched)
    return clog


def step_station_hour(ctx: dict) -> dict:
    path = config.RAW_DIR / config.RAW_FILES["station_hour"]
    out_dir = config.STATION_HOUR_DIR
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)
    state = {"part": 0, "unmatched": 0, "stations": set(), "notnull": 0, "cells": 0, "aqi": 0}

    def write(clean: pd.DataFrame) -> None:
        clean, unmatched = _join_station_meta(clean, ctx.get("stations"))
        state["unmatched"] += unmatched
        state["stations"].update(clean["StationId"].unique())
        cols = [c for c in CORE_POLLUTANTS + ["AQI"] if c in clean]
        state["notnull"] += int(clean[cols].notna().to_numpy().sum())
        state["cells"] += clean[cols].size
        state["aqi"] += int(clean["AQI"].notna().sum())
        for year, part in clean.groupby("Year"):
            d = out_dir / f"year={int(year)}"
            d.mkdir(exist_ok=True)
            part.drop(columns=["Year"]).to_parquet(d / f"part-{state['part']:04d}.parquet", **PARQUET_KW)
        state["part"] += 1

    clog = run_chunked(path, "station_hour", write)
    clog["rows_without_station_metadata"] = state["unmatched"]
    clog["stations"] = len(state["stations"])
    clog["outputs"] = [config.rel(out_dir) + "/year=*/part-*.parquet"]
    n_in = clog["input_rows"]
    clog["quality"] = {
        "core_completeness": round(state["notnull"] / state["cells"], 4) if state["cells"] else None,
        "aqi_coverage": round(state["aqi"] / clog["output_rows"], 4) if clog["output_rows"] else None,
        "uniqueness": round(1 - clog["duplicates_removed"] / n_in, 4) if n_in else None,
        "retained_pct": round(100.0 * clog["output_rows"] / n_in, 2) if n_in else None,
    }
    log.info("station_hour: %s -> %s rows in %s chunk(s), %s stations",
             n_in, clog["output_rows"], state["part"], clog["stations"])
    return clog


def step_replay_events(ctx: dict) -> dict:
    """Prepare a sample of validated JSON replay events (last N days of city_hour)."""
    from src.streaming.event_schema import build_event, validate_event

    hourly = ctx.get("city_hour")
    if hourly is None:
        hourly = pd.read_parquet(config.CITY_HOUR_PARQUET)
    end = hourly["Datetime"].max()
    start = end - pd.Timedelta(days=REPLAY_SAMPLE_DAYS)
    window = hourly[hourly["Datetime"] > start].sort_values(["Datetime", "City"], kind="stable")
    valid = invalid = 0
    with open(config.REPLAY_EVENTS_JSONL, "w", encoding="utf-8") as fh:
        for rec in window.to_dict("records"):
            evt = build_event(rec, "city_hour")
            ok, _ = validate_event(evt)
            if not ok:
                invalid += 1
                continue
            fh.write(json.dumps(evt) + "\n")
            valid += 1
    log.info("replay events: %s valid, %s rejected (%s -> %s IST)", valid, invalid, start, end)
    return {"events_written": valid, "events_rejected": invalid,
            "window_start_ist": str(start), "window_end_ist": str(end),
            "outputs": [config.rel(config.REPLAY_EVENTS_JSONL)]}


STEPS = [
    ("stations", "stations", step_stations),
    ("city_day", "city_day", step_city_day),
    ("city_hour", "city_hour", step_city_hour),
    ("station_day", "station_day", step_station_day),
    ("station_hour", "station_hour", step_station_hour),
    ("replay_events", "city_hour", step_replay_events),
]


# ----------------------------------------------------------------------------- orchestration

def _write_summary_md(summary: dict, path: Path) -> None:
    lines = ["# GeoPulse ETL Quality Summary", "",
             f"- Run ID: `{summary['run_id']}`",
             f"- Status: **{summary['status']}**",
             f"- Started (UTC): {summary['started_at_utc']}",
             f"- Duration: {summary['duration_seconds']} s",
             f"- Log: `{summary['log_file']}`", "",
             "## Steps", "",
             "| Step | Status | Input rows | Output rows | Duplicates removed | Range violations | Core completeness |",
             "|---|---|---:|---:|---:|---|---:|"]
    for name, s in summary["steps"].items():
        q = (s.get("quality") or {}).get("core_completeness")
        rv = sum((s.get("range_violations") or {}).values())
        lines.append(f"| {name} | {s['status']} | {s.get('input_rows', '—')} | {s.get('output_rows', s.get('events_written', '—'))} | "
                     f"{s.get('duplicates_removed', '—')} | {rv} | {'—' if q is None else f'{q:.1%}'} |")
    lines += ["", "## Metric definitions", "",
              "- **Core completeness** = non-null cells in (PM2.5, PM10, NO2, SO2, CO, O3, AQI) ÷ (rows × 7), after validation.",
              "- **Uniqueness** = 1 − duplicates removed ÷ input rows.",
              "- **Retained** = output rows ÷ input rows.",
              "", "## Outputs", ""]
    for o in summary["outputs"]:
        lines.append(f"- `{o}`")
    if summary.get("errors"):
        lines += ["", "## Errors", ""] + [f"- **{k}**: {v}" for k, v in summary["errors"].items()]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_etl_pipeline(skip_inspection: bool = False) -> dict:
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    log_path = _setup_logging(run_id)
    t0 = time.time()
    summary: dict = {"run_id": run_id, "status": "RUNNING",
                     "started_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                     "log_file": config.rel(log_path), "steps": {}, "outputs": [], "errors": {}}
    log.info("GeoPulse ETL run %s starting (raw dir: %s)", run_id, config.rel(config.RAW_DIR))

    if not skip_inspection:
        try:
            run_inspection(verbose=False)
            summary["outputs"].append("outputs/reports/dataset_inspection_report.json")
            log.info("inspection report refreshed")
        except Exception as exc:
            summary["errors"]["inspection"] = repr(exc)
            log.error("inspection failed: %s", exc)

    ctx: dict = {}
    for name, raw_key, fn in STEPS:
        raw_path = config.RAW_DIR / config.RAW_FILES[raw_key]
        if not raw_path.exists():
            summary["steps"][name] = {"status": "MISSING_INPUT", "input": config.rel(raw_path)}
            log.warning("%s: input %s not found - step skipped", name, config.rel(raw_path))
            continue
        if raw_path.stat().st_size == 0:
            summary["steps"][name] = {"status": "EMPTY_INPUT", "input": config.rel(raw_path)}
            log.warning("%s: input %s is empty - step skipped", name, config.rel(raw_path))
            continue
        ts = time.time()
        try:
            res = fn(ctx)
            res["status"] = "SUCCESS"
            res["seconds"] = round(time.time() - ts, 2)
            summary["steps"][name] = res
            summary["outputs"].extend(res.get("outputs", []))
        except Exception as exc:
            summary["steps"][name] = {"status": "FAILED", "error": f"{type(exc).__name__}: {exc}"}
            summary["errors"][name] = f"{type(exc).__name__}: {exc}"
            log.error("%s FAILED: %s\n%s", name, exc, traceback.format_exc())

    statuses = {s["status"] for s in summary["steps"].values()}
    if "FAILED" in statuses:
        summary["status"] = "FAILED"
    elif statuses - {"SUCCESS"}:
        summary["status"] = "PARTIAL"
    else:
        summary["status"] = "SUCCESS"
    summary["completed_at_utc"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    summary["duration_seconds"] = round(time.time() - t0, 2)

    (config.REPORTS_DIR / "etl_quality_summary.json").write_text(
        json.dumps(summary, indent=2, default=str), encoding="utf-8")
    _write_summary_md(summary, config.REPORTS_DIR / "etl_quality_summary.md")
    history = {k: summary[k] for k in ("run_id", "status", "started_at_utc", "completed_at_utc",
                                       "duration_seconds", "log_file")}
    history["rows_out"] = {k: v.get("output_rows", v.get("events_written"))
                           for k, v in summary["steps"].items()}
    with open(config.REPORTS_DIR / "etl_run_history.jsonl", "a", encoding="utf-8") as fh:
        fh.write(json.dumps(history) + "\n")
    log.info("ETL finished: %s in %ss", summary["status"], summary["duration_seconds"])
    return summary


if __name__ == "__main__":
    s = run_etl_pipeline()
    sys.exit(0 if s["status"] == "SUCCESS" else 1)
