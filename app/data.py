"""Cached data access and shared selection state for the GeoPulse dashboard."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pandas as pd
import streamlit as st

from src import config
from src.ops import health
from src.spatial.haversine import load_city_reference, load_station_coordinates

SOURCE_LABEL = "CPCB via Kaggle · historical 2015–2020"
DEFAULT_CITY = "Delhi"


# ------------------------------------------------------------------ datasets

@st.cache_data(show_spinner=False)
def _read_parquet(path: str, mtime: float) -> pd.DataFrame:
    return pd.read_parquet(path)


def _load(path: Path) -> pd.DataFrame | None:
    if not path.exists():
        return None
    return _read_parquet(str(path), path.stat().st_mtime)


def city_day() -> pd.DataFrame | None:
    return _load(config.CITY_DAY_PARQUET)


def city_hour() -> pd.DataFrame | None:
    return _load(config.CITY_HOUR_PARQUET)


def station_day() -> pd.DataFrame | None:
    return _load(config.STATION_DAY_PARQUET)


def stations() -> pd.DataFrame | None:
    return _load(config.STATIONS_PARQUET)


@st.cache_data(show_spinner=False, ttl=60)
def city_reference() -> tuple[pd.DataFrame, dict]:
    return load_city_reference()


@st.cache_data(show_spinner=False, ttl=60)
def station_coordinates() -> tuple[pd.DataFrame, dict]:
    meta = stations()
    if meta is None:
        return pd.DataFrame(), {"status": "NO_METADATA"}
    return load_station_coordinates(meta)


def report(name: str) -> dict | None:
    return health.read_json(config.REPORTS_DIR / name)


def etl_history() -> list[dict]:
    path = config.REPORTS_DIR / "etl_run_history.jsonl"
    if not path.exists():
        return []
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows


@st.cache_data(show_spinner=False, ttl=15)
def health_checks() -> list[dict]:
    return health.run_all_checks()


def services_summary() -> dict[str, str]:
    by_name = {c["name"]: c["state"] for c in health_checks()}
    return {
        "Spark": by_name.get("Apache Spark", "unavailable"),
        "Kafka": by_name.get("Kafka broker", "unavailable"),
        "Streaming": by_name.get("Spark Structured Streaming", "configured"),
        "HBase": by_name.get("HBase (Thrift)", "unavailable"),
    }


# ------------------------------------------------------------------ shared selection

def init_state() -> None:
    df = city_day()
    ss = st.session_state
    if df is not None and "gp_city" not in ss:
        cities = sorted(df["City"].unique())
        ss.gp_city = DEFAULT_CITY if DEFAULT_CITY in cities else cities[0]
        ss.gp_range = (df["Date"].min().date(), df["Date"].max().date())


def bounds() -> tuple[date, date]:
    df = city_day()
    return df["Date"].min().date(), df["Date"].max().date()


def _sync(src_key: str, dst_key: str):
    def cb():
        value = st.session_state[src_key]
        if isinstance(value, (list, tuple)) and len(value) == 1:
            return  # date_input mid-selection: wait for the end date
        st.session_state[dst_key] = tuple(value) if isinstance(value, list) else value
    return cb


def city_select(cities: list[str], key: str, label: str = "City") -> str:
    """Selectbox bound to the shared gp_city (persists across pages)."""
    current = st.session_state.get("gp_city", cities[0])
    idx = cities.index(current) if current in cities else 0
    st.selectbox(label, cities, index=idx, key=key, on_change=_sync(key, "gp_city"))
    return st.session_state.get("gp_city", cities[idx]) if st.session_state.get("gp_city") in cities else cities[idx]


def range_select(key: str, label: str = "Date range") -> tuple[date, date]:
    lo, hi = bounds()
    current = st.session_state.get("gp_range", (lo, hi))
    st.date_input(label, value=current, min_value=lo, max_value=hi, key=key,
                  on_change=_sync(key, "gp_range"), format="YYYY-MM-DD")
    rng = st.session_state.get("gp_range", (lo, hi))
    return rng if len(rng) == 2 else (lo, hi)


def header_chips(extra: list[tuple[str, str]] | None = None) -> list[tuple[str, str]]:
    rng = st.session_state.get("gp_range")
    chips = [("City", st.session_state.get("gp_city", "—"))]
    if rng:
        chips.append(("Period", f"{rng[0]:%d %b %Y} – {rng[1]:%d %b %Y}"))
    chips.append(("Source", SOURCE_LABEL))
    return chips + (extra or [])


# ------------------------------------------------------------------ streaming sinks

def _read_sink(path: Path, columns: list[str] | None = None) -> pd.DataFrame | None:
    """Read a Spark Parquet sink directory (many part files). None if empty/missing."""
    if not path.exists() or not any(path.glob("*.parquet")):
        return None
    try:
        return pd.read_parquet(path, columns=columns)
    except Exception:
        return None


def stream_events(columns: list[str] | None = None) -> pd.DataFrame | None:
    return _read_sink(config.STREAMING_DIR / "events", columns)


def stream_windows() -> pd.DataFrame | None:
    df = _read_sink(config.STREAMING_DIR / "windows")
    if df is not None:
        for c in ("window_start", "window_end"):
            ts = pd.to_datetime(df[c])
            df[c] = (ts.dt.tz_localize("UTC") if ts.dt.tz is None else ts).dt.tz_convert(config.SOURCE_TIMEZONE)
    return df


def stream_invalid(limit: int = 50) -> pd.DataFrame | None:
    d = config.STREAMING_DIR / "invalid"
    files = sorted(d.glob("*.json"), key=lambda p: p.stat().st_mtime) if d.exists() else []
    rows = []
    for f in reversed(files):
        for line in f.read_text(encoding="utf-8").splitlines():
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        if len(rows) >= limit:
            break
    return pd.DataFrame(rows[:limit]) if rows else None


# ------------------------------------------------------------------ traffic datasets

@st.cache_data(show_spinner=False)
def traffic_metro_hourly() -> pd.DataFrame | None:
    """Load cached hourly Metro Interstate traffic volume observations."""
    from src.traffic import loader
    try:
        return loader.load_metro_traffic()
    except Exception:
        return None


@st.cache_data(show_spinner=False)
def traffic_bangalore_corridors() -> pd.DataFrame | None:
    """Load cached Bengaluru urban corridor traffic observations."""
    from src.traffic import loader
    try:
        return loader.load_bangalore_traffic()
    except Exception:
        return None


def traffic_registry_info() -> list[dict]:
    from src.traffic import loader
    return loader.get_traffic_registry_info()

