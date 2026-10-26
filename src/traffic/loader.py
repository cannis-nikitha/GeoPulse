"""
Data loading and preprocessing pipeline for historical traffic datasets.
Ensures reproducible, local-only historical ingestion into optimized Parquet stores.
"""

from __future__ import annotations

from pathlib import Path
import pandas as pd

from src import config
from src.traffic.schema import METRO_INTERSTATE_META, BANGALORE_TRAFFIC_META


def prepare_metro_parquet(raw_path: Path = config.TRAFFIC_METRO_RAW,
                          parquet_path: Path = config.TRAFFIC_METRO_PARQUET) -> pd.DataFrame:
    """Ingest, clean, deduplicate, and cache Metro Interstate traffic dataset."""
    if not raw_path.exists():
        raise FileNotFoundError(f"Raw traffic archive missing: {raw_path}")

    df = pd.read_csv(raw_path)
    df["date_time"] = pd.to_datetime(df["date_time"])
    # Handle multiple weather rows per hour by keeping first reading for deterministic results
    df = df.drop_duplicates(subset=["date_time"], keep="first").sort_values("date_time").reset_index(drop=True)

    # Physical plausibility validation: traffic volume cannot be negative
    df["traffic_volume"] = df["traffic_volume"].clip(lower=0)

    # Add useful calendar features
    df["date"] = df["date_time"].dt.date
    df["hour"] = df["date_time"].dt.hour
    df["dayofweek"] = df["date_time"].dt.dayofweek
    df["is_weekend"] = df["dayofweek"].isin([5, 6]).astype(int)

    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(parquet_path, index=False)
    return df


def prepare_bangalore_parquet(raw_path: Path = config.TRAFFIC_BLR_RAW,
                              parquet_path: Path = config.TRAFFIC_BLR_PARQUET) -> pd.DataFrame:
    """Ingest, clean, and cache Bangalore urban traffic dataset."""
    if not raw_path.exists():
        raise FileNotFoundError(f"Raw Bangalore traffic file missing: {raw_path}")

    df = pd.read_csv(raw_path)
    # Parse DD-MM-YYYY format
    df["Date"] = pd.to_datetime(df["Date"], format="%d-%m-%Y", errors="coerce")
    df = df.dropna(subset=["Date"]).sort_values("Date").reset_index(drop=True)

    # Clean numeric fields
    if "Traffic_Volume" in df.columns:
        df["Traffic_Volume"] = pd.to_numeric(df["Traffic_Volume"], errors="coerce").fillna(0).astype(int)
    if "Average Speed" in df.columns:
        df["Average Speed"] = pd.to_numeric(df["Average Speed"], errors="coerce")
    if "Congestion Level" in df.columns:
        df["Congestion Level"] = pd.to_numeric(df["Congestion Level"], errors="coerce")
    if "Road Capacity Utilization" in df.columns:
        df["Road Capacity Utilization"] = pd.to_numeric(df["Road Capacity Utilization"], errors="coerce")

    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(parquet_path, index=False)
    return df


def load_metro_traffic(force_refresh: bool = False) -> pd.DataFrame:
    """Load Metro Interstate dataset from cached parquet, generating it if needed."""
    if force_refresh or not config.TRAFFIC_METRO_PARQUET.exists():
        return prepare_metro_parquet()
    df = pd.read_parquet(config.TRAFFIC_METRO_PARQUET)
    if not pd.api.types.is_datetime64_any_dtype(df["date_time"]):
        df["date_time"] = pd.to_datetime(df["date_time"])
    return df


def load_bangalore_traffic(force_refresh: bool = False) -> pd.DataFrame:
    """Load Bangalore urban traffic dataset from cached parquet, generating it if needed."""
    if force_refresh or not config.TRAFFIC_BLR_PARQUET.exists():
        return prepare_bangalore_parquet()
    df = pd.read_parquet(config.TRAFFIC_BLR_PARQUET)
    if not pd.api.types.is_datetime64_any_dtype(df["Date"]):
        df["Date"] = pd.to_datetime(df["Date"])
    return df


def get_traffic_registry_info() -> list[dict]:
    """Retrieve metadata and readiness status for all registered traffic datasets."""
    results = []
    metro_exists = config.TRAFFIC_METRO_PARQUET.exists() or config.TRAFFIC_METRO_RAW.exists()
    blr_exists = config.TRAFFIC_BLR_PARQUET.exists() or config.TRAFFIC_BLR_RAW.exists()

    results.append({
        "id": METRO_INTERSTATE_META.id,
        "title": METRO_INTERSTATE_META.title,
        "meta": METRO_INTERSTATE_META,
        "is_ready": metro_exists,
        "rows": 40575 if metro_exists else 0,
        "granularity": METRO_INTERSTATE_META.granularity,
    })
    results.append({
        "id": BANGALORE_TRAFFIC_META.id,
        "title": BANGALORE_TRAFFIC_META.title,
        "meta": BANGALORE_TRAFFIC_META,
        "is_ready": blr_exists,
        "rows": 8936 if blr_exists else 0,
        "granularity": BANGALORE_TRAFFIC_META.granularity,
    })
    return results
