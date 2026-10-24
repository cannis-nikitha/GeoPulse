"""
GeoPulse ETL: cleaning, validation and standardisation of CPCB observation files.

Cleaning policy (documented in README §ETL):
  * Column names are stripped (incl. UTF-8 BOM).
  * Timestamps are parsed with an explicit format; rows with an unparseable
    timestamp or empty entity identifier are dropped and counted.
    Timestamps are Indian Standard Time (Asia/Kolkata) as published by CPCB;
    they are stored tz-naive and labelled IST, never as UTC.
  * Measurements are coerced to numbers. Non-numeric text and values outside
    physical plausibility limits become null and are counted per column.
    Missing values are NOT imputed or zero-filled in the cleaned data.
  * Duplicates are detected on the natural key (entity, timestamp); the last
    occurrence in file order is kept.
  * The source AQI_Bucket is preserved. AQI_Category is derived from the
    validated AQI using the CPCB thresholds, and disagreements are counted.
  * Every row keeps provenance: source file and 1-based source line number.
"""

from __future__ import annotations

import pandas as pd
import numpy as np

from src.etl.schema import (
    AQI_CATEGORY_ORDER, CPCB_AQI_SCALE_MAX, ENTITY_KEYS, MEASURE_COLUMNS,
    VALID_RANGES, classify_aqi,
)

DATE_FORMAT = "%Y-%m-%d"
DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"


class SchemaError(ValueError):
    """Raised when a source file lacks the columns required to process it."""


def standardize_columns(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df.columns = [str(c).replace("﻿", "").strip() for c in df.columns]
    return df


def require_columns(df: pd.DataFrame, required, source_file: str) -> None:
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise SchemaError(f"{source_file}: missing required column(s) {missing}; "
                          f"found {list(df.columns)}")


def coerce_numeric(df: pd.DataFrame, columns) -> tuple[pd.DataFrame, dict[str, int]]:
    """Convert columns to float. Returns counts of non-empty cells that were not numeric."""
    df = df.copy()
    non_numeric: dict[str, int] = {}
    for col in columns:
        if col not in df.columns:
            continue
        before = df[col].notna()
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
        bad = int((before & df[col].isna()).sum())
        if bad:
            non_numeric[col] = bad
    return df, non_numeric


def validate_and_filter_ranges(df: pd.DataFrame, ranges: dict[str, tuple[float, float]] | None = None
                               ) -> tuple[pd.DataFrame, dict[str, int]]:
    """Null out values outside `ranges` (default: CPCB VALID_RANGES). Returns the frame and per-column counts."""
    df = df.copy()
    violations: dict[str, int] = {}
    for col, (lo, hi) in (ranges or VALID_RANGES).items():
        if col not in df.columns:
            continue
        values = pd.to_numeric(df[col], errors="coerce").astype("float64")
        mask = (values < lo) | (values > hi)
        count = int(mask.sum())
        if count:
            violations[col] = count
            values = values.mask(mask)
        df[col] = values
    return df, violations


def derive_aqi_category(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Add AQI_Category (derived from AQI) and count disagreements with the source bucket."""
    df = df.copy()
    if "AQI" not in df.columns:
        df["AQI_Category"] = pd.Series(pd.NA, index=df.index, dtype="string")
        return df, 0
    derived = df["AQI"].map(classify_aqi)
    df["AQI_Category"] = pd.Categorical(derived, categories=AQI_CATEGORY_ORDER, ordered=True)
    mismatches = 0
    if "AQI_Bucket" in df.columns:
        src = df["AQI_Bucket"].astype("string").str.strip()
        df["AQI_Bucket"] = src
        both = src.notna() & derived.notna()
        mismatches = int((src[both] != derived[both]).sum())
    df["aqi_above_cpcb_scale"] = df["AQI"] > CPCB_AQI_SCALE_MAX
    return df, mismatches


def clean_observations(df: pd.DataFrame, granularity: str, source_file: str,
                       line_offset: int = 0, dedupe: bool = True) -> tuple[pd.DataFrame, dict]:
    """
    Clean one observation file (or one chunk of it).

    granularity: one of "city_day", "city_hour", "station_day", "station_hour".
    line_offset: number of data rows preceding this chunk in the source file,
                 so that `source_line` is exact across chunks.
    """
    if granularity not in ENTITY_KEYS:
        raise ValueError(f"Unknown granularity '{granularity}'")
    entity_col, time_col = ENTITY_KEYS[granularity]

    df = standardize_columns(df)
    require_columns(df, [entity_col, time_col], source_file)
    log: dict = {"source_file": source_file, "input_rows": int(len(df))}

    # 1-based line numbers in the source CSV (line 1 is the header). Chunked callers
    # may supply exact numbers already.
    if "source_line" not in df.columns:
        df["source_line"] = np.arange(len(df), dtype="int64") + line_offset + 2
    df["source_file"] = source_file

    # Missing values before validation (only the measurement columns present)
    present_measures = [c for c in MEASURE_COLUMNS if c in df.columns]
    log["missing_columns"] = [c for c in MEASURE_COLUMNS if c not in df.columns]

    # Entity identifiers
    df[entity_col] = df[entity_col].astype("string").str.strip()
    empty_entity = df[entity_col].isna() | (df[entity_col] == "")

    # Timestamps (explicit format; IST, tz-naive)
    fmt = DATETIME_FORMAT if time_col == "Datetime" else DATE_FORMAT
    raw_time = df[time_col].astype("string").str.strip()
    parsed = pd.to_datetime(raw_time, format=fmt, errors="coerce")
    bad_time = parsed.isna()
    df[time_col] = parsed

    drop = empty_entity | bad_time
    log["dropped_empty_entity"] = int(empty_entity.sum())
    log["dropped_invalid_timestamp"] = int((bad_time & ~empty_entity).sum())
    df = df.loc[~drop].copy()

    # Numeric coercion and plausibility validation
    df, non_numeric = coerce_numeric(df, present_measures)
    log["non_numeric_values"] = non_numeric
    df, violations = validate_and_filter_ranges(df)
    log["range_violations"] = violations

    # Duplicates on the natural key, keep last occurrence in file order
    if dedupe:
        dup = df.duplicated(subset=[entity_col, time_col], keep="last")
        log["duplicates_removed"] = int(dup.sum())
        df = df.loc[~dup].copy()
    else:
        log["duplicates_removed"] = 0

    # AQI categories
    df, mismatches = derive_aqi_category(df)
    log["aqi_bucket_mismatches"] = mismatches
    log["aqi_above_cpcb_scale"] = int(df.get("aqi_above_cpcb_scale", pd.Series(dtype=bool)).sum())

    # Derived calendar columns
    if time_col == "Datetime":
        df["Date"] = df["Datetime"].dt.normalize()
        df["Hour"] = df["Datetime"].dt.hour.astype("int16")
    df["Year"] = df[time_col].dt.year.astype("int16")
    df["Month"] = df[time_col].dt.month.astype("int8")

    df = df.sort_values([entity_col, time_col], kind="stable").reset_index(drop=True)
    log["output_rows"] = int(len(df))
    log["missing_after_validation"] = {c: int(df[c].isna().sum()) for c in present_measures}
    return df, log


# Backwards-compatible wrappers -------------------------------------------------

def clean_city_day_data(df: pd.DataFrame, source_file: str = "city_day.csv"):
    return clean_observations(df, "city_day", source_file)


def clean_city_hour_data(df: pd.DataFrame, source_file: str = "city_hour.csv"):
    return clean_observations(df, "city_hour", source_file)


def clean_stations_metadata(df: pd.DataFrame, source_file: str = "stations.csv") -> tuple[pd.DataFrame, dict]:
    """Clean station metadata. Blank fields stay blank ("Unknown" for Status) - nothing is invented."""
    df = standardize_columns(df)
    require_columns(df, ["StationId"], source_file)
    log: dict = {"source_file": source_file, "input_rows": int(len(df))}
    for col in ("StationId", "StationName", "City", "State", "Status"):
        if col in df.columns:
            df[col] = df[col].astype("string").str.strip().replace("", pd.NA)
    if "Status" in df.columns:
        log["status_missing"] = int(df["Status"].isna().sum())
        df["Status"] = df["Status"].fillna("Unknown")
    blank_id = df["StationId"].isna()
    dup = df.duplicated(subset=["StationId"], keep="first") & ~blank_id
    log["dropped_blank_id"] = int(blank_id.sum())
    log["duplicates_removed"] = int(dup.sum())
    df = df.loc[~blank_id & ~dup].reset_index(drop=True)
    df["source_file"] = source_file
    log["output_rows"] = int(len(df))
    log["cities"] = int(df["City"].nunique()) if "City" in df.columns else 0
    return df, log


def completeness(df: pd.DataFrame, columns) -> float | None:
    """Share of non-null cells across `columns` (0-1). None if no such columns."""
    cols = [c for c in columns if c in df.columns]
    if not cols or len(df) == 0:
        return None
    return float(df[cols].notna().to_numpy().mean())
