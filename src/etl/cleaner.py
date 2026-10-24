"""
GeoPulse ETL: Data Cleaning, Standardization, and Validation Module
Implements domain-aware validation rules conforming to Central Pollution Control Board (CPCB) standards.
"""

from datetime import datetime, timezone
import pandas as pd
import numpy as np

# CPCB Air Quality Index Categories
AQI_BUCKETS = [
    (0, 50, "Good"),
    (51, 100, "Satisfactory"),
    (101, 200, "Moderate"),
    (201, 300, "Poor"),
    (301, 400, "Very Poor"),
    (401, 5000, "Severe")
]

# Physical plausible sensor measurement ranges (min, max)
POLLUTANT_VALID_RANGES = {
    "PM2.5": (0.0, 1000.0),    # µg/m³
    "PM10": (0.0, 1500.0),     # µg/m³
    "NO": (0.0, 1000.0),       # µg/m³
    "NO2": (0.0, 1000.0),      # µg/m³
    "NOx": (0.0, 1000.0),      # ppb / µg/m³
    "NH3": (0.0, 1000.0),      # µg/m³
    "CO": (0.0, 100.0),        # mg/m³
    "SO2": (0.0, 1000.0),      # µg/m³
    "O3": (0.0, 1000.0),       # µg/m³
    "Benzene": (0.0, 500.0),   # µg/m³
    "Toluene": (0.0, 1000.0),  # µg/m³
    "Xylene": (0.0, 500.0),    # µg/m³
    "AQI": (0.0, 1000.0)       # Index score
}


def classify_aqi(aqi_val):
    """Categorizes numeric AQI into CPCB health categories."""
    if pd.isna(aqi_val) or aqi_val < 0:
        return "Unknown"
    for low, high, bucket in AQI_BUCKETS:
        if low <= aqi_val <= high:
            return bucket
    return "Severe"


def validate_and_filter_ranges(df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """
    Validates pollutant values against physical limits.
    Negative or impossible values (> max threshold) are marked as anomalous and converted to NaN.
    """
    outliers_detected = {}
    cleaned_df = df.copy()

    for col, (min_v, max_v) in POLLUTANT_VALID_RANGES.items():
        if col in cleaned_df.columns:
            numeric_col = pd.to_numeric(cleaned_df[col], errors='coerce')
            invalid_mask = (numeric_col < min_v) | (numeric_col > max_v)
            count_invalid = int(invalid_mask.sum())
            if count_invalid > 0:
                outliers_detected[col] = count_invalid
                numeric_col[invalid_mask] = np.nan
            cleaned_df[col] = numeric_col

    return cleaned_df, outliers_detected


def clean_city_day_data(df: pd.DataFrame, source_file="city_day.csv") -> tuple[pd.DataFrame, dict]:
    """
    Cleans, deduplicates, validates, and standardizes city_day dataset.
    """
    initial_rows = len(df)
    log = {"source_file": source_file, "initial_rows": initial_rows}

    # 1. Standardize column names
    df = df.copy()
    df.columns = [c.strip() for c in df.columns]

    # 2. Date parsing
    df['Date'] = pd.to_datetime(df['Date'], errors='coerce')
    df = df.dropna(subset=['Date', 'City'])
    df['Date_str'] = df['Date'].dt.strftime('%Y-%m-%d')
    df['Year'] = df['Date'].dt.year
    df['Month'] = df['Date'].dt.month
    df['DayOfWeek'] = df['Date'].dt.day_name()

    # 3. Deduplication based on (City, Date)
    dup_mask = df.duplicated(subset=['City', 'Date_str'], keep='last')
    duplicates_removed = int(dup_mask.sum())
    df = df[~dup_mask].copy()
    log['duplicates_removed'] = duplicates_removed

    # 4. Outlier & Physical Range validation
    df, outliers = validate_and_filter_ranges(df)
    log['outliers_flagged'] = outliers

    # 5. Bucket classification reconciliation
    # Ensure AQI_Bucket is properly synchronized with AQI
    df['AQI_Bucket_Clean'] = df['AQI'].apply(classify_aqi)

    # 6. Provenance metadata
    df['etl_processed_at'] = datetime.now(timezone.utc).isoformat()
    df['provenance_source'] = source_file

    # Sort chronological per city
    df = df.sort_values(by=['City', 'Date']).reset_index(drop=True)
    log['final_rows'] = len(df)
    log['retained_percentage'] = round((len(df) / initial_rows) * 100, 2) if initial_rows > 0 else 0

    return df, log


def clean_city_hour_data(df: pd.DataFrame, source_file="city_hour.csv") -> tuple[pd.DataFrame, dict]:
    """
    Cleans and prepares hourly city data.
    """
    initial_rows = len(df)
    log = {"source_file": source_file, "initial_rows": initial_rows}

    df = df.copy()
    df.columns = [c.strip() for c in df.columns]

    # Datetime parse
    df['Datetime'] = pd.to_datetime(df['Datetime'], errors='coerce')
    df = df.dropna(subset=['Datetime', 'City'])
    df['Datetime_iso'] = df['Datetime'].dt.strftime('%Y-%m-%dT%H:%M:%SZ')
    df['Date'] = df['Datetime'].dt.strftime('%Y-%m-%d')
    df['Hour'] = df['Datetime'].dt.hour

    # Deduplication based on (City, Datetime)
    dup_mask = df.duplicated(subset=['City', 'Datetime_iso'], keep='last')
    duplicates_removed = int(dup_mask.sum())
    df = df[~dup_mask].copy()
    log['duplicates_removed'] = duplicates_removed

    # Range validation
    df, outliers = validate_and_filter_ranges(df)
    log['outliers_flagged'] = outliers

    df['AQI_Bucket_Clean'] = df['AQI'].apply(classify_aqi)
    df['etl_processed_at'] = datetime.now(timezone.utc).isoformat()
    df['provenance_source'] = source_file

    df = df.sort_values(by=['City', 'Datetime']).reset_index(drop=True)
    log['final_rows'] = len(df)
    log['retained_percentage'] = round((len(df) / initial_rows) * 100, 2) if initial_rows > 0 else 0

    return df, log


def clean_stations_metadata(df: pd.DataFrame, source_file="stations.csv") -> tuple[pd.DataFrame, dict]:
    """
    Cleans and standardizes stations metadata.
    """
    initial_rows = len(df)
    df = df.copy()
    df.columns = [c.strip() for c in df.columns]

    # Deduplicate by StationId
    if 'StationId' in df.columns:
        df = df.drop_duplicates(subset=['StationId'], keep='first')

    df['City'] = df['City'].astype(str).str.strip()
    df['State'] = df['State'].astype(str).str.strip() if 'State' in df.columns else "Unknown"
    df['Status'] = df['Status'].fillna("Active").astype(str).str.strip() if 'Status' in df.columns else "Active"

    log = {
        "source_file": source_file,
        "initial_rows": initial_rows,
        "final_rows": len(df),
        "unique_cities_represented": int(df['City'].nunique())
    }
    return df, log


if __name__ == "__main__":
    from pathlib import Path
    project_root = Path(__file__).resolve().parents[2]
    raw_csv = project_root / "data" / "raw" / "city_day.csv"
    processed_dir = project_root / "data" / "processed"
    processed_dir.mkdir(parents=True, exist_ok=True)

    print("=" * 60)
    print(" GeoPulse: Running Cleaner directly on city_day.csv")
    print("=" * 60)

    if not raw_csv.exists():
        print(f"[ERROR] Raw CSV not found at: {raw_csv}")
    else:
        print(f"-> Loading {raw_csv}...")
        raw_df = pd.read_csv(raw_csv, low_memory=False)
        print(f"-> Raw rows: {len(raw_df):,}")

        clean_df, clean_log = clean_city_day_data(raw_df)
        out_csv = processed_dir / "city_day_clean.csv"
        clean_df.to_csv(out_csv, index=False)

        print("\n[SUCCESS] Cleaning Completed:")
        print(f"  - Initial Rows:        {clean_log['initial_rows']:,}")
        print(f"  - Duplicates Removed:  {clean_log['duplicates_removed']:,}")
        print(f"  - Clean Rows Saved:    {clean_log['final_rows']:,} ({clean_log['retained_percentage']}%)")
        print(f"  - Outliers Handled:    {clean_log['outliers_flagged']}")
        print(f"  - Output Saved To:     {out_csv}")
    print("=" * 60)
