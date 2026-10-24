# GeoPulse ETL Pipeline Quality Summary

- **Execution Status**: `SUCCESS`
- **Runtime**: 1.82 seconds
- **Timestamp**: 2026-10-24 15:48:08

## Steps Summary

### Step: `city_day`
- Status: `SUCCESS`
- Records: 29,531 raw -> 29,531 clean (100.0% retained)
- Duplicates Removed: 0
- Physical Limit Violations: {'CO': 19, 'AQI': 93}

### Step: `stations`
- Status: `SUCCESS`
- Records: 230 raw -> 230 clean (0% retained)

### Step: `city_hour_streaming`
- Status: `SUCCESS`
- Records: 50,000 raw -> 50,000 clean (100.0% retained)
- Duplicates Removed: 0
- Physical Limit Violations: {'CO': 1267, 'AQI': 2638}

## Generated Artifacts

- `data\processed\city_day_clean.csv`
- `data\processed\city_day_clean.parquet`
- `data\processed\stations_clean.csv`
- `data\processed\city_hour_sample_clean.csv`
- `data\processed\streaming_sample_events.json`
