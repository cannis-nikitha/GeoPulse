# GeoPulse ETL Quality Summary

- Run ID: `20261024T111208Z`
- Status: **SUCCESS**
- Started (UTC): 2026-10-24T11:12:08+00:00
- Duration: 22.55 s
- Log: `outputs/logs/etl_20261024T111208Z.log`

## Steps

| Step | Status | Input rows | Output rows | Duplicates removed | Range violations | Core completeness |
|---|---|---:|---:|---:|---|---:|
| stations | SUCCESS | 230 | 230 | 0 | 0 | — |
| city_day | SUCCESS | 29531 | 29531 | 0 | 19 | 83.6% |
| city_hour | SUCCESS | 707875 | 707875 | 0 | 1267 | 79.1% |
| station_day | SUCCESS | 108035 | 108035 | 0 | 19 | 78.1% |
| station_hour | SUCCESS | 2589083 | 2589083 | 0 | 1267 | 73.3% |
| replay_events | SUCCESS | — | 4227 | — | 0 | — |

## Metric definitions

- **Core completeness** = non-null cells in (PM2.5, PM10, NO2, SO2, CO, O3, AQI) ÷ (rows × 7), after validation.
- **Uniqueness** = 1 − duplicates removed ÷ input rows.
- **Retained** = output rows ÷ input rows.

## Outputs

- `outputs/reports/dataset_inspection_report.json`
- `data/processed/stations.parquet`
- `data/processed/city_day.parquet`
- `data/processed/city_day_clean.csv`
- `data/processed/city_hour.parquet`
- `data/processed/station_day.parquet`
- `data/processed/station_hour/year=*/part-*.parquet`
- `data/processed/replay_events_sample.jsonl`
