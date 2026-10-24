# GeoPulse: Real-Time Spatial Big Data Analytics and Air Quality Intelligence

GeoPulse processes the CPCB India air-quality dataset (Kaggle, 2015–2020) through a working Big Data pipeline:
Python ETL → Apache Spark (RDD, SQL, ML) → Apache Kafka → Spark Structured Streaming → Apache HBase. The results are presented in an
eight-page environmental intelligence dashboard.

> **Historical data.** Every reading comes from 2015–2020. Replaying those records through Kafka demonstrates a
> streaming architecture; it does not make them live measurements. The UI labels observation time, replay
> time and app run time separately.

## Two modules in this repository

| Module | Data | Interface | Documentation |
|---|---|---|---|
| **Air-quality intelligence** (sections 1–15 below) | CPCB India, 2015–2020 | Streamlit dashboard | this README |
| **Smart-city backend** | Real NYC collisions, traffic speeds, weather, EPA air quality, facilities and boundaries, 2019–2023 | FastAPI (OpenAPI at `/docs`) | **[docs/SMART_CITY.md](docs/SMART_CITY.md)** |

The smart-city backend adds the following pieces, each with a purpose:
- **Multi-source ingestion and an ETL** with accepted, rejected and review zones.
- **PostgreSQL/PostGIS** for spatial queries.
- **A MinIO S3 data lake.**
- **Spark batch jobs** and a pandas-vs-Spark benchmark.
- **Kafka with Spark Structured Streaming** and deduplicated alerts.
- **Correlation and trend analysis.**
- **An experimental incident-risk model.**
- **OSRM road routing** to hospitals.
- **Natural-language queries** over approved analyses.

Quick start (Windows PowerShell, from this folder):

```powershell
py -3.11 -m venv .venv; .\.venv\Scripts\Activate.ps1; python -m pip install -r requirements.txt
docker compose --profile core up -d            # PostGIS + MinIO (other profiles: spark, stream, cluster, routing, legacy)
.\scripts\city_pipeline.ps1                    # ingest -> ETL -> PostGIS -> views -> baselines -> data lake
.\scripts\start_api.ps1                        # http://localhost:8000/docs
python -m pytest                               # tests
```

---

## 1. Problem and objectives

Air-quality observations arrive from many locations and periods, with missing values, sensor faults and large
hourly volumes. GeoPulse aims to:

1. clean and validate the raw records without inventing values;
2. analyse geographic and temporal pollution patterns;
3. demonstrate batch (Spark RDD/SQL), streaming (Kafka + Structured Streaming) and wide-column storage (HBase);
4. evaluate a next-day AQI model honestly against a baseline;
5. present everything in a professional dashboard whose status indicators reflect real checks.

Target users: environmental analysts, smart-city teams, researchers and students.

## 2. Dataset

Source: Kaggle, *Air Quality Data in India (2015–2020)* by Vijay Rohan (vopani), compiled from the Central Pollution Control Board
(CPCB). Place the CSVs in `data/raw/` (see [data/raw/README.md](data/raw/README.md)); they are not committed.

| File | Size | Rows | Natural key | Duplicate keys | Coverage |
|---|---:|---:|---|---:|---|
| city_day.csv | 2.45 MB | 29,531 | City, Date | 0 | 2015-01-01 → 2020-07-01 |
| city_hour.csv | 62.6 MB | 707,875 | City, Datetime | 0 | 2015-01-01 01:00 → 2020-07-01 00:00 |
| station_day.csv | 8.2 MB | 108,035 | StationId, Date | 0 | 2015-01-01 → 2020-07-01 |
| station_hour.csv | 209.5 MB | 2,589,083 | StationId, Datetime | 0 | 2015-01-01 01:00 → 2020-07-01 00:00 |
| stations.csv | 14 KB | 230 | StationId | 0 | — |

Observation columns: PM2.5, PM10, NO, NO2, NOx, NH3, CO (mg/m³), SO2, O3, Benzene, Toluene, Xylene (µg/m³),
AQI, AQI_Bucket. `stations.csv` has StationId, StationName, City, State and Status. **None of the files contain
latitude or longitude.** The 26 cities and 110 observed stations all join correctly. The full profile is in
`outputs/reports/dataset_inspection_report.md`.

## 3. Architecture

```
Historical CSVs ─► Python ETL & validation ─► Spark RDD + Spark SQL ─► Kafka producer/topic
                         │                                                      │
                         │ (Parquet)                                            ▼
                         ├──────► Spark ML training & evaluation      Spark Structured Streaming
                         │                       │                              │  (valid / invalid split)
                         ▼                       ▼                              ▼
                 GeoPulse dashboard ◄──── HBase wide-column store ◄── 1-hour windowed aggregation
```

| Layer | Technology | Where it runs |
|---|---|---|
| ETL | Python 3.11, pandas, pyarrow | Windows host |
| Batch, ML, streaming | Apache Spark 3.5.6 (Java 17) + spark-sql-kafka | `geopulse-spark` container |
| Messaging | Apache Kafka 3.9.1 (KRaft) | `geopulse-kafka` container |
| Storage | Apache HBase 2.1 + Thrift, `happybase` | `geopulse-hbase` container |
| Dashboard | Streamlit 1.66, Plotly, PyDeck (CARTO basemap) | Windows host |

Spark runs in Docker because the host only has JDK 25, which PySpark does not support, and native Spark on Windows also
needs winutils. `docker-compose.yml` defines all three services. Kafka advertises `localhost:9092` to Windows and
`kafka:29092` to containers.

## 4. ETL pipeline (`python run_etl.py`)

`src/etl/` contains `schema.py` (data dictionary), `cleaner.py`, `inspect_dataset.py` and `pipeline.py`.

- **Inspection:** every file is profiled in full with chunked reads: exact rows, dtypes, missing values per column,
  duplicate natural keys (hashed), coverage and join compatibility.
- **Timestamps:** parsed with explicit formats and stored as Indian Standard Time (never relabelled as UTC). Rows
  with unparseable timestamps or empty IDs are dropped and counted.
- **Validation:** non-numeric values and readings outside physical plausibility limits are set to null and counted.
  **Nothing is zero-filled or imputed** in the cleaned data. AQI above the 500 CPCB ceiling is kept and flagged.
- **Duplicates:** removed on the natural key, keeping the last occurrence. Large files use a two-pass global dedupe
  (8 bytes of hash per row).
- **Categories:** the source `AQI_Bucket` is kept. `AQI_Category` is derived with continuous CPCB thresholds, and
  disagreements are counted (0 found).
- **Provenance:** each row keeps `source_file` and its exact `source_line`.
- **Outputs:** `data/processed/*.parquet` (station_hour is partitioned by year), a CSV copy for the RDD demo, a
  sample of replay events, the quality report, run history and log files.
- **Exit codes:** 0 = success, 1 = partial (missing or empty input), 2 = failure.

Last run: 3,434,754 clean rows in about 23 s. Core completeness (non-null validated cells across PM2.5, PM10, NO2, SO2, CO,
O3 and AQI) is 83.6% for city_day and 73.3% for station_hour. 1,267 implausible CO readings were nulled.

**Spatial reference:** `python -m src.spatial.build_city_reference` matches each city to the GeoNames gazetteer
(CC BY 4.0) by name and state. 25 of 26 cities are mapped. **Jorapokhar is deliberately left unmapped:** GeoNames'
only Jorapokhar is about 150 km from the CPCB station.

## 5. Spark (all jobs are real Spark: `.\scripts\run_spark_jobs.ps1 [rdd|sql|ml]`)

| Job | What it demonstrates | Verified result |
|---|---|---|
| `spark_rdd_demo.py` | `textFile`, `filter`, `mapPartitions`, `map`, `reduceByKey`, `mapValues`, `sortBy`, `leftOuterJoin`; actions `first`, `count`, `take`, `collect` | 29,531 records, 4 partitions; highest mean PM2.5: Patna 123.5 µg/m³, Delhi 117.2, Gurugram 117.1 |
| `spark_sql_demo.py` | Parquet DataFrames, `printSchema`, temp views, SQL city summaries, monthly series, pollutant statistics (`stack` and `percentile_approx`), an hourly profile over 2,589,083 station_hour rows | Results in `outputs/tables/spark_sql_*.csv` and the Spark-written Parquet `spark_sql_monthly_city.parquet` |
| `spark_ml_demo.py` | `pyspark.ml` next-day AQI | See below |

**ML experiment.**
- **Target:** city AQI on day t+1 (horizon of 1 day).
- **Features:** AQI(t), calendar-exact lags t-1, t-2 and t-7, a 7-day trailing mean, the pollutants at t, month, day of week and the city (one-hot).
- **Split:** chronological, training before 2019-01-01 (13,041 rows, 18 cities) and testing from 2019-01-01 to 2020-06-30 (11,302 rows, 26 cities).
- **Imputation:** median imputer fitted on the training data only.

| Model (test period) | MAE | RMSE | R² |
|---|---:|---:|---:|
| Persistence baseline (AQI(t+1) = AQI(t)) | 26.31 | 59.99 | 0.746 |
| LinearRegression | 24.80 | **49.86** | **0.824** |
| RandomForest (selected, lowest MAE) | **23.71** | 52.05 | 0.808 |
| GBT | 25.73 | 58.86 | 0.755 |

RandomForest reduces MAE by 9.9% against persistence. LinearRegression has the best RMSE and R², and both are reported.

Limitations:
- There are no weather drivers in the data.
- The test period includes the 2020 COVID-19 lockdown.
- 8 test cities have no training history.
- Ahmedabad's CO readings are anomalous and inflate its AQI.

This is a historical evaluation, not a guaranteed forecast.

## 6. Streaming

**Producer** (`src/streaming/kafka_producer.py`, runs on the host)
- Replays cleaned `city_hour` rows in event-time order as schema-v1 JSON (`src/streaming/event_schema.py`).
- Each event carries `data_mode=HISTORICAL_REPLAY`, `observed_at` (IST, with offset), entity identifiers, all pollutants, source file and line, and the replay sequence and time.
- Messages are keyed by city. Delivery uses `acks=all` with callbacks, and the topic and interval are configurable.
- Optional, clearly marked malformed test messages exercise the invalid-event path.
- If Kafka is down the producer stops with an error. There is no silent file fallback.

**Consumer** (`src/streaming/spark_streaming_consumer.py`, runs in the Spark container)
- Reads the Kafka source with an explicit schema through `from_json`.
- Validates each event. Invalid events go to `outputs/streaming/invalid/` with a reason.
- Valid events go to the Parquet sink and the HBase `air_quality` table.
- **1-hour tumbling windows** are aligned to IST hours, with a 2-hour watermark and `dropDuplicatesWithinWatermark(event_id)`. They are written to Parquet and to `air_quality_windows`.
- Both queries are checkpointed, and a heartbeat with throughput is written every 2 s.
- Stopping is graceful: the consumer watches for a stop-flag file.

Verified run (1–3 June 2020, all cities):

| Measure | Result |
|---|---|
| Events published and acknowledged | 1,839 (the other 33 rows had no measurements and were skipped) |
| Valid events processed | 1,839 |
| Malformed test messages rejected | 37, under 3 reasons |
| Windows emitted (each aligned to :00 IST) | 1,764 |
| HBase rows written | 1,839 event rows and 1,764 window rows |
| Late rows dropped | 0 |

Two real bugs were found and fixed while building this:
- Spark aligns windows to UTC, so IST windows initially ran from :30 to :30.
- The Thrift server drops idle HBase connections; the writer now reconnects.

## 7. HBase schema (`src/storage/`)

- **Tables:** `air_quality` (events) and `air_quality_windows` (aggregates).
- **Row key:** `SOURCE#ENTITY#REVERSE_TS`, for example `CITY#DELHI#8406458199999`.
  - `SOURCE` is `CITY` or `STATION`, which keeps city aggregates and stations separate.
  - `REVERSE_TS` is `9999999999999 − epoch_ms`. It is timezone-aware and zero-padded, so a prefix scan returns the newest rows first.
- **Column families:** `m` holds measurements or window metrics, stored sparsely (missing values are omitted). `meta` holds city, station, observed_at, category, source file and line, data mode and quality flag.
- **Verification:** `python -m src.storage.hbase_verify` creates the tables, writes real observations, reads them back by key, checks newest-first prefix scans and records the result in `outputs/reports/hbase_verification.json`. Status: SUCCESS.
- **Manual check:** `docker compose exec hbase hbase shell`, then `scan 'air_quality', {ROWPREFIXFILTER => 'CITY#DELHI#', LIMIT => 3}`.

## 8. Spatial methodology

- **City markers:** placed at cited GeoNames *city reference points*, coloured by mean AQI category (CPCB legend). The UI states that these are not station locations.
- **Stations:** not plotted, because the dataset has no station coordinates. A genuine `data/raw/station_coordinates.csv` (StationId, Latitude, Longitude, Source) can be added. It is validated (WGS-84, inside India, no duplicates) and joined on StationId only.
- **Nearest lookup:** Haversine distance with R = 6,371.0088 km.
- **Basemap:** CARTO dark tiles (no API key, needs internet). The rest of the analysis works offline.

## 9. Dashboard (http://localhost:8501)

| Page | Contents |
|---|---|
| Executive overview | Latest recorded AQI, valid records, cities, stations reporting, coverage, core completeness (formula in a tooltip); AQI trend with CPCB bands; category distribution; city ranking; pollutant comparison; recent observations; pipeline status |
| Air quality explorer | Source (city daily, city hourly or station daily), city or station, dates, pollutants, aggregation (hourly, daily or monthly), AQI category filter; time series, comparisons, extremes with source lines, missing-value counts, CSV download |
| Spatial intelligence | PyDeck map, legend, tooltips, click-to-select panel with station catalogue, Haversine nearest lookup, comparison table, coordinate-integrity notice |
| Streaming operations | Real start/stop of the consumer and producer, live KPIs (topic messages, acks, valid and invalid events, latest event, throughput), windows chart, rejected messages, errors |
| Predictive analytics | Metrics against the baseline, actual vs predicted, residuals, per-city MAE, feature importance, interpretation, limitations, re-run in Spark |
| Data engineering & quality | Raw inventory, schema, missing-value heatmap, ETL record flow, validation failures, run history, log, outputs, downloads, "Run ETL now" |
| Big Data architecture | SVG topology with live component states; requirement matrix |
| System status | 10 real health checks with evidence and fix guidance; environment details; job logs |

Status vocabulary: **Verified** means a real run succeeded and was recorded. **Running** means the service is live now.
**Configured** means it is implemented but has not been run. **Unavailable**, **Missing** and **Failed** are self-explanatory.
A component is never shown as healthy just because its Python package is installed.

## 10. Windows setup (PowerShell)

Prerequisites:
- Python 3.11.
- Docker Desktop with the WSL2 backend, running. Allocate at least 6 GB of memory.
- The Kaggle CSVs in `data\raw\`.

```powershell
cd C:\Users\naren\Projects\Nikitha_Akka\GeoPulse
.\scripts\setup.ps1              # pip install, docker compose up --build, ETL, Spark jobs, HBase check
.\scripts\start_dashboard.ps1    # http://localhost:8501
```

Individual commands:

```powershell
python -m pip install -r requirements.txt
docker compose --profile all up -d --build                 # kafka, hbase, spark (wait about 60 s for HBase)
python run_etl.py                            # ETL + inspection report
.\scripts\run_spark_jobs.ps1                 # rdd, sql and ml (or: .\scripts\run_spark_jobs.ps1 ml)
python -m src.storage.hbase_verify           # HBase put/get/scan verification
.\scripts\start_streaming.ps1 -Reset         # consumer, then a 1-7 June 2020 replay
.\scripts\stop_streaming.ps1
python -m streamlit run app/streamlit_app.py
```

If PowerShell blocks scripts, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once.

## 11. Testing

```powershell
python -m pytest                                                    # host: 70 passed, 1 skipped (Spark module)
docker compose exec spark python3 -m pytest tests/test_spark_logic.py -p no:cacheprovider   # 4 passed
```

The tests cover:
- inspection (missing, empty and OK files), schema errors, duplicates, numeric and range validation, and AQI boundaries;
- IST parsing, station status honesty and completeness;
- coordinate validation and loaders, and Haversine;
- event build and validation, and the HBase row key (ordering, timezone, collisions) and cell conversion;
- adapter connection honesty;
- in Spark: validation reasons, IST window alignment, window aggregation, and ML features with no leakage.

## 12. Verified vs not verified (on the development machine, 2026-10-24)

| Component | Status |
|---|---|
| ETL, inspection, quality reports | Verified |
| Spark RDD, SQL, ML (Spark 3.5.6) | Verified |
| Kafka producer → topic | Verified (1,839 events acknowledged) |
| Spark Structured Streaming (windows, invalid sink, checkpoints) | Verified |
| HBase writes from streaming, plus put/get/scan | Verified |
| Dashboard, all 8 pages | Launched and checked in a browser, no exceptions |
| `scripts/setup.ps1` on a fresh machine | **Not run end to end.** Its steps were run individually |
| Station-level map | **Not available**: there are no coordinates in the dataset |

## 13. Known limitations

- The data is historical (2015–2020); there is no live feed.
- Station locations are unknown. The map shows city reference points, and Jorapokhar is unmapped.
- Ahmedabad's CO values (mean 20.8 mg/m³ against about 2 elsewhere) look like sensor or unit issues. They inflate its AQI, which is kept as published.
- The ML model has no meteorological inputs. The test period includes the COVID-19 lockdown, and 8 cities have no training history.
- Docker Desktop is required for Spark, Kafka and HBase. The ETL and the data pages work without it.
- Kafka and HBase are single-node development deployments with no replication or security.

## 14. Two-minute demonstration

See [docs/presentation_guide.md](docs/presentation_guide.md).

## 15. Requirements → implementation

| Requirement | Files | Command | Output |
|---|---|---|---|
| Dataset inspection | `src/etl/inspect_dataset.py` | `python run_etl.py` | `outputs/reports/dataset_inspection_report.md` |
| ETL and data quality | `src/etl/*` | `python run_etl.py` | `data/processed/`, `etl_quality_summary.md`, `outputs/logs/` |
| Spark RDD | `src/spark/spark_rdd_demo.py` | `.\scripts\run_spark_jobs.ps1 rdd` | `outputs/tables/rdd_city_pm25_summary.csv` |
| Spark SQL | `src/spark/spark_sql_demo.py` | `.\scripts\run_spark_jobs.ps1 sql` | `outputs/tables/spark_sql_*` |
| Spark ML | `src/spark/spark_ml_demo.py` | `.\scripts\run_spark_jobs.ps1 ml` | `spark_ml_metrics.json`, `spark_ml_predictions.csv` |
| Kafka producer | `src/streaming/kafka_producer.py` | `.\scripts\start_streaming.ps1` | topic `geopulse-air-quality` |
| Structured Streaming | `src/streaming/spark_streaming_consumer.py` | `.\scripts\start_streaming.ps1` | `outputs/streaming/` |
| HBase | `src/storage/*` | `python -m src.storage.hbase_verify` | `hbase_verification.json` |
| Spatial | `src/spatial/*` | `python -m src.spatial.build_city_reference` | `data/reference/city_reference_points.csv` |
| Dashboard | `app/` | `.\scripts\start_dashboard.ps1` | http://localhost:8501 |
| Tests | `tests/` | `python -m pytest` | `outputs/reports/pytest_summary.json` |

The live version of this matrix, with statuses computed from the artifacts, is on the **Big Data architecture** page.
