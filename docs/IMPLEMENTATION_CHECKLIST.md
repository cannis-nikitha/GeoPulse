# GeoPulse: Audit Findings and Implementation Checklist

Status: **approved and implemented** (2026-10-24). See README §12 for what was verified.

---

## Part A: Audit findings

### A1. Environment (checked on this machine)

| Item | Finding | Impact |
|---|---|---|
| Python | 3.11.9 | Fine |
| Installed | pandas 3.0.1, numpy 2.2.6, pyarrow 20, scikit-learn 1.8, pytest 8.4 | Fine |
| **Not installed** | `streamlit`, `plotly`, `pyspark`, `kafka-python`, `happybase` | **The dashboard cannot launch right now.** No Spark has ever actually run. |
| Java | Only JDK 25. PySpark 4.x supports Java 17/21. No `JAVA_HOME`, no `HADOOP_HOME`/winutils. | Native Spark on Windows is fragile. |
| Docker | Docker Desktop 29.5 running (Linux engine) | Kafka, HBase and Spark can all run as real containers. |
| Git | Workspace is **not** a git repository | Will `git init` with a `.gitignore` that excludes raw data (290 MB). |
| Tests | 17/17 pass | The tests only cover the pure-Python helpers. |

### A2. Dataset (actual schemas)

| File | Size | Rows | Key columns | Notes |
|---|---|---|---|---|
| `city_day.csv` | 2.5 MB | 29,531 | `City, Date` | 26 cities, 2015-01-01 → 2020-07-01, 0 duplicate keys, 15.9% AQI missing |
| `city_hour.csv` | 63 MB | ~707k | `City, Datetime` | Same 26 cities, hourly |
| `station_day.csv` | 8.6 MB | ~108k | `StationId, Date` | 110 stations; all join cleanly to `stations.csv` |
| `station_hour.csv` | 210 MB | ~2.59M | `StationId, Datetime` | Needs Spark or chunked reads |
| `stations.csv` | 14 KB | 230 | `StationId, StationName, City, State, Status` | UTF-8 BOM; **no latitude/longitude**; `Status` often blank |

Pollutant columns in every observation file: PM2.5, PM10, NO, NO2, NOx, NH3, CO, SO2, O3, Benzene, Toluene, Xylene, AQI, AQI_Bucket.

**Spatial fact:** none of the five files contains coordinates. Station markers cannot be placed honestly without an external, cited coordinate source (see Decision 2).

### A3. What works, what is broken, what is fake

| Area | Verdict | Detail |
|---|---|---|
| `inspect_dataset.py` | Mostly works | Profiles only a 50k-row sample of large files, so missing-value stats for `station_hour` and `city_hour` are sample-based. |
| ETL `cleaner.py` | **Bug** | AQI category gaps: 50.5, 100.4 and 200.7 are all classified "Severe" (verified). |
| ETL `cleaner.py` | **Integrity issue** | Timestamps are written with a `Z` (UTC) suffix, but CPCB data is Indian local time (IST). Every hourly timestamp is mislabelled. |
| ETL `cleaner.py` | **Integrity issue** | Blank station `Status` is filled with "Active", which fabricates metadata. |
| ETL `cleaner.py` | Weak | Overwrites the source `AQI_Bucket` with a recomputed value and never reports disagreements. |
| ETL `pipeline.py` | **Broken coverage** | Reads only the first 50,000 rows of `city_hour.csv`, which is just Ahmedabad and Aizawl. The documented demo `--city Delhi` replays **0 events**. |
| ETL `pipeline.py` | Missing | `station_day` and `station_hour` are never processed. There is no run history and no logging to file. |
| Spark RDD | **Fake** | `AcademicRDD` is a plain Python list class. PySpark is not installed, so this path always runs. |
| Spark SQL | **Fake** | `AcademicSparkSQL` is **SQLite**, presented as "Spark SQL Engine". |
| Spark ML | **Fake + leakage** | It is scikit-learn labelled "Spark ML". Missing values are median-imputed over train and test together, which leaks future data. The saved metrics come from this. |
| Kafka producer | Partial | Writes to a local file when Kafka is absent and calls it a "stream". Send errors are silently swallowed and the producer never calls `flush()`. |
| Structured Streaming | **Fake** | The "consumer" is pandas reading a JSONL file. There is no Spark, no Kafka source and no checkpointing. |
| HBase | Partial | The schema and row-key logic are reasonable. The adapter reports "CONNECTED" in mock mode, has never been tested against a real HBase, and builds row keys in timezone-naive local time. |
| Haversine | Works | The math is correct. The hard-coded "verified" coordinates for 26 cities have no cited source. |
| `docker-compose.yml` | Incomplete | Kafka has no internal listener, so Spark in a container cannot reach it. There is no Spark service and no healthchecks. |
| Dashboard | Poor + dishonest | 1,156-line single file; 7 of 8 pages (no System Status); emoji buttons; hard-coded coverage dates; a permanent "Spark SQL Ready" pill and "Engine: PySpark" label although Spark is not installed; Kafka and HBase reported as "Buffer" instead of "Unavailable". |
| README / guide | Inaccurate | Copied paths (`c:\Users\HP\Documents\BigData_package`), "tested on Python 3.14", and "VERIFIED OPERATIONAL" claims for Spark components that never ran. |

---

## Part B: Decisions needed from you

**Decision 1: How Spark runs.** *(Recommended: Docker.)*
- **A. Docker (recommended).** Add a `spark` service (official `apache/spark` image with Python) to Docker Compose. RDD, SQL, ML and Structured Streaming run as real Spark jobs on the same network as Kafka and HBase. This avoids the JDK 25 incompatibility and winutils problems on Windows. The dashboard reads Spark outputs and can trigger jobs through `docker compose run`.
- **B. Native Windows.** Install a portable JDK 17 and winutils, then run PySpark locally. This is more fragile and harder to reproduce on the professor's or another student's machine.

**Decision 2: Map coordinates.** *(Recommended: A + C.)*
- **A. City-level map.** Mark each of the 26 cities with a city reference point from a cited public gazetteer (GeoNames). Label each point as a *city reference point, not a station location*, and colour it by real city AQI.
- **B. Station-level map from an external source.** Download real CPCB station coordinates (for example from OpenAQ, which needs a free API key) and match them to `StationId` only where the match is verifiable. Unmatched stations are listed but not plotted.
- **C. Import hook.** Accept an optional user-supplied `data/raw/station_coordinates.csv`. If it is present and validated, station markers appear automatically; otherwise the UI explains why it shows city level only.

**Decision 3: Remove the fake engines.** *(Recommended: yes.)* Delete `AcademicRDD`, the SQLite "Spark SQL" and the sklearn-as-Spark-ML. If Spark is unavailable, the job fails honestly with a retry command. A scikit-learn comparison may stay only if it is clearly labelled as *not Spark*.

---

## Part C: Implementation checklist (execution order)

### Phase 0: Foundations
- [ ] `git init`; update `.gitignore` to exclude `data/raw/`, large processed files, checkpoints, `.env` and the venv.
- [ ] Pin a working `requirements.txt` for Python 3.11. Replace unmaintained `kafka-python` with `kafka-python-ng` or `confluent-kafka`. Add `streamlit`, `plotly`, `pydeck` and `pyspark`, then install and verify.
- [ ] Add `src/config.py` holding all paths, ports, topic names and timezone (reads `.env`).
- [ ] Commit: baseline import.

### Phase 1: Dataset inspection and ETL
- [ ] Inspection: profile **full** files using chunked reads (exact row counts, missing values per column, duplicate keys, date ranges, join coverage). Write `outputs/reports/dataset_inspection_report.{json,md}`.
- [ ] Fix `classify_aqi` boundary gaps (use continuous `<=` upper bounds) and add tests at 50.5, 100.5, 200.5, 300.5 and 400.5.
- [ ] Keep the source `AQI_Bucket`. Add `AQI_Bucket_Derived` plus a `bucket_mismatch` flag and report mismatches.
- [ ] Label timestamps as `Asia/Kolkata` (IST); never use a `Z` suffix on local data.
- [ ] Stop fabricating station `Status`; keep blanks as "Unknown".
- [ ] Process **all** of `city_hour` (chunked) and add `station_day`, joined to `stations` on `StationId` with join-coverage stats.
- [ ] Process `station_hour` in chunks (or with Spark) to Parquet, partitioned by year.
- [ ] Missing-value policy: no zero-filling. Values outside physical ranges become null and are counted. No imputation in the cleaned data; imputation happens only inside the ML pipeline, fitted on the training set.
- [ ] Streaming events: build replay events from the full `city_hour` (all cities), with `source_file`, `source_row_key`, `data_mode=HISTORICAL_REPLAY` and an IST timestamp.
- [ ] Run log (`outputs/logs/etl_*.log`) and append-only run history (`outputs/reports/etl_run_history.jsonl`).
- [ ] `python run_etl.py` prints a clear success or failure and returns a matching exit code.
- [ ] Commit.

### Phase 2: Design system and app shell
- [ ] Split the 1,156-line file into `app/streamlit_app.py` (shell plus `st.navigation`) and `app/pages/*.py` (one file per page). Add `app/ui/theme.py` for tokens and CSS, `app/ui/components.py` for KPI tiles, panels, status pills, empty and error states and tooltips, and `app/ui/charts.py` for a shared Plotly template.
- [ ] Add `.streamlit/config.toml` with the dark base theme and palette from the brief (#0B1120, #080D18, #111B2D/#151F32, #263349, #36D6C5, #60A5FA).
- [ ] Sidebar: GeoPulse wordmark, 8 nav items with Material line icons and an active state, and a compact *live* service-status block.
- [ ] Header: page title, selected city, date range, dataset source and actual service status. No hard-coded dates.
- [ ] Remove emoji, neon and giant cards; use one typography scale (Inter plus a mono face for numbers).
- [ ] Commit.

### Phase 3: Pages (real data only)
- [ ] **Executive Overview:** latest recorded AQI for the selected city (with its date), valid observations, cities, stations, coverage, latest source timestamp, data-quality score (formula shown in a tooltip), AQI trend, pollutant comparison, city ranking, category distribution, recent observations and pipeline status. Clearly separates "latest recorded observation", "app run time" and "latest replayed event".
- [ ] **Air Quality Explorer:** source switch (city-day, city-hour, station-day), city, date range, pollutant multiselect, aggregation (hourly, daily or monthly, whichever the source supports), and AQI category filter. Shows the time series, PM trends, other pollutants, city averages, highs and lows, category distribution, sample and missing counts, and a CSV download. Empty selections get a proper empty state.
- [ ] **Spatial Intelligence:** PyDeck with the CARTO dark basemap (no API key; the app notes that tiles need internet), AQI-coloured markers using CPCB categories, a legend, tooltips, a selected-location panel, filters, a Haversine nearest-location lookup, a comparison table and the coverage-limitation notice. Marker type follows Decision 2.
- [ ] **Data Engineering and Quality:** raw files with sizes, schemas, input/output counts, missing values by column (heatmap), duplicates, validation failures, run history, log tail, output files and report downloads. Distinguishes *missing file*, *empty* and *failed*.
- [ ] Commit after each page.

### Phase 4: Spark batch (real Spark)
- [ ] `spark_rdd_demo.py`: real `SparkContext` running `textFile`/`parallelize`, then `map`, `filter` and `reduceByKey`, then `count`, `take` and small `collect` actions. Computes per-city PM2.5 means and severe-day counts and writes CSV.
- [ ] `spark_sql_demo.py`: real `SparkSession` reading Parquet, `printSchema`, temp view, city summary, monthly time series and pollutant statistics. Writes CSV and Parquet to `outputs/tables/`.
- [ ] Each job writes `outputs/reports/spark_*_run.json` (engine version, timestamp, row counts, status) so the dashboard shows *verified* only after a real run.
- [ ] Commit.

### Phase 5: Spark ML experiment
- [ ] Target: next-day AQI (horizon = 1 day), multi-city.
- [ ] Features: lags at t, t-1 and t-7, a 7-day rolling mean (computed from past values only), pollutants at t, month, day of week and city index.
- [ ] Chronological split (train < 2019-07-01 ≤ test, configurable). Imputer fitted on train only.
- [ ] `pyspark.ml` LinearRegression and RandomForest/GBT compared against a persistence baseline. Reports MAE, RMSE and R².
- [ ] Save metrics, predictions and train/test periods, plus a limitations section.
- [ ] **Predictive Analytics page:** target, model, periods, horizon, metrics against the baseline, actual-vs-predicted chart, residual distribution, interpretation and limitations. Every number is read from the saved artifact.
- [ ] Commit.

### Phase 6: Kafka and Structured Streaming
- [ ] Fix Docker Compose: Kafka in KRaft mode (no ZooKeeper), with dual listeners (`localhost:9092` for Windows and `kafka:29092` for containers), plus healthchecks, a Spark service and HBase.
- [ ] Producer: reads the replay events, validates them, publishes keyed by city with configurable topic and interval, calls `flush()`, and counts delivery failures. Writes a status heartbeat file. No silent file fallback: if Kafka is down, it exits with a clear message.
- [ ] Consumer: Spark Structured Streaming using the Kafka source, an explicit schema, `from_json`, a valid/invalid split (invalid events go to a separate sink), a watermark, 1-hour tumbling windows (count, average AQI, max PM2.5 and so on), checkpointing and a Parquet/JSON sink. Writes per-batch progress (`lastProgress` as JSON) for throughput.
- [ ] **Streaming Operations page:** Kafka probe (real broker metadata, not just an open port), producer and consumer status, processed and invalid counts, latest event time, throughput, recent events, windows and errors. Start/stop buttons launch and terminate real subprocesses (PID-tracked). If Kafka is down: honest status plus setup steps.
- [ ] Commit.

### Phase 7: HBase
- [ ] Schema: table `air_quality`. Row key `<SOURCE>|<ENTITY>|<reverse_epoch_ms>` (for example `STN|DL001|…` and `CITY|DELHI|…`), so city and station rows stay separate and the newest rows sort first per entity. Column families `m` (measurements) and `meta` (source, entity, event_time IST, quality flags).
- [ ] Timezone-aware row keys. Mock mode reports "NOT CONNECTED (in-memory test double)", never "CONNECTED".
- [ ] Add `src/storage/hbase_init.py` (create table) and `src/storage/hbase_load.py` (bulk-load windows or recent observations), using happybase over Thrift on the Docker HBase.
- [ ] Verification script that does put → get → scan and records the result in a status file. Document the `hbase shell` verification commands.
- [ ] Commit.

### Phase 8: Architecture and System Status
- [ ] **Big Data Architecture page:** SVG/HTML flow diagram (CSV → ETL → Spark RDD/SQL → Kafka → Structured Streaming → windows → HBase → dashboard, with Spark ML as a side path). Each node's status is computed (implemented, configured, running, verified or unavailable). Includes the requirement matrix (requirement → files → command → expected output → actual status).
- [ ] **System Status page:** checks for raw data, processed data, ETL outputs, the Spark last-run artifact, Kafka broker metadata, the streaming query heartbeat, a real HBase round-trip, model artifacts and coordinate availability. Each failing check shows setup guidance.
- [ ] Commit.

### Phase 9: Tests, docs and launch
- [ ] Tests: inspection, missing columns and files, duplicates, numeric validation, AQI boundaries, IST timestamps, coordinate validation, Haversine, event schema, window aggregation logic, HBase row keys and conversion, model-evaluation metrics, and no-leakage feature construction. Spark tests are skipped automatically if Spark is unavailable.
- [ ] Run the full suite, launch the app, click through every page, and capture screenshots to `outputs/figures/`.
- [ ] Rewrite `README.md` (all sections from the brief, exact PowerShell commands, verified vs. unverified table populated from real runs) and `docs/presentation_guide.md` (2-minute demo).
- [ ] Replace `run_all.bat` with `scripts/*.ps1` (setup, ETL, Spark jobs, streaming start/stop, dashboard).
- [ ] Final commit. No push.

---

## Part D: Final report (delivered at the end)

Files changed, UI and map improvements, implemented features, commands run, tests passed and failed, verified Big Data components, integrations not connected, launch commands and a professor demo walkthrough. All claims are backed by actual runs.
