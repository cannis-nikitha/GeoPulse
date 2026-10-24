# GeoPulse Smart-City Backend

Spatial Big Data intelligence for **New York City**. The backend ingests real public data on traffic collisions, road speeds, weather, air quality, hospitals and boundaries. It cleans and validates the data, stores it in a PostGIS spatial database and an S3-compatible data lake, and processes it with Apache Spark. It also replays or simulates event streams through Kafka and Spark Structured Streaming, raises alerts, and serves everything through a documented FastAPI.

> **Data honesty.**
> - Every dataset is real public data unless it is labelled `data_origin = SIMULATED`. The generator is used only for tests and streaming demos.
> - Streams are either `HISTORICAL_REPLAY` of real records or `SIMULATED`. They are never presented as a live feed.
> - Risk scores are **experimental estimates**, not predictions of specific accidents.
> - All Spark benchmark configurations ran on **one physical machine**.

![architecture](smart_city_architecture.svg)

## 1. Datasets (real, 2019-01-01 → 2023-12-31)

| Dataset | Publisher / licence | Raw rows | Clean rows in PostGIS | Notes |
|---|---|---:|---:|---|
| NYPD Motor Vehicle Collisions | NYC Open Data | 635,456 | 580,546 incidents | 51,290 without coordinates and 3,503 at (0,0) → *review*; 117 DST-ambiguous times → *review*; borough derived by spatial join for 176,605 unlabelled crashes |
| NYC DOT Traffic Speeds | NYC Open Data | 225,985 link-days, 226,941 borough-hours | 204,993 / 202,592 | aggregated at source (SoQL); 20,169 link-days with no valid reading → rejected; inconsistent borough labels standardised |
| DOT sensor link geometry | NYC Open Data | 137 | 137 road links | LineStrings rebuilt from point strings, truncated points dropped |
| Open-Meteo hourly weather | Open-Meteo (CC BY 4.0) | 219,120 | 219,070 | 5 borough grid points; DST transitions → review |
| US EPA AQS hourly PM2.5 (88101) and NO2 (42602) | US EPA (public domain) | 324,418 (NYC counties) | 263,298 rows at 7 sites (PM2.5: 96,482 at 5 sites; NO2: 166,816 at 4 sites) | 60,362 secondary-instrument (POC) duplicates rejected; 758 negative readings → review; NO2 ppb also converted to µg/m³ (×1.88) |
| NYS DOH health facilities | health.data.ny.gov | 589 | 566 (61 hospitals, 505 clinics) | 18 duplicate registrations rejected; 5 without coordinates (incl. Wyckoff Heights Medical Center) → review |
| FDNY firehouses | NYC Open Data | 219 | 219 | |
| Borough and 2020 NTA boundaries | NYC DCP | 5 + 262 | 267 areas | MultiPolygons, area km² on the spheroid |

The raw zone also keeps every download with its SHA-256, request parameters and licence (`data/lake/raw/<dataset>/_manifest.json`).

## 2. Setup (Windows 11, VS Code, PowerShell)

```powershell
cd C:\Users\naren\Projects\Nikitha_Akka\GeoPulse
py -3.11 -m venv .venv                       # Python 3.11 is the tested version (3.12 should also work)
.\.venv\Scripts\Activate.ps1                 # VS Code: "Python: Select Interpreter" -> .venv
python -m pip install -r requirements.txt
Copy-Item .env.example .env                  # local development values; no real secrets needed
docker compose --profile core up -d          # PostGIS + MinIO
docker compose --profile spark build         # Spark 3.5.6 image with Kafka, S3A and JDBC jars
.\scripts\verify.ps1                         # packages, services and loaded data
```

Docker Desktop must use the WSL2 backend. Start only the profiles you need on a 16 GB machine:

| Profile | Services | Needed for |
|---|---|---|
| `core` | PostGIS, MinIO | API, loading, analytics |
| `spark` | Spark runtime | Spark jobs, benchmarks, streaming consumer |
| `stream` | Kafka | streaming |
| `cluster` | Spark master + 2 workers | the multi-worker benchmark |
| `routing` | OSRM | road travel times (build first: `.\scripts\build_osrm.ps1`) |
| `legacy` | HBase | the air-quality module |

## 3. Running each component

| Component | Command |
|---|---|
| Whole pipeline (ingest → ETL → load → views → baselines → lake) | `.\scripts\city_pipeline.ps1` (add `-WithSpark` for the Spark jobs) |
| Ingestion only (idempotent) | `python -m src.ingestion.run --all` · one dataset: `--dataset nyc_collisions` · re-download: `--force` |
| ETL only (incremental; no services needed) | `python -m src.etl.city_pipeline` · `--retry-failed` · `--force` |
| Load into PostGIS | `python -m src.db.migrate` then `python -m src.db.load` |
| Analytical views | `python -m src.analytics.views` |
| Data lake sync | `python -m src.lake.s3 sync` · list: `python -m src.lake.s3 ls curated/` |
| Spark job | `docker compose exec spark spark-submit src/spark/city_jobs.py --job hotspots --partitions 16 --salt 8` |
| Benchmark | `docker compose --profile cluster up -d` then `python -m src.benchmark.run --cluster` |
| Streaming consumer | `docker compose --profile stream --profile spark up -d`, then `POST /api/v1/stream/consumer/start` |
| Replay / simulator | `python -m src.streaming.city_simulator replay --start 2021-07-04 --end 2021-07-05` or `... simulate --hours 24` |
| Risk model | `python -m src.ml.hotspot_risk train --activate` · `python -m src.ml.hotspot_risk predict --date 2024-01-01` |
| API | `.\scripts\start_api.ps1` → <http://localhost:8000/docs> |
| Tests | `python -m pytest` (DB-backed tests skip when PostGIS is down) |

## 4. ETL and data quality

- **Reuse:** `src/etl/cleaner.py` (coercion, plausibility ranges, column checks) drives both the CPCB air-quality pipeline and the smart-city transforms (`src/etl/city_transforms.py`).
- **Three-way split:**
  - **rejected:** cannot be used. Examples: missing or duplicate ID, unparseable time, negative casualty count, unsupported unit.
  - **review:** a real record that is unsafe for spatial or time analytics as it stands. Examples: missing or (0,0) coordinates, outside the city envelope, DST-ambiguous local time, negative instrument noise, very low sensor coverage.
  - **accepted:** passes every rule.
- **Never inventing values:** implausible values are nulled, never zero-filled, and nothing is imputed in the clean data.
- **Time zones:** local NYC times are converted to UTC. Times that are ambiguous or nonexistent under DST go to review instead of being guessed.
- **Units:** mph → km/h; NO2 ppb → µg/m³ (×1.88 at 25 °C); CO and PM keep their source units.
- **Incremental runs:** each raw partition's SHA-256 is recorded in `data/lake/_etl_state.json`. Unchanged partitions are skipped, and `--retry-failed` reruns only failures.
- **Records:** every job and step (with its transformation log) is written to `outputs/jobs/` and mirrored to the PostGIS tables `etl_jobs` and `etl_job_steps`. Rejected and review rows are loaded into `quality_records` for the API.

## 5. Spatial database (PostgreSQL 16 + PostGIS 3.4)

- **Coordinate systems:** storage uses EPSG:4326. Radius and distance queries cast to `geography`, so results are in metres on the WGS-84 spheroid. Grid hotspots use EPSG:32618 (UTM 18N, metres).
- **Indexes:** GiST on every geometry, plus geography expression indexes on incidents and facilities. A test confirms with `EXPLAIN` that radius queries use the index.
- **Queries** (`src/analytics/spatial.py`, all parameterised): bounding box (`&&`), radius (`ST_DWithin`), polygon (`ST_Within`, after validity and area checks), k-nearest (`<->`), per-area counts (spatial join), grid hotspots with z-scores, pollution by area (stations joined to polygons), and a regional comparison.
- **Neighbourhood assignment:** every incident, station and facility is assigned to its NTA with `ST_Within` at load time. 789 crashes fall outside all NTA polygons (piers, water edges) and keep their coordinates without an NTA.

## 6. API (FastAPI, 50+ endpoints, OpenAPI at `/docs`)

Every endpoint returns `{"data": ..., "meta": {data_origin, sources, filters, elapsed_ms, notes}}`. Errors return `{"error": {code, message, details}}` with status 404, 409, 422, 429, 503 or 500.

| Group | Examples |
|---|---|
| incidents | `GET /api/v1/incidents/radius?lat=40.758&lon=-73.9855&radius_m=500&date_from=2023-01-01&severity=injury` · `/bbox` · `POST /polygon` · `POST /polygon/summary` · `/counts?by=time&granularity=month` · `/by-area?area_type=nta&format=csv` · `/hotspots` |
| places | `/areas`, `/areas/{area_code}`, `/facilities/nearby`, `/pollution/stations`, `/pollution/high?threshold=35`, `/pollution/by-area`, `/weather/aggregate`, `/weather/incidents`, `/regions/compare` |
| data operations | `/datasets`, `/ingestion/batches`, `POST /ingestion/run`, `POST /etl/run`, `/etl/jobs`, `/etl/jobs/{id}`, `/quality/metrics`, `/quality/records?zone=review&format=csv` |
| spark | `POST /spark/jobs`, `/spark/jobs`, `/spark/jobs/{id}/result`, `/spark/benchmarks`, `/spark/benchmarks/{run_id}` |
| streaming | `/stream/status`, `/stream/events`, `/alerts`, `/alerts/rules`, `/stream/sensors`, `POST /stream/producer/start`, `POST /stream/consumer/start` (+ `/stop`) |
| analytics | `/analytics/correlation`, `/rainfall-incidents`, `/overlap`, `/trends/timeseries`, `/trends/compare`, `/trends/rankings`, `/trends/increasing`, `/trends/patterns` |
| predictions | `/predictions/risk?date=2024-01-01`, `/predictions/models`, `POST /predictions/retrain` |
| facilities & routing | `/facilities/route-analysis`, `/facilities/for-incident/{id}`, `/facilities/route` |
| ask | `POST /api/v1/ask {"question": "..."}`, `/ask/intents`, `/ask/log` |
| health | `/health`, `/health/dependencies` |

Lists are paginated (`limit` ≤ 1000, `offset`). Queries run under a 30 s statement timeout with a pooled connection. Most list endpoints accept `format=csv`.

## 7. Spark and the benchmark

`src/spark/city_jobs.py` runs real Spark 3.5.6 in the `spark` container:
- **JDBC export:** PostGIS → `s3a://geopulse-lake/curated/incidents_enriched`, 580,546 rows in 14 s.
- **Incident aggregation:** 14,575 rows of NTA × month × severity.
- **Grid hotspots:** with key salting for skewed cells.
- **Pollution exceedance days:** EPA 35 / WHO 15 µg/m³.
- **Borough × week panel:** joining four sources.

Every run is recorded in `spark_jobs`.

**Benchmark** (`src/benchmark`, report in `docs/benchmarks/`). Three identical tasks run in pandas and in Spark, with inputs cached so that only computation is timed. Results are medians of 3 repeats.

| At the largest size (4.64 M rows = real rows × 8) | aggregation | hotspot grid | area-time join |
|---|---:|---:|---:|
| pandas single process | 0.292 s | 0.270 s | 0.330 s |
| Spark local[1] | 1.126 s | 0.260 s | 0.644 s |
| Spark local[4] | 0.428 s | 0.128 s | 0.265 s |
| Spark standalone, 2 workers × 2 cores | 0.516 s | 0.159 s | 0.312 s |
| Spark local[8] | **0.264 s** | **0.098 s** | **0.213 s** |
| speedup local[8] vs local[1] (efficiency) | 4.27× (0.53) | 2.66× (0.33) | 3.02× (0.38) |

Findings:
- On the real 0.58 M rows, pandas is 3–8× faster, because Spark's scheduling overhead dominates.
- Spark overtakes pandas only at 2.3–4.6 M rows.
- 128 partitions is consistently slower than 8 (task overhead).
- The 2-worker standalone cluster is slightly slower than `local[4]` on the same cores, because of network shuffle between containers on one machine.

## 8. Streaming and alerts

**Path:** Kafka topics `city-incidents`, `city-pollution` and `city-weather` → Spark Structured Streaming (`src/streaming/city_consumer.py`). The consumer:
- parses with an explicit schema and validates (rejects keep their reason);
- deduplicates with `dropDuplicatesWithinWatermark(event_id)` and stores events with `ON CONFLICT`;
- uses a 2-hour watermark and 60-minute event-time windows;
- checkpoints both queries.

**Rules** (`config/alert_rules.yaml`):
- **pollution_threshold:** PM2.5 > 35.5 µg/m³ or NO2 > 100 ppb (hourly).
- **severe_incident:** a fatal crash, or ≥ 3 people injured.
- **incident_surge:** ≥ max(3, mean + 3·sd) incidents in an NTA per window, using per-NTA baselines from 2019–2023.
- **stale_sensor:** no update for 180 min of event time, evaluated within the same data mode.

Each alert has a unique key, so replays and restarts never duplicate alerts.

**Verified with real data (replay of 4–5 July 2021):**
- **Volume and alerts:** 892 events in, 36 alerts out: 15 PM2.5 fireworks exceedances (peak 158.8 µg/m³), 19 severe incidents and 2 surges.
- **Re-replay:** replaying the same days added 0 events and 0 alerts.
- **Simulated stream:** with late, duplicate and silent-sensor injection, it raised a stale-sensor alert for SIM-003 only.
- **Restart:** after a restart the consumer resumed from checkpoints without reprocessing.
- **Malformed messages:** 5 were rejected with the correct reasons.

## 9. Correlation and trends (results on the loaded data)

- **Rainfall vs daily incidents** (borough-days, Spearman): r = 0.015, 95 % CI (−0.006, 0.036), p = 0.15, n = 9,130. Negligible association. Wet days (≥ 5 mm) show 2.5–7.6 % more crashes per borough, but no borough difference is significant (Mann-Whitney p ≥ 0.16).
- **Traffic speed vs incidents:** r = −0.37 pooled across boroughs. The API flags that pooling mixes slow, dense Manhattan with fast, sparse Staten Island.
- **2019 → 2023:** 530 → 244 recorded collisions per day (−54 %).
- **Increasing areas** (Mann-Kendall, 2021–2023): 5 of 224 neighbourhoods test as significantly increasing, which is about what chance alone would produce (5.6 expected false positives). The API reports that expectation alongside the results.
- **Peak time:** Fridays at 16:00.
- **Air quality:** PM2.5 and NO2 correlate only weakly with daily traffic speed and incidents (|r| ≤ 0.09, coverage about 40 % of borough-days, because only some boroughs have monitors). The Spark pollution job finds 9 days above the EPA 35 µg/m³ daily standard at the Queens site, including the June 2023 wildfire smoke (daily mean 203.5 µg/m³).
- **Overlapping conditions** (high crash density, high nearby PM2.5, low nearby traffic speed): Midtown–Times Square, Fordham Heights and Murray Hill–Kips Bay. PM2.5 and speed come from the nearest sensor, and the distances are reported.

Every correlation response carries n, coverage, a confidence interval, minimum-sample checks and a no-causation note. Missing weather, speed or pollution values stay null; incident zeros are confirmed zeros.

## 10. Experimental risk model (`src/ml/hotspot_risk.py`)

- **Unit and target:** neighbourhood × day. The target is whether incidents exceed the neighbourhood's trailing 365-day 90th percentile, using only past days.
  - A first version with a fixed threshold drifted, because positive days fell from 5.7 % to 1.5 % as reporting declined. That version was replaced.
- **Features:** past-only lags and rolling means, calendar fields, borough weather on the day (standing in for a forecast) and the previous day's traffic speed.
- **Split:** chronological. 2019 is history only, 2020–21 train, 2022 validation, 2023 test.

| Test 2023 | ROC-AUC | PR-AUC | precision@20 per day | Brier |
|---|---:|---:|---:|---:|
| baseline: historical exceedance rate | 0.577 | 0.058 | 0.061 | 0.0464 |
| baseline: yesterday's count | 0.548 | 0.056 | 0.065 | – |
| RandomForest (selected on 2022) | 0.603 | **0.066** | 0.061 | 0.0463 |
| HistGradientBoosting | 0.604 | 0.065 | 0.063 | 0.0464 |

**Conclusion:** the gain over the baselines is real but small. At this scale, unusually bad crash days in a neighbourhood are mostly random.

The risk API returns:
- **risk scores and uncertainty**, the uncertainty being the spread of the trees' predicted probabilities;
- **the model version**;
- **a mode:** `backtest` (compared with what actually happened) or `forecast` (only for the day after the latest data).

Retrain with `POST /predictions/retrain` or the CLI.

## 11. Emergency facilities and routing

- **Candidates:** PostGIS returns the nearest hospitals, clinics or firehouses by straight-line distance.
- **Road routing:** with the optional OSRM server (OpenStreetMap NYC extract, car profile), candidates are re-ranked by free-flow road travel time. For example, Times Square → Mount Sinai West takes 3.5 min by road (1.9 km road vs 1.36 km straight-line).
- **Labelling:** straight-line and road values are always separate fields.
- **Edge cases:** unreachable destinations, points far from a road, and OSRM being down are all handled.
- **Capabilities:** quoted only from the source registers.

## 12. Ask GeoPulse

`POST /api/v1/ask` maps a question onto **9 approved analyses**:
- top areas by incidents;
- pollution exceedance;
- nearest hospitals;
- rainfall vs incidents;
- increasing areas;
- hotspots;
- incident counts over time;
- borough comparison;
- risk estimate.

How it works:
- **Slots are extracted and validated:** dates, limits, boroughs, neighbourhood names, severity, pollutant, threshold, incident ID and coordinates.
- **Relative dates** resolve against the latest data date (2023-12-31), and the answer states this.
- **Missing details** (a threshold, a location) trigger a clarification question.
- **Injection-like input** is refused.
- **No SQL is generated** from the text.
- **Optional LLM:** a Claude classifier (`ANTHROPIC_API_KEY`) may only choose an intent and slot values. The default is rule-based and needs no key.
- **Logging and limits:** every question is logged in `nlq_log`, and each client is limited to 30 questions per minute.

## 13. Tests

`python -m pytest` runs 141 host tests (1 skipped: Spark tests run in the container) covering:
- validation and ETL;
- spatial queries against the real PostGIS, including index usage and pagination determinism;
- API behaviour;
- streaming rules;
- statistics;
- no-leakage features;
- the natural-language parser and safety;
- routing fallbacks.

Spark-side tests run with `docker compose exec spark python3 -m pytest tests/test_spark_logic.py`.

## 14. Verified vs not verified, and limitations

**Verified on this machine:**
- Everything in sections 1–12, including real Spark, Kafka, Structured Streaming, PostGIS, MinIO and OSRM runs.

**Not verified:**
- A fresh-machine run of `scripts/city_pipeline.ps1` including ingestion. On this machine the script ran successfully with `-SkipIngest`, and ingestion was run on its own (the EPA server delivered about 33 KB/s, so the first download took about 75 minutes).
- The optional LLM classifier, since no API key was available.

**Limitations:**
- Air quality covers only 7 EPA hourly sites (5 PM2.5, 4 NO2). Correlations involving pollution therefore cover about 40 % of borough-days, and the API reports it.
- Weather is one grid point per borough.
- The traffic-speed feed has gaps (for example, no readings on 2023-06-01).
- The benchmark ran on a single machine.
- Risk scores are experimental.
- OSRM times are free-flow estimates without live traffic.
