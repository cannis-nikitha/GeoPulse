# GeoPulse Smart City: Staged Implementation Plan

Status: **staged, awaiting approval**. Drafted 2026-10-24. No code has been changed for this plan yet.

This plan extends the existing GeoPulse project (CPCB air quality, Spark, Kafka, Structured Streaming, HBase,
Streamlit) into a smart-city incident analytics backend. Per the brief, the focus is backend, pipelines and APIs; the UI
will not be restyled.

---

## Part A: How the brief fits the existing project

| Brief area | Already in GeoPulse | Gap to close |
|---|---|---|
| Ingestion (CSV/JSON, tracking, idempotency) | ETL for five CPCB CSVs; run history | Generic connector framework (CSV, JSON, HTTP API); dataset registry with checksums so re-imports are skipped; batch tracking |
| ETL + quality | `src/etl/cleaner.py` (validation, dedupe, provenance), quality reports | Schema registry for new datasets (incidents, congestion, weather, facilities); explicit **valid / rejected / needs-review** split; rejected-record store; job rerun; incremental loads |
| Spatial database | None (map uses GeoNames points + Haversine in Python) | **PostgreSQL 16 + PostGIS 3.4**: schema, GiST indexes, bbox, radius, polygon, k-nearest and spatial-join queries |
| Analytics APIs | None (Streamlit reads files directly) | **FastAPI** with Pydantic models, pagination, CSV export and OpenAPI docs |
| Spark batch | Real Spark 3.5.6 RDD, SQL and ML in Docker | New jobs (incident aggregation, hotspots, historical stats) over the data lake; job-metadata store; submit/result API |
| Benchmarking | None | Baseline vs distributed timings at several sizes and partition counts; speedup and efficiency; stored results + API |
| Data lake | Local Parquet in `data/processed` | **MinIO** (S3-compatible) with raw, clean and curated zones; dataset versions; Spark `s3a://` integration |
| Streaming + alerts | Kafka → Structured Streaming → windows → HBase | Multi-topic simulator (incidents, pollution, weather); configurable alert rules (thresholds, incident surge, severe incident, stale sensor); alert dedupe; alert history in PostGIS; APIs |
| Correlation, trends, prediction | Next-day AQI model | Area/time joins, Pearson/Spearman with sample-size checks; trend APIs and materialised views; grid-cell hotspot risk model with chronological backtest |
| Emergency facilities | None | PostGIS nearest hospitals; optional OSRM road-network travel time, clearly separated from straight-line distance |
| Ask GeoPulse (natural language) | None | Rule-based intent and slot parser mapped to approved, parameterised query functions; optional LLM classifier that can only choose among those functions |
| Reliability | Health checks, logs | API health for each dependency, timeouts, connection pooling, consistent error model, tests |

**Reused rather than duplicated:**
- `src/etl/cleaner.py`: its validation, coercion, dedupe and provenance logic becomes the shared engine, driven by a per-dataset schema registry.
- `src/config.py`, `src/ops/health.py` and `src/ops/jobs.py`.
- The Spark runtime image, `docker-compose.yml` and the event-schema pattern.
- The existing CPCB air-quality pipeline stays intact and is integrated as one data source.

---

## Part B: Decisions needed before implementation

### Decision 1: Which city provides the incident data (most important)

The brief needs traffic incidents, congestion, weather, air quality, hospitals and boundaries **for the same place and
period**. The workspace only has Indian air-quality data. Incidents, congestion and weather data do not exist here.

| Option | Incidents | Congestion | Weather | Air quality | Facilities and boundaries | Honesty of correlations and model |
|---|---|---|---|---|---|---|
| **A. New York City (recommended)** | **Real**: NYC Open Data Motor Vehicle Collisions (~2.2 M rows with coordinates, time and injury/fatality severity) | **Real**: NYC DOT traffic speeds (sensor links) | **Real**: Open-Meteo historical archive (hourly, free, no key) | **Real**: US EPA AQS hourly PM2.5/O3/NO2 bulk files (free) | **Real**: OpenStreetMap hospitals (Overpass API); NYC borough and neighbourhood polygons | All real, so findings are genuine |
| B. Delhi / India | **Simulated** (no open geocoded crash data) | **Simulated** | Real (Open-Meteo) | Real (existing CPCB) | Real (OSM, GeoNames) | Correlations and model would only recover whatever the simulator encoded, which is not meaningful |
| C. Hybrid | NYC for incidents (A) | NYC | NYC | NYC + keep CPCB as a separate module | NYC + India | Same as A; CPCB stays a separate air-quality module |

**Recommendation: A, structured as C.** Build the smart-city backend on real NYC data. Keep the CPCB air-quality pipeline as an
independent, already-verified module. The sample-data generator is still built, but it is used only for tests and the
streaming simulator, and every generated record is labelled `data_origin = "SIMULATED"`.

*Download size for A: collisions ≈ 450 MB CSV (can be limited to 2019–2023), traffic speeds sampled to a few hundred MB,
EPA hourly files ≈ 50–100 MB per pollutant per year (filtered to NYC counties), plus small OSM and boundary extracts.*

### Decision 2: Python version

The brief prefers 3.12 "unless a tested project requirement dictates otherwise". The project is tested on **Python 3.11.9**
with every dependency installed and working (Spark runs in Docker with its own Python).
**Recommendation: stay on 3.11 inside a new `.venv`**, and document that 3.12 should also work. Re-testing everything
on 3.12 is optional extra work.

### Decision 3: Optional components

| Component | Recommendation | Reason |
|---|---|---|
| MongoDB | **Skip** | No source in plan A is genuinely variable-format; JSONB columns in PostgreSQL cover raw event payloads. The brief says not to add databases for show. |
| OSRM routing | **Optional compose profile**, Manhattan or NYC road graph only | Real travel times, but needs a ~1 GB preprocessing step and about 2 GB RAM. Without it, the API returns straight-line distance clearly labelled as such. |
| LLM for Ask GeoPulse | **Rule-based by default**; optional Claude classifier behind `ANTHROPIC_API_KEY` | The brief requires working without an external model. The LLM may only pick an approved function and fill validated slots; it never writes SQL. |
| Existing HBase | **Keep** for the CPCB streaming path; the new alerts go to PostGIS | HBase is already verified; alerts need relational and spatial queries. |

### Decision 4: Resource limits (15 GB RAM machine)

Running Kafka, HBase, Spark, PostGIS, MinIO and OSRM together will not fit comfortably. Docker Compose will use
**profiles**:

| Profile | Services |
|---|---|
| `core` | PostGIS, MinIO |
| `stream` | Kafka |
| `spark` | Spark runtime |
| `cluster` | Spark master + 2 workers, for benchmarks |
| `legacy` | HBase |
| `routing` | OSRM |

Basic ETL needs no services at all, which the brief requires.

---

## Part C: Staged implementation (execution order, each stage tested and committed)

### Stage 0: Foundations
- [ ] Create `.venv`; add FastAPI, uvicorn, SQLAlchemy 2, psycopg 3, GeoAlchemy2, boto3/s3fs, scipy and httpx to `requirements.txt` (pinned and tested).
- [ ] Extend `src/config.py` with database, MinIO, Kafka topic, alert threshold and routing settings; update `.env.example` (no secrets).
- [ ] Docker Compose profiles; `postgis/postgis:16-3.4` and `minio/minio` services with healthchecks and named volumes.
- [ ] Commit.

### Stage 1: Ingestion framework
- [ ] `src/ingestion/`:
  - connectors: CSV, JSON and NDJSON, HTTP with paging, timeout and retry;
  - a dataset registry (YAML) declaring the source, URL, licence, schema, units and `data_origin` REAL or SIMULATED.
- [ ] Downloaders for the plan-A sources (collisions, traffic speeds, Open-Meteo, EPA AQS, OSM hospitals via Overpass, boundaries). Each records the source, licence and retrieval time. When a source is unavailable, the run records it and continues.
- [ ] Idempotency: a SHA-256 of each raw file plus the source version; re-imports are skipped unless `--force`. An `ingestion_batches` table tracks counts and status.
- [ ] Sample-data generator (seeded) for tests and the simulator; its output is always tagged SIMULATED.
- [ ] Tests, then commit.

### Stage 2: ETL and data quality (built on `cleaner.py`)
- [ ] Generalise `cleaner.py` behind a schema registry. The existing CPCB behaviour stays the same and its tests stay green.
- [ ] New checks:
  - coordinates (WGS-84, inside the city's bounding polygon, (0,0) sentinel);
  - unit normalisation (°F→°C, mph→km/h, ppb↔µg/m³ only where the conversion is defined);
  - identifier and required-field checks.
- [ ] Three-way split into **accepted / rejected (with reason) / needs_review** (for example coordinates just outside the boundary, or extreme values within physical limits).
- [ ] Transformation log per job; lake zones `raw/`, `clean/`, `rejected/`, `curated/`; incremental loads by source watermark; rerun of failed jobs.
- [ ] `etl_jobs`, `etl_job_steps` and `rejected_records` tables; tests; commit.

### Stage 3: PostGIS spatial database
- [ ] `db/migrations/` SQL: `areas` (boroughs and neighbourhoods, MultiPolygon, EPSG:4326), `incidents`, `road_segments` and `congestion_obs`, `weather_obs`, `aq_stations` and `aq_obs`, `facilities`, `alerts`, plus job tables. Geography or geometry columns with GiST indexes and B-tree indexes on time.
- [ ] Bulk loader (COPY) from the clean lake zone; validation with `ST_IsValid` and SRID checks.
- [ ] Query library (all parameterised): bounding box, radius (`ST_DWithin` on geography), polygon (`ST_Within`), k-nearest (`<->` operator), per-area counts (spatial join), hotspot grid (`ST_SnapToGrid` or H3-style cells), and pollution concentration.
- [ ] `EXPLAIN ANALYZE` evidence that the spatial indexes are used. Tests run against a real PostGIS test database; commit.

### Stage 4: FastAPI analytics backend
- [ ] `src/api/` with routers: `health`, `ingestion`, `etl`, `incidents`, `pollution`, `weather`, `facilities`, `areas`, `analytics`, `trends`, `spark`, `benchmarks`, `streaming`, `alerts`, `predictions`, `ask`.
- [ ] Pydantic request and response models, a consistent error envelope, pagination (limit/offset with caps), CSV export, a statement timeout, and connection pooling.
- [ ] OpenAPI docs at `/docs`; API tests with httpx; commit.

### Stage 5: Data lake on MinIO and Spark jobs
- [ ] MinIO buckets per zone, with versioned dataset paths (`curated/incidents/v=YYYYMMDD/…`) and a manifest with row counts and checksums.
- [ ] Spark `s3a` configuration (hadoop-aws jar baked into the image).
- [ ] Jobs: incident aggregation by area, type and time; hotspot grid; pollution exceedance; historical statistics; skew handling (salting demo).
- [ ] Each job takes configurable sizes and partitions; empty-input and failure handling; a `spark_jobs` metadata table; submit and result APIs (async, polled).
- [ ] Documented multi-worker path: `cluster` profile with a Spark master and 2 workers. Commit.

### Stage 6: Benchmarks
- [ ] Tasks: aggregation, grid hotspot and an area-time join, at dataset sizes of about 0.25 M, 1 M and the full 2 M+ rows (larger only if the collision data supports it, never by inventing rows; if needed, replicate rows with an explicit `replica_id`, documented as replication).
- [ ] Configurations: a pandas single-process baseline; Spark `local[1]` as the single-worker baseline; `local[2/4/8]`; and the standalone cluster with 2 workers.
- [ ] Record wall time, throughput, partitions and worker count; speedup = T<sub>baseline</sub> / T<sub>distributed</sub>; efficiency = speedup / workers.
- [ ] Results go in a table and an API with the methodology. The write-up states plainly that all workers share one 12-core machine. Commit.

### Stage 7: Streaming and alerts
- [ ] Simulator for incident, pollution and weather topics (configurable rate, late-event and duplicate injection, sensor dropout), labelled SIMULATED. An optional replay mode uses real historical NYC records.
- [ ] Structured Streaming consumer:
  - per-topic schemas, validation, watermark and dedupe (reusing the patterns already proven);
  - configurable windows;
  - alert rules from a YAML config: AQ threshold, incident surge per area and window (z-score against history), severe incident, and stale sensor (no update for N minutes, via `flatMapGroupsWithState` or a periodic check).
- [ ] Alert dedupe key (rule, area, window); events and alerts written to PostGIS; checkpoints; status heartbeat; APIs for recent events, alert history and job status. Commit.

### Stage 8: Correlation, trends and prediction
- [ ] Correlation: area × hour/day joins; Pearson and Spearman with n, p-value and confidence interval; minimum-sample and coverage checks; an "association, not causation" note in every response; a multi-condition overlap score.
- [ ] Trends: day, week and month aggregates via materialised views; period comparison with a valid-baseline check for % change; rankings; recurring-pattern detection (hour × weekday profile); coverage and observation counts; missing kept separate from zero.
- [ ] Hotspot risk model:
  - unit: grid cells (about 1 km) × 1 day;
  - target: whether the cell's incidents exceed its own 90th-percentile day in the next window;
  - features: lagged counts, rolling means, hour and weekday, rainfall and temperature, congestion;
  - baselines: historical-rate and last-week;
  - models: RandomForest and gradient boosting; chronological backtest;
  - metrics: ROC-AUC, PR-AUC, Brier score and precision@k against the baselines;
  - uncertainty: tree-ensemble spread or bootstrap intervals.
- [ ] Model registry (version, configuration, features, metrics); risk API labelled **experimental risk estimate**; a retraining command. Commit.

### Stage 9: Emergency facilities and routing
- [ ] Nearby facilities (PostGIS kNN and radius, with filters). Optional OSRM `table` and `route` calls for travel time, with timeouts and unreachable handling. The response always carries `straight_line_km` and, when available, `road_travel_min` from OSRM, labelled separately.
- [ ] Facility capabilities (beds, emergency department) are shown only when OSM tags state them, and are labelled "per OSM tag".
- [ ] Commit.

### Stage 10: Ask GeoPulse (natural language)
- [ ] Intent catalogue (top areas by incidents, pollution exceedances, nearest hospitals, rainfall vs incidents, increasing trends, …). Each intent maps to one approved function with typed, validated slots: area, date range, category, threshold, limit.
- [ ] Rule-based parser (patterns plus a date-expression resolver, for example "last month", relative to the latest data date, stated in the response).
- [ ] Clarification responses when a required slot is missing or the question is ambiguous.
- [ ] Optional LLM mode that only selects an intent and fills slots, with an allow-list, a prompt-injection guard, and length, rate and time limits.
- [ ] Response contains: the interpretation, filters, data, a summary generated from the executed results, visualisation hints, sources and period. Every query is logged. Commit.

### Stage 11: Reliability, docs and final verification
- [ ] Health endpoints per dependency; structured logging (JSON) for ETL, Spark, streaming and API timings; resource limits.
- [ ] Tests across validation, ETL, spatial queries (PostGIS), analytics, API, NL parser and alert rules. Run them all.
- [ ] README section, architecture and data-flow diagrams (Mermaid + SVG), Windows/VS Code setup, venv steps, the start command for every component, and a verify-dependencies script.
- [ ] Update the technical-reference PDF generator to include the new algorithms.
- [ ] Final summary: files, technologies, features, commands, test results, and anything incomplete. Commit; push only when asked.

---

## Part D: Honest scope and effort

- **Rough effort: 10–14 hours of focused implementation.** Data downloads and the OSRM preprocessing add wall-clock time.
- **Not claimable even after completion:**
  - Spark benchmarks are measured on one physical machine;
  - risk outputs are experimental, backtested estimates;
  - streaming data is simulated or replayed, not live;
  - routing exists only when OSRM is built.
- **Risks:**
  - Overpass and EPA endpoints can rate-limit, so downloads are cached and retried.
  - Memory pressure, mitigated by the compose profiles.
  - Collision coordinates are sometimes missing or (0,0); those records go to rejected or review, never into guessed locations.
