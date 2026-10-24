"""
Build docs/GeoPulse_Technical_Reference.pdf - algorithms, scripts and full source listings.

Usage:  python docs/pdf/build_reference_pdf.py
Requires: pygments, playwright (uses the installed Google Chrome via channel="chrome").
"""

from __future__ import annotations

import json
import subprocess
from datetime import date
from html import escape
from pathlib import Path

from pygments import highlight
from pygments.formatters import HtmlFormatter
from pygments.lexers import get_lexer_for_filename, TextLexer
from pygments.style import Style
from pygments.token import Comment, Keyword, Name, Number, Operator, String, Generic

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "docs" / "GeoPulse_Technical_Reference.pdf"
HTML_OUT = ROOT / "docs" / "pdf" / "reference.html"


class GeoStyle(Style):
    background_color = "#F6F8FB"
    styles = {
        Comment: "italic #6B7A90", Keyword: "bold #1D4ED8", Keyword.Constant: "#1D4ED8",
        Name.Function: "#0F766E", Name.Class: "bold #0F766E", Name.Decorator: "#7C3AED",
        Name.Builtin: "#7C3AED", String: "#B45309", String.Doc: "italic #6B7A90", Number: "#C2410C",
        Operator: "#334155", Generic.Heading: "bold #0B1120",
    }


def rd(rel: str) -> dict:
    p = ROOT / rel
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


ml = rd("outputs/reports/spark_ml_metrics.json")
etl = rd("outputs/reports/etl_quality_summary.json")
cons = rd("outputs/streaming/consumer_status.json")
hb = rd("outputs/reports/hbase_verification.json")
pt = rd("outputs/reports/pytest_summary.json")
pts = rd("outputs/reports/pytest_spark_summary.json")

# ------------------------------------------------------------------ algorithm catalogue
ALGOS = [
    ("A1", "Full chunked dataset profiling", "src/etl/inspect_dataset.py · inspect_file()",
     "Profiles each raw CSV completely (including the 210 MB station_hour.csv) with bounded memory, producing exact "
     "row counts, schema, missing values per column, duplicate natural keys, entity counts and time coverage.",
     ["Stream the CSV in chunks of 250,000 rows (pandas chunksize) with UTF-8-BOM handling.",
      "Per chunk: add null counts per column; update numeric min/max; update the set of entity IDs; update min/max timestamp strings (ISO strings sort chronologically).",
      "Hash the natural-key columns of every row with pandas' 64-bit row hash and keep only the hash array (8 bytes/row).",
      "After the last chunk: duplicates = total hashes − unique hashes.",
      "Classify the file status as MISSING / EMPTY (0 bytes or header only) / FAILED (parse error) / OK and write JSON + Markdown reports."],
     "dup_keys = N − |unique(h(key<sub>i</sub>))|", "O(N) time, O(N·8 bytes + entities) memory",
     "Distinguishes a missing file, an empty file and a failed parse instead of reporting all of them as errors."),
    ("A2", "Observation cleaning and validation", "src/etl/cleaner.py · clean_observations()",
     "Turns a raw observation frame into a validated, typed, provenance-tagged frame without inventing any values.",
     ["Strip column names (incl. BOM); fail with SchemaError if the entity or time key column is missing.",
      "Attach provenance: source_file and the exact 1-based source_line.",
      "Parse timestamps with an explicit format (%Y-%m-%d or %Y-%m-%d %H:%M:%S); keep them as Indian Standard Time; drop and count rows with empty IDs or unparseable times.",
      "Coerce measurement columns to float; count non-empty cells that were not numeric.",
      "Apply physical plausibility limits per pollutant; out-of-range values become NULL and are counted (never zero-filled, never imputed).",
      "Remove duplicates on the natural key (keep the last occurrence in file order).",
      "Derive the CPCB category (A4) and flag AQI values above the 500 scale ceiling; add Date/Hour/Year/Month."],
     "value' = value if lo ≤ value ≤ hi else NULL", "O(N)",
     "Missing values are left missing: imputation happens only inside the ML pipeline, fitted on training data."),
    ("A3", "Two-pass global deduplication for large files", "src/etl/pipeline.py · duplicate_mask(), run_chunked()",
     "Removes duplicate (entity, timestamp) rows across a file that does not fit comfortably in memory.",
     ["Pass 1: read only the two key columns in chunks, strip whitespace, compute a 64-bit hash per row, concatenate.",
      "Mark every hash occurrence except the last as a duplicate → a boolean mask aligned with file rows.",
      "Pass 2: read full chunks again; drop rows whose global position is masked; clean the rest with A2 (dedupe disabled).",
      "Write each cleaned chunk immediately (station_hour: one Parquet part per year partition per chunk)."],
     "drop<sub>i</sub> = ∃ j > i : h(key<sub>j</sub>) = h(key<sub>i</sub>)", "O(N) time, 8 bytes/row extra memory",
     "Keeps exact source line numbers per row across chunks."),
    ("A4", "CPCB AQI category classification", "src/etl/schema.py · classify_aqi()",
     "Maps a numeric AQI to the CPCB National AQI category with continuous, gap-free bounds.",
     ["Return None for missing, non-numeric or negative values.",
      "Walk the ordered upper bounds 50, 100, 200, 300, 400, ∞ and return the first category whose bound ≥ AQI.",
      "Audit: where the source AQI_Bucket exists, count disagreements with the derived category (0 found in the dataset)."],
     "Good ≤ 50 < Satisfactory ≤ 100 < Moderate ≤ 200 < Poor ≤ 300 < Very Poor ≤ 400 < Severe", "O(1)",
     "Fixes the original bug where 50.5, 100.4 or 200.7 fell into gaps and were labelled 'Severe'."),
    ("A5", "Data-quality metrics", "src/etl/pipeline.py · _quality(); src/etl/cleaner.py · completeness()",
     "Quantifies data quality with explicit, reproducible formulas shown in the dashboard tooltips.",
     ["Core completeness over the 7 core fields PM2.5, PM10, NO2, SO2, CO, O3, AQI after validation.",
      "Uniqueness from the number of duplicates removed.",
      "Retention from output vs input rows; AQI coverage = share of rows with valid AQI."],
     "completeness = Σ notnull(cells) / (rows × 7) ; uniqueness = 1 − dups / rows<sub>in</sub> ; retained = rows<sub>out</sub> / rows<sub>in</sub>",
     "O(N)", "Last run: city_day 83.6 %, station_hour 73.3 % core completeness."),
    ("A6", "GeoNames city reference-point matching", "src/spatial/build_city_reference.py · match_city()",
     "Finds a cited coordinate for each CPCB city without guessing.",
     ["Download the GeoNames India extract (CC BY 4.0) and admin-1 names; keep populated places (feature class P).",
      "Restrict candidates to the city's state taken from stations.csv (with documented historical state aliases).",
      "Tier 1: exact name or ASCII-name match. Tier 2 (only if tier 1 is empty): alternate-name match, flagged.",
      "Pick the most populous candidate; record geonameid, matched name and method.",
      "Apply a manual-review rejection list; rejected cities are reported as unmapped (Jorapokhar)."],
     "best = argmax<sub>population</sub>{ g ∈ GeoNames<sub>IN,P</sub> : state(g)=state(c) ∧ name(g)=c }", "O(C·G)",
     "These points locate cities, not monitoring stations, and the UI says so."),
    ("A7", "Coordinate validation", "src/spatial/haversine.py · validate_coordinate_frame()",
     "Accepts only plausible, unique coordinates (also for the optional station_coordinates.csv import).",
     ["Coerce latitude/longitude to numbers; reject non-finite values and values outside the WGS-84 domain.",
      "Reject points outside the India bounding box (6.0–37.6 °N, 68.0–97.6 °E).",
      "Reject IDs that appear more than once; join station coordinates to stations.csv on StationId only."],
     "valid ⇔ −90 ≤ φ ≤ 90 ∧ −180 ≤ λ ≤ 180 ∧ (φ, λ) ∈ India-bbox ∧ id unique", "O(N)", ""),
    ("A8", "Haversine distance and k-nearest lookup", "src/spatial/haversine.py · haversine_distance(), haversine_vector(), nearest()",
     "Great-circle distance on a spherical Earth, vectorised with NumPy for nearest-city queries.",
     ["Convert degrees to radians.",
      "a = sin²(Δφ/2) + cos φ₁ · cos φ₂ · sin²(Δλ/2)",
      "d = 2R · asin(√min(1, a)) with R = 6,371.0088 km (IUGG mean radius).",
      "nearest(): compute d to all reference points and return the k smallest."],
     "d = 2R·asin(√(sin²(Δφ/2) + cos φ₁ cos φ₂ sin²(Δλ/2)))", "O(n) per query (O(n log k) selection)",
     "Verified: Delhi–Mumbai ≈ 1,153 km; equator–pole = πR/2."),
    ("A9", "Spark RDD map-reduce aggregation", "src/spark/spark_rdd_demo.py · main()",
     "Computes per-city mean PM2.5 and 'Poor-or-worse' days with core RDD primitives on real Apache Spark 3.5.6.",
     ["sc.textFile(csv, 4 partitions); first() to read the header; filter the header line out.",
      "mapPartitions(csv.reader) → map to record dicts; cache().",
      "filter(PM2.5 not null) → map to (city, (pm25, 1)) → reduceByKey((s1+s2, n1+n2)) → mapValues(s/n) → sortBy(mean, desc).",
      "filter(category ∈ {Poor, Very Poor, Severe}) → map (city, 1) → reduceByKey(+); leftOuterJoin with AQI-day counts.",
      "Actions: count, take(5), collect() (26 rows only). Record the RDD lineage (toDebugString)."],
     "mean<sub>c</sub> = Σ pm25 / Σ 1 (combined map-side by reduceByKey)", "O(N / partitions) per task",
     "Result: Patna 123.5, Delhi 117.2, Gurugram 117.1 µg/m³."),
    ("A10", "Spark SQL analytics", "src/spark/spark_sql_demo.py · QUERIES",
     "Declarative analytics over temp views of the cleaned Parquet, including the 2.59 M-row station_hour table.",
     ["Read Parquet (partition discovery year=*), printSchema, createOrReplaceTempView.",
      "City summary: COUNT, AVG/MIN/MAX AQI, pollutant means, share of days with AQI > 200.",
      "Monthly series: GROUP BY City, date_trunc('MONTH', Date).",
      "Pollutant statistics: unpivot with stack(7, …) then COUNT, AVG, STDDEV, percentile_approx p50/p95, MAX.",
      "Diurnal profile: GROUP BY Hour over all station_hour rows.",
      "Persist small results as CSV and the monthly series as Spark-written Parquet."],
     "p95 = percentile_approx(value, 0.95)", "Distributed shuffle aggregation", ""),
    ("A11", "Spark ML next-day AQI forecasting", "src/spark/spark_ml_demo.py · build_features(), main()",
     "Supervised regression for AQI(t+1) with leakage-safe features and a chronological evaluation.",
     ["Target via self-join on Date = d + 1 day (calendar-exact; a missing next day ⇒ no training row).",
      "Lags AQI(t−1), AQI(t−2), AQI(t−7) via self-joins on date_add(d, k) — never row shifts across gaps.",
      "Trailing mean over the range window [t−6 days, t] (past and present only); month, day-of-week, pollutants at t.",
      "Chronological split: train t < 2019-01-01, test t ≥ 2019-01-01.",
      "Pipeline: Imputer(median, fitted on train only) → StringIndexer + OneHotEncoder(City) → VectorAssembler → model.",
      "Models: persistence baseline ŷ = AQI(t); LinearRegression (L2, λ = 0.1); RandomForest (120 trees, depth 10); GBT (80 iters, depth 5).",
      "Evaluate MAE, RMSE, R²; select by lowest MAE; save metrics, per-city errors, importances, predictions."],
     "MAE = Σ|y−ŷ|/n ; RMSE = √(Σ(y−ŷ)²/n) ; R² = 1 − Σ(y−ŷ)²/Σ(y−ȳ)²", "Distributed training",
     "Result: RandomForest MAE {rf} vs persistence {base} ({gain} % lower); LinearRegression best RMSE {lr_rmse}."),
    ("A12", "Streaming event schema and validation", "src/streaming/event_schema.py · build_event(), validate_event()",
     "Defines one versioned JSON event per hourly observation and the rules every event must satisfy.",
     ["Event = schema_version, event_id (granularity:entity:yyyymmddHH), data_mode=HISTORICAL_REPLAY, source_type, entity_id, observed_at (ISO with +05:30), 13 measurements (NaN → null), category, source file/line.",
      "Validation: required fields present; schema version and data mode match; observed_at parses AND carries an offset; each measurement numeric and inside its range; at least one measurement; known category.",
      "Replay stamp adds replay_seq and replayed_at_utc without touching observed_at."],
     "valid ⇔ all rules hold; first failing rule is the rejection reason", "O(fields)", ""),
    ("A13", "Kafka historical replay producer", "src/streaming/kafka_producer.py · Producer.run()",
     "Publishes historical observations to Kafka in event-time order at a controlled rate.",
     ["Load cleaned city_hour Parquet (optional city / date filters); sort by (Datetime, City).",
      "Ensure the topic exists (3 partitions); fail loudly if the broker is unreachable (no file fallback).",
      "For each valid event: key = entity_id (per-city ordering within a partition), value = JSON, acks=all; delivery callbacks count acked/failed.",
      "Optionally inject a clearly-marked malformed message every N events to exercise the consumer's invalid sink.",
      "Heartbeat JSON every second (sent, acked, failed, rate, last observation); poll a stop-flag file for graceful stop; flush on exit."],
     "rate ≈ 1 / interval events/s", "O(N)", ""),
    ("A14", "Structured Streaming validation (Spark)", "src/streaming/spark_streaming_consumer.py · parse_and_validate()",
     "Re-validates every Kafka message inside Spark and routes invalid ones to their own sink with a reason.",
     ["Cast Kafka value to string; from_json with an explicit StructType (PERMISSIVE mode).",
      "event_time = to_timestamp(observed_at) (offset-aware).",
      "reject_reason = first matching CASE branch: unparseable JSON, schema version, data mode, missing entity, source type, invalid time, out-of-range measurement, no measurements, unknown category.",
      "NULL-safe comparisons: coalesce(cond, TRUE) so a missing field cannot pass as valid.",
      "foreachBatch: valid → Parquet + HBase; invalid → JSON sink; per-reason counters."],
     "reject_reason = CASE WHEN … END (NULL ⇒ valid)", "Per micro-batch", ""),
    ("A15", "Event-time windowing with watermark and dedupe", "src/streaming/spark_streaming_consumer.py · window_aggregates(), main()",
     "1-hour tumbling windows per entity on observation time, robust to late and repeated events.",
     ["withWatermark(event_time, 2 hours): state for older windows is finalised and dropped.",
      "dropDuplicatesWithinWatermark(event_id): an event re-sent by a second replay is counted once.",
      "window(event_time, 1 hour, 1 hour, startTime = 30 minutes): Spark aligns windows to UTC epoch; the offset is derived from +05:30 so windows match IST clock hours.",
      "Aggregate count, avg/max AQI, avg/max PM2.5, avg NO2; append-mode output to Parquet and HBase; checkpointed."],
     "window_start = floor((t − offset)/1h)·1h + offset, offset = (UTC offset mod 60 min)", "State bounded by watermark",
     "Verified: 1,764 windows, all starting at :00 IST, max 1 event per city-hour window."),
    ("A16", "HBase reverse-timestamp row-key design", "src/storage/hbase_schema.py · row_key(); hbase_adapter.py",
     "Wide-column layout that returns the newest rows first for one city or station with a prefix scan.",
     ["Row key = SOURCE#ENTITY#REVERSE_TS with SOURCE ∈ {CITY, STATION} and ENTITY upper-cased.",
      "REVERSE_TS = 9,999,999,999,999 − epoch_ms (timezone-aware; naive timestamps rejected), zero-padded to 13 digits.",
      "Column families m (measurements / window metrics, sparse) and meta (provenance and quality).",
      "Prefix scan on SOURCE#ENTITY# returns rows in ascending key order = newest first.",
      "Batch puts; on Thrift failure, reconnect and retry once."],
     "key(t₂) < key(t₁) ⇔ t₂ > t₁", "Scan O(k) for k rows", "Verified with put → get → scan (status SUCCESS)."),
    ("A17", "Health-check state model", "src/ops/health.py, src/ops/matrix.py",
     "Turns real operations into the six states shown across the dashboard.",
     ["Each check performs a real operation: file stat, Kafka metadata + offsets, Thrift tables(), docker inspect, artifact parse.",
      "Heartbeat checks: running ⇔ PID alive ∧ heartbeat age < 45 s; otherwise verified if the last run processed data, else configured.",
      "Component states for the architecture diagram and the requirement matrix are derived from these checks and recorded run reports."],
     "verified ≻ running ≻ configured ≻ unavailable / missing / failed", "O(checks)",
     "A package being installed never counts as healthy."),
    ("A18", "Process control (start/stop)", "src/ops/jobs.py, src/ops/stream_control.py",
     "Lets dashboard buttons start and stop real processes safely.",
     ["start_process: Popen detached (stdin=DEVNULL, log file), record PID/command/log in outputs/runtime/<name>.json.",
      "pid_alive on Windows: OpenProcess + GetExitCodeProcess == STILL_ACTIVE (never signals the process).",
      "stop_process: write a stop-flag file the worker polls (graceful), wait up to the grace period, then pkill inside the container and taskkill as fallback.",
      "Spark batch jobs: docker compose exec -T spark spark-submit … with captured logs and exit codes."],
     "graceful stop ≤ grace period, else forced", "O(1)", ""),
]

if ml:
    m = ml["models"]
    ALGOS[10] = ALGOS[10][:7] + (ALGOS[10][7].format(
        rf=m["RandomForest"]["mae"], base=m["Persistence baseline"]["mae"],
        gain=ml["mae_improvement_vs_baseline_pct"], lr_rmse=m["LinearRegression"]["rmse"]),)

CITY_ALGOS = [
    ("S1", "Idempotent multi-source ingestion", "src/ingestion/run.py, connectors.py",
     "Fetches every registered NYC source into the raw lake zone exactly once per content version.",
     ["Read the dataset registry (config/datasets.yaml): connector, parameters, licence, data_origin REAL or SIMULATED.",
      "Split each source into partitions (year or month windows, borough grid points, EPA parameter-years).",
      "Skip a partition when its file exists and its SHA-256 equals the manifest entry (unless --force).",
      "Fetch with httpx: timeouts, exponential back-off on 429/5xx; SoQL paging; EPA zips streamed and filtered to NYC counties.",
      "Record rows, bytes, SHA-256, request and status per partition; record the batch (JSONL + PostGIS)."],
     "skip(p) &#8660; status(p)=COMPLETE &#8743; sha256(file<sub>p</sub>) = manifest<sub>p</sub>", "O(partitions) requests",
     "Unavailable sources mark partitions FAILED; the run continues with the others."),
    ("S2", "Three-way ETL classification", "src/etl/city_transforms.py · classify()",
     "Routes every record to accepted, rejected or review with an explicit reason.",
     ["Standardise columns, coerce numerics and null implausible values with cleaner.py.",
      "Parse local NYC time with an explicit format and localise to UTC; DST-ambiguous or nonexistent times are flagged.",
      "Evaluate ordered rules (mask, status, reason); the first matching rule wins: rejected rules first, then review rules.",
      "Write accepted rows to clean/, others to rejected/ or review/ with the reason; keep provenance columns."],
     "status(r) = first matching rule, else accepted", "O(N x rules)",
     "Missing, (0,0), out-of-domain or out-of-city coordinates go to review, never to a guessed location."),
    ("S3", "Incremental ETL state", "src/etl/city_pipeline.py",
     "Reprocesses only raw partitions whose content changed and supports retrying failures.",
     ["Load data/lake/_etl_state.json (dataset, partition -> raw SHA-256, status, job).",
      "Skip a partition when its status is SUCCESS and the SHA-256 is unchanged; --retry-failed selects FAILED only.",
      "Run the transform, write the zones, update the state atomically after each partition, record job and steps."],
     "process(p) &#8660; force &#8744; sha(p) &#8800; state(p).sha &#8744; failed(p)", "O(changed partitions)", ""),
    ("S4", "Bulk spatial load with spatial joins", "src/db/load.py",
     "Moves clean Parquet into PostGIS idempotently and attaches neighbourhoods.",
     ["COPY each Parquet file (as CSV text) into a temporary staging table.",
      "INSERT ... SELECT with ST_MakePoint / ST_GeomFromGeoJSON / ST_GeomFromText and ON CONFLICT handling.",
      "Record (table, file, etl_job_id) in lake_loads so each file loads once per ETL version.",
      "Spatial join: UPDATE ... SET nta_id FROM areas WHERE ST_Within(point, polygon); derive missing boroughs from the NTA."],
     "nta(p) = a such that ST_Within(p, a.geom)", "O(N log M) with GiST", "579,757 of 580,546 crashes fall inside an NTA."),
    ("S5", "Spatial queries and grid hotspots", "src/analytics/spatial.py",
     "Bounding-box, radius, polygon, k-nearest and hotspot queries on PostGIS with bound parameters.",
     ["Radius: ST_DWithin(geom::geography, point::geography, r) on a geography expression index (metres).",
      "Polygon: ST_IsValid and an area cap, then ST_Within; k-nearest: ORDER BY geom::geography <-> point.",
      "Hotspots: transform to EPSG:32618, bin by floor(x/c), floor(y/c); z = (n - mean) / sd over non-empty cells.",
      "Deterministic paging with a unique tie-breaker - found by tests: many crashes share intersection coordinates."],
     "z<sub>cell</sub> = (n<sub>cell</sub> - &#956;) / &#963;", "index scans; KNN O(k log N)", ""),
    ("S6", "Data-lake versioning", "src/lake/s3.py",
     "Keeps every dataset version in MinIO without duplicate uploads.",
     ["Enable S3 bucket versioning; upload zone files with sha256 and etl_job_id object metadata.",
      "HEAD each key first and skip when the stored sha256 equals the local file's.",
      "Write a manifest per sync with keys, sizes, sha256 and S3 VersionIds; Spark writes curated/ through s3a://."],
     "upload &#8660; sha256(local) &#8800; sha256(remote metadata)", "O(files)", ""),
    ("S7", "Spark jobs with skew handling", "src/spark/city_jobs.py",
     "Distributed aggregation over the curated lake, with key salting for hot cells.",
     ["Export enriched incidents from PostGIS with a JDBC read partitioned by year.",
      "Hotspots: grid keys; with --salt s add a random salt in [0, s), aggregate by (key, salt), then by key.",
      "Pollution: daily station means with the EPA 75 % completeness rule (>= 18 h) and exceedance counts.",
      "Record every run (master, workers, partitions, rows, duration, status) in spark_jobs."],
     "count(k) = &#931;<sub>s</sub> count(k, s)", "two shuffles when salted", ""),
    ("S8", "Benchmark methodology", "src/benchmark/",
     "Measures pandas vs Spark scaling honestly.",
     ["Identical tasks (aggregation, grid hotspot, area-time join); larger sizes only by replicating real rows.",
      "Cache inputs before timing; Spark actions use the noop sink; 3 repeats, median reported.",
      "Wait for all standalone executors to register before timing (an earlier run was mislabelled without this).",
      "speedup = T(local[1]) / T(config); efficiency = speedup / cores; findings generated from the numbers."],
     "S = T<sub>1</sub> / T<sub>p</sub>,  E = S / p", "", "All configurations ran on one physical machine."),
    ("S9", "Streaming validation, dedupe and alert rules", "src/streaming/city_consumer.py",
     "Turns Kafka events into stored events and deduplicated alerts.",
     ["from_json with an explicit schema; NULL-safe CASE rules give a reject reason (rejects are stored).",
      "Valid events stored with ON CONFLICT (event_id); surge query uses a 2 h watermark and dropDuplicatesWithinWatermark.",
      "Rules: hourly PM2.5/NO2 thresholds, severe incidents, NTA surge >= max(min, ceil(&#956;W + z&#963;&#8730;W)), stale sensors.",
      "Stale sensors use an event-time clock per data_mode - simulated time must not age real sensors (bug found in testing).",
      "alert_key = rule | entity | window or event, inserted ON CONFLICT DO NOTHING: no duplicates on replay or restart."],
     "threshold<sub>NTA</sub> = max(m, &#8968;&#956;W + z&#963;&#8730;W&#8969;)", "per micro-batch", ""),
    ("S10", "Correlation with coverage checks", "src/analytics/correlation.py",
     "Pearson/Spearman between borough-day metrics without overstating results.",
     ["Read pairs from the borough-day panel; drop pairs with a missing side and report coverage.",
      "Require n >= 30 and non-constant inputs, otherwise return no coefficient.",
      "Report r, p, a Fisher-z 95 % CI and strength; wet vs dry days by Mann-Whitney U.",
      "Attach a causation disclaimer and pooling warnings to every response."],
     "CI = tanh(atanh(r) &#177; 1.96 se), se = 1/&#8730;(n-3)", "O(n log n)", "Rainfall vs incidents: r = 0.015 (p = 0.15)."),
    ("S11", "Trend detection", "src/analytics/trends.py",
     "Finds areas with increasing incident activity and compares periods safely.",
     ["Monthly NTA series from mv_nta_month (complete grid, confirmed zeros).",
      "Kendall's tau of counts vs time (Mann-Kendall) and the Theil-Sen slope; keep tau > 0 with p < alpha.",
      "Report the expected number of false positives (tested x alpha / 2) alongside the hits.",
      "Period comparison per calendar day; % change only with >= 7 days per period and a non-zero baseline."],
     "slope = median((y<sub>j</sub> - y<sub>i</sub>) / (j - i))", "O(n&#178;) per short series", ""),
    ("S12", "Experimental risk model", "src/ml/hotspot_risk.py",
     "Ranks neighbourhoods by the chance of an unusually high-incident day.",
     ["Complete NTA x day grid; features from past days only (lags, rolling and expanding means).",
      "Target: incidents(D) > max(p90 of the previous 365 days, 1) - adaptive, avoids the drift of a fixed threshold.",
      "Chronological split: 2020-21 train, 2022 validation (selection by PR-AUC), 2023 test.",
      "RandomForest / HistGradientBoosting vs historical-rate and yesterday baselines (ROC-AUC, PR-AUC, Brier, precision@20).",
      "Uncertainty = standard deviation of the trees' probabilities; versioned registry."],
     "y<sub>D</sub> = 1[n<sub>D</sub> > max(Q<sub>0.9</sub>(n<sub>D-365..D-1</sub>), 1)]", "",
     "2023 PR-AUC 0.066 vs 0.058 baseline - a modest gain."),
    ("S13", "Facility routing", "src/facilities/routing.py",
     "Nearest hospitals by straight line, re-ranked by road travel time when OSRM is available.",
     ["PostGIS KNN candidates (type filter, radius) with great-circle distance.",
      "OSRM table service from the origin to all candidates (durations, distances, snapping distances).",
      "Rank by road time; unreachable candidates last; warn when the origin is far from a road.",
      "Without OSRM, rank by straight-line distance and say so; never infer capacity or services."],
     "rank = argsort(road duration), else argsort(distance)", "one OSRM request", ""),
    ("S14", "Ask GeoPulse query mapping", "src/nlq/engine.py, slots.py",
     "Answers everyday questions with approved analyses only.",
     ["Sanitise (length, control characters) and screen for injection patterns.",
      "Score intent patterns; ties or no match lead to clarification or 'unsupported' (an optional LLM may only pick an intent).",
      "Extract slots: dates relative to the latest data day, limits, places, severity, pollutant, threshold, ids, coordinates.",
      "Execute the mapped parameterised function; return interpretation, summary, data, visualisation, sources, period; log it."],
     "answer = f<sub>intent</sub>(validated slots)", "", "No SQL is ever produced from the question text."),
]

SCRIPTS = [
    ("run_etl.py", "python run_etl.py", "Inspect + clean all five CSVs; exit 0/1/2."),
    ("scripts/setup.ps1", ".\\scripts\\setup.ps1", "Install deps, build/start containers, ETL, Spark jobs, HBase check."),
    ("scripts/run_spark_jobs.ps1", ".\\scripts\\run_spark_jobs.ps1 [rdd|sql|ml]", "spark-submit jobs in the spark container."),
    ("scripts/start_streaming.ps1", ".\\scripts\\start_streaming.ps1 -Reset", "Start Structured Streaming consumer, then the Kafka replay."),
    ("scripts/stop_streaming.ps1", ".\\scripts\\stop_streaming.ps1", "Graceful stop of producer and consumer."),
    ("scripts/start_dashboard.ps1", ".\\scripts\\start_dashboard.ps1", "Streamlit dashboard on http://localhost:8501."),
    ("src/storage/hbase_verify.py", "python -m src.storage.hbase_verify", "Create tables, put/get/scan, record result."),
    ("src/spatial/build_city_reference.py", "python -m src.spatial.build_city_reference", "Rebuild GeoNames reference points."),
    ("src/ops/stream_control.py", "python -m src.ops.stream_control status", "CLI start/stop/status for streaming."),
    ("src/streaming/kafka_admin.py", "python -m src.streaming.kafka_admin", "Create the Kafka topic."),
    ("docker-compose.yml", "docker compose --profile core|spark|stream|cluster|routing|legacy up -d",
     "PostGIS, MinIO, Kafka, Spark (+ standalone cluster), OSRM, HBase - started by profile."),
    ("scripts/city_pipeline.ps1", ".\\scripts\\city_pipeline.ps1 [-WithSpark]", "Smart-city ingest, ETL, load, views, baselines, lake sync."),
    ("scripts/start_api.ps1", ".\\scripts\\start_api.ps1", "FastAPI on http://localhost:8000/docs."),
    ("scripts/verify.ps1", ".\\scripts\\verify.ps1", "Check packages, services and loaded data."),
    ("scripts/build_osrm.ps1", ".\\scripts\\build_osrm.ps1", "Optional: build the NYC road graph for OSRM."),
    ("src/benchmark/run.py", "python -m src.benchmark.run --cluster", "pandas vs Spark benchmark with report."),
    ("src/ml/hotspot_risk.py", "python -m src.ml.hotspot_risk train --activate", "Train and register the risk model."),
    ("tests/", "python -m pytest", "Host tests; Spark tests run in the container."),
]

# ------------------------------------------------------------------ source listing
files = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True).stdout.split()
code_files = [f for f in files if (f.endswith((".py", ".ps1", ".yml", ".toml")) or f.endswith("Dockerfile"))
              and (ROOT / f).read_text(encoding="utf-8", errors="replace").strip()]
order = ["run_etl.py", "src/", "app/", "scripts/", "docker", ".streamlit/", "tests/", "docs/"]
code_files.sort(key=lambda f: (next((i for i, o in enumerate(order) if f.startswith(o)), 99), f))

fmt = HtmlFormatter(style=GeoStyle, linenos="inline", cssclass="hl", wrapcode=True)


def listing(path: str) -> str:
    text = (ROOT / path).read_text(encoding="utf-8", errors="replace").expandtabs(4)
    try:
        lexer = get_lexer_for_filename(path) if not path.endswith("Dockerfile") else get_lexer_for_filename("Dockerfile")
    except Exception:
        lexer = TextLexer()
    n = len(text.splitlines())
    return (f'<section class="file"><div class="filehead"><span class="fname">{escape(path)}</span>'
            f'<span class="fmeta">{n} lines</span></div>{highlight(text, lexer, fmt)}</section>')


total_lines = sum(len((ROOT / f).read_text(encoding="utf-8", errors="replace").splitlines()) for f in code_files)

# ------------------------------------------------------------------ HTML
def algo_html(a) -> str:
    code, title, where, purpose, steps, formula, cx, note = a
    lis = "".join(f"<li>{s}</li>" for s in steps)
    return f"""
    <article class="algo">
      <div class="algo-h"><span class="tag">{code}</span><h3>{escape(title)}</h3></div>
      <div class="where">{escape(where)}</div>
      <p class="purpose">{escape(purpose)}</p>
      <div class="cols">
        <div><div class="lbl">Steps</div><ol>{lis}</ol></div>
        <div class="side">
          <div class="lbl">Formula / rule</div><div class="formula">{formula}</div>
          <div class="lbl">Complexity</div><div class="cx">{escape(cx)}</div>
          {f'<div class="lbl">Note</div><div class="note">{escape(note)}</div>' if note else ''}
        </div>
      </div>
    </article>"""


def model_rows() -> str:
    if not ml:
        return ""
    rows = "".join(f"<tr class='{'best' if k == ml['best_model'] else ''}'><td>{k}</td><td>{v['mae']:.2f}</td>"
                   f"<td>{v['rmse']:.2f}</td><td>{v['r2']:.3f}</td></tr>" for k, v in ml["models"].items())
    return f"<table class='t'><tr><th>Model (test {ml['test_period']['start']} → {ml['test_period']['end']})</th><th>MAE</th><th>RMSE</th><th>R²</th></tr>{rows}</table>"


steps_rows = "".join(
    f"<tr><td>{k}</td><td>{s['status']}</td><td>{s.get('input_rows', '—') if isinstance(s.get('input_rows'), str) else format(s.get('input_rows', 0) or 0, ',')}</td>"
    f"<td>{format(s.get('output_rows', s.get('events_written', 0)) or 0, ',')}</td><td>{s.get('duplicates_removed', '—')}</td></tr>"
    for k, s in etl.get("steps", {}).items())

toc = "".join(f"<li><span>{a[0]}</span>{escape(a[1])}</li>" for a in ALGOS + CITY_ALGOS)

css = f"""
@page {{ size: A4; margin: 20mm 17mm 18mm 17mm; }}
@page :first {{ margin: 0; }}
* {{ box-sizing: border-box; }}
body {{ font-family: 'Inter', 'Segoe UI', sans-serif; color: #1E293B; font-size: 9.6pt; line-height: 1.5; margin: 0; }}
h1, h2, h3 {{ color: #0B1120; letter-spacing: -0.01em; }}
.cover {{ height: 297mm; width: 210mm; background: #0B1120; color: #E6EDF7; position: relative; overflow: hidden;
  page-break-after: always; padding: 30mm 22mm; }}
.cover .grid {{ position:absolute; inset:0; background-image: linear-gradient(#16213A 1px, transparent 1px),
  linear-gradient(90deg, #16213A 1px, transparent 1px); background-size: 12mm 12mm; opacity: .55; }}
.cover .ring {{ position:absolute; right:-40mm; top:40mm; width:150mm; height:150mm; border-radius:50%;
  border: 1.2mm solid rgba(54,214,197,.18); }}
.cover .ring2 {{ position:absolute; right:-10mm; top:70mm; width:90mm; height:90mm; border-radius:50%;
  border: .8mm solid rgba(96,165,250,.25); }}
.cover .inner {{ position: relative; }}
.cover .eyebrow {{ color:#36D6C5; font-weight:600; letter-spacing:.22em; font-size:9pt; text-transform:uppercase; }}
.cover h1 {{ color:#fff; font-size:44pt; margin:6mm 0 2mm; letter-spacing:-.03em; font-weight:700; }}
.cover .sub {{ font-size:15pt; color:#B8C4D6; max-width:150mm; line-height:1.35; font-weight:400; }}
.cover .bar {{ width:28mm; height:1.4mm; background:#36D6C5; margin:12mm 0; border-radius:1mm; }}
.cover .doc {{ font-size:12pt; color:#fff; font-weight:600; }}
.cover .meta {{ position:absolute; left:22mm; right:22mm; bottom:24mm; display:grid; grid-template-columns: repeat(4, 1fr);
  gap:6mm; border-top:1px solid #263349; padding-top:7mm; }}
.cover .meta b {{ display:block; color:#8796AD; font-size:7.5pt; letter-spacing:.14em; text-transform:uppercase; font-weight:600; margin-bottom:1.5mm; }}
.cover .meta span {{ font-size:9.5pt; color:#E6EDF7; }}
.cover .stack {{ margin-top: 14mm; display:flex; flex-wrap:wrap; gap:2.5mm; max-width:160mm; }}
.cover .stack i {{ font-style:normal; border:1px solid #2A3A55; border-radius:20px; padding:1.5mm 4mm; font-size:8.5pt; color:#C8D3E3; }}
.chapter {{ page-break-before: always; }}
.kicker {{ color:#0F9488; font-weight:700; letter-spacing:.18em; font-size:8pt; text-transform:uppercase; }}
h2 {{ font-size:22pt; margin:2mm 0 4mm; padding-bottom:3mm; border-bottom: 2px solid #0B1120; }}
h2 small {{ display:block; font-size:10pt; color:#64748B; font-weight:400; letter-spacing:0; margin-top:1.5mm; }}
.lead {{ font-size:10.5pt; color:#334155; max-width: 165mm; }}
.toc {{ columns: 2; column-gap: 10mm; padding:0; list-style:none; }}
.toc li {{ break-inside: avoid; padding:1.6mm 0; border-bottom:1px solid #E2E8F0; font-size:9.5pt; }}
.toc li span {{ display:inline-block; width:12mm; color:#0F9488; font-weight:700; }}
.toc2 {{ display:grid; grid-template-columns: 12mm 1fr; gap:1.8mm 0; margin:4mm 0 8mm; font-size:10.5pt; }}
.toc2 b {{ color:#0F9488; }}
.arch {{ background:#0B1120; border-radius:3mm; padding:5mm; margin:4mm 0; }}
.t {{ width:100%; border-collapse:collapse; margin:3mm 0 5mm; font-size:8.8pt; }}
.t th {{ background:#0B1120; color:#E6EDF7; text-align:left; padding:2mm 2.5mm; font-weight:600; }}
.t td {{ border-bottom:1px solid #E2E8F0; padding:1.8mm 2.5mm; vertical-align:top; }}
.t tr:nth-child(even) td {{ background:#F8FAFC; }}
.t tr.best td {{ background:#E6FAF7; font-weight:600; }}
.t code {{ font-family:'JetBrains Mono', Consolas, monospace; font-size:8pt; color:#0F766E; }}
.algo {{ border:1px solid #E2E8F0; border-left:1.2mm solid #36D6C5; border-radius:2mm; padding:4mm 5mm; margin:0 0 5mm;
  break-inside: avoid; background:#fff; }}
.algo-h {{ display:flex; align-items:center; gap:3mm; }}
.algo h3 {{ margin:0; font-size:12.5pt; }}
.tag {{ background:#0B1120; color:#36D6C5; font-weight:700; font-size:8pt; padding:.8mm 2.2mm; border-radius:1mm; letter-spacing:.06em; }}
.where {{ font-family:'JetBrains Mono', Consolas, monospace; font-size:7.8pt; color:#2563EB; margin:1.5mm 0 2mm; }}
.purpose {{ margin:0 0 2.5mm; color:#334155; }}
.cols {{ display:grid; grid-template-columns: 1.55fr 1fr; gap:5mm; }}
.lbl {{ font-size:7pt; font-weight:700; letter-spacing:.14em; text-transform:uppercase; color:#64748B; margin:1.5mm 0 1mm; }}
.algo ol {{ margin:0; padding-left:4.5mm; }}
.algo li {{ margin-bottom:1mm; }}
.formula {{ background:#F1F5F9; border-radius:1.5mm; padding:2mm 2.5mm; font-family:'Cambria Math','Times New Roman',serif;
  font-size:9.5pt; color:#0B1120; }}
.cx, .note {{ font-size:8.6pt; color:#334155; }}
.note {{ border-left:2px solid #F59E0B; padding-left:2mm; }}
.callout {{ background:#0B1120; color:#E6EDF7; border-radius:2mm; padding:4mm 5mm; margin:4mm 0; }}
.callout b {{ color:#36D6C5; }}
.kpis {{ display:grid; grid-template-columns: repeat(4,1fr); gap:3mm; margin:4mm 0; }}
.kpi {{ border:1px solid #E2E8F0; border-radius:2mm; padding:3mm; }}
.kpi b {{ display:block; font-size:16pt; color:#0B1120; }}
.kpi span {{ font-size:7.8pt; color:#64748B; }}
.file {{ margin: 0 0 6mm; }}
.filehead {{ display:flex; justify-content:space-between; background:#0B1120; color:#E6EDF7; padding:2mm 3mm;
  border-radius:1.5mm 1.5mm 0 0; break-after: avoid; }}
.fname {{ font-family:'JetBrains Mono', Consolas, monospace; font-size:8.5pt; color:#36D6C5; font-weight:600; }}
.fmeta {{ font-size:7.5pt; color:#8796AD; }}
.hl {{ background:#F6F8FB; border:1px solid #E2E8F0; border-top:none; border-radius:0 0 1.5mm 1.5mm; padding:2mm 3mm; }}
.hl pre {{ margin:0; font-family:'JetBrains Mono', Consolas, monospace; font-size:6.7pt; line-height:1.42;
  white-space: pre-wrap; word-break: break-all; }}
.hl .linenos {{ color:#A0AEC0; padding-right:2mm; user-select:none; }}
{fmt.get_style_defs('.hl')}
"""

svg = """<svg viewBox="0 0 1190 330" width="100%" xmlns="http://www.w3.org/2000/svg" style="font-family:Inter,sans-serif">
<defs><marker id="a" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0L10,5L0,10z" fill="#60A5FA"/></marker>
<marker id="v" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0L10,5L0,10z" fill="#A78BFA"/></marker></defs>
""" + "".join(
    f'<g><rect x="{x}" y="{y}" width="250" height="78" rx="8" fill="#111B2D" stroke="#263349"/>'
    f'<rect x="{x}" y="{y}" width="4" height="78" fill="#36D6C5"/>'
    f'<text x="{x+16}" y="{y+32}" fill="#E6EDF7" font-size="15" font-weight="600">{t}</text>'
    f'<text x="{x+16}" y="{y+56}" fill="#8796AD" font-size="12">{s}</text></g>'
    for x, y, t, s in [(20, 20, "Historical CSV sources", "5 files · 3.4 M rows"), (320, 20, "Python ETL & validation", "pandas · Parquet"),
                       (620, 20, "Spark RDD & Spark SQL", "Spark 3.5.6 batch"), (920, 20, "Kafka producer & topic", "Kafka 3.9 · KRaft"),
                       (920, 160, "Structured Streaming", "schema · checkpoints"), (620, 160, "Windowed aggregation", "1 h · watermark 2 h"),
                       (320, 160, "HBase wide-column", "HBase 2.1 · Thrift"), (20, 160, "GeoPulse dashboard", "Streamlit · PyDeck"),
                       (320, 250, "Spark ML (separate path)", "pyspark.ml · chronological")]) + """
<path d="M270,59L318,59M570,59L618,59M870,59L918,59M1045,98L1045,158M920,199L872,199M620,199L572,199M320,199L272,199" stroke="#60A5FA" stroke-width="1.8" fill="none" marker-end="url(#a)"/>
<path d="M270,59 L318,59" stroke="#60A5FA" stroke-width="1.8" marker-end="url(#a)"/>
<path d="M445,98 L445,125 L300,125 L300,289 L318,289" stroke="#A78BFA" stroke-dasharray="5 4" stroke-width="1.6" fill="none" marker-end="url(#v)"/>
<path d="M320,300 L145,300 L145,240" stroke="#A78BFA" stroke-dasharray="5 4" stroke-width="1.6" fill="none" marker-end="url(#v)"/>
</svg>"""

kpis = [
    (f"{sum((s.get('output_rows') or 0) for s in etl.get('steps', {}).values()):,}", "clean rows (ETL)"),
    (f"{ml.get('mae_improvement_vs_baseline_pct', '—')} %", "MAE gain vs persistence"),
    (f"{cons.get('valid_total', 0):,}", "events streamed (last run)"),
    (f"{(pt.get('passed', 0) + pts.get('passed', 0))}", "tests passing (host + Spark)"),
]

html = f"""<!doctype html><html><head><meta charset="utf-8">
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;600&display=swap" rel="stylesheet">
<style>{css}</style></head><body>

<div class="cover"><div class="grid"></div><div class="ring"></div><div class="ring2"></div><div class="inner">
  <div class="eyebrow">Big Data Analytics · Technical Reference</div>
  <h1>GeoPulse</h1>
  <div class="sub">Spatial Big Data Analytics: Air-Quality Intelligence and Smart-City Incident Analytics</div>
  <div class="bar"></div>
  <div class="doc">Algorithms, scripts and complete source code</div>
  <div class="stack">{''.join(f'<i>{s}</i>' for s in ['Python ETL', 'Apache Spark RDD', 'Spark SQL', 'Spark ML', 'Apache Kafka',
     'Spark Structured Streaming', 'Apache HBase', 'Haversine / GeoNames', 'Streamlit · Plotly · PyDeck', 'PostGIS', 'MinIO data lake', 'FastAPI', 'OSRM routing', 'Docker Compose'])}</div>
</div>
<div class="meta">
  <div><b>Datasets</b><span>CPCB India 2015-2020<br>NYC open data 2019-2023</span></div>
  <div><b>Scale</b><span>CPCB 3.4 M observations<br>NYC 580 k crashes + 1.5 M hourly rows</span></div>
  <div><b>Repository</b><span>github.com/cannis-nikitha<br>/GeoPulse</span></div>
  <div><b>Edition</b><span>{date.today():%d %B %Y}<br>{len(code_files)} files · {total_lines:,} lines</span></div>
</div></div>

<section>
  <div class="kicker">Contents</div><h2>About this document</h2>
  <p class="lead">This reference explains every algorithm used in GeoPulse - what it does, the exact steps, the governing
  formula and where it lives in the code - followed by the operational scripts and the complete, line-numbered source
  of the project. All figures quoted are taken from the recorded run artifacts in <code>outputs/</code>.</p>
  <div class="toc2"><b>1</b><span>System overview and architecture</span><b>2</b><span>Air-quality algorithms (A1 – A18)</span><b>3</b><span>Smart-city backend algorithms (S1 – S14)</span>
  <b>4</b><span>Results from the verified runs</span><b>5</b><span>Scripts and commands</span>
  <b>6</b><span>Complete source code ({len(code_files)} files)</span></div>
  <div class="lbl">Algorithm index</div><ul class="toc">{toc}</ul>
</section>

<section class="chapter">
  <div class="kicker">Chapter 1</div><h2>System overview<small>From historical CSV files to a live-checked analytics dashboard</small></h2>
  <p class="lead">GeoPulse ingests the CPCB air-quality dataset, validates and standardises it, analyses it in batch with
  Apache Spark, replays hourly records through Apache Kafka into Spark Structured Streaming, stores events and window
  aggregates in Apache HBase, and presents everything in an eight-page Streamlit dashboard. Spark, Kafka and HBase run as
  Docker Compose services; the ETL and the dashboard run on the Windows host.</p>
  <div class="arch">{svg}</div>
  <div class="callout"><b>Data honesty.</b> All readings are historical (2015–2020). Replaying them through Kafka demonstrates a
  streaming architecture; it does not turn them into live measurements. Timestamps are Indian Standard Time; observation time,
  replay time and application time are always kept separate.</div>
  <table class="t"><tr><th>Layer</th><th>Technology</th><th>Main code</th></tr>
  <tr><td>ETL & quality</td><td>Python 3.11, pandas, pyarrow</td><td><code>src/etl/</code></td></tr>
  <tr><td>Batch analytics</td><td>Apache Spark 3.5.6 RDD + SQL</td><td><code>src/spark/spark_rdd_demo.py, spark_sql_demo.py</code></td></tr>
  <tr><td>Machine learning</td><td>pyspark.ml</td><td><code>src/spark/spark_ml_demo.py</code></td></tr>
  <tr><td>Messaging</td><td>Apache Kafka 3.9.1 (KRaft), kafka-python</td><td><code>src/streaming/kafka_producer.py</code></td></tr>
  <tr><td>Stream processing</td><td>Spark Structured Streaming + Kafka connector</td><td><code>src/streaming/spark_streaming_consumer.py</code></td></tr>
  <tr><td>Storage</td><td>Apache HBase 2.1 via Thrift (happybase)</td><td><code>src/storage/</code></td></tr>
  <tr><td>Spatial</td><td>GeoNames gazetteer, Haversine</td><td><code>src/spatial/</code></td></tr>
  <tr><td>Operations</td><td>Health checks, process control</td><td><code>src/ops/</code></td></tr>
  <tr><td>Presentation</td><td>Streamlit 1.66, Plotly, PyDeck (CARTO)</td><td><code>app/</code></td></tr></table>
</section>

<section class="chapter">
  <div class="kicker">Chapter 2</div><h2>Air-quality algorithms<small>Eighteen algorithms of the CPCB module, in pipeline order</small></h2>
  {''.join(algo_html(a) for a in ALGOS)}
</section>

<section class="chapter">
  <div class="kicker">Chapter 3</div><h2>Smart-city backend algorithms<small>New York City: ingestion, ETL, PostGIS, lake, Spark, streaming, analytics, ML, routing, NL queries</small></h2>
  <p class="lead">Real NYC public data (collisions, traffic speeds, weather, EPA air quality, facilities and boundaries,
  2019-2023) served through a FastAPI backend. Full documentation: docs/SMART_CITY.md.</p>
  {''.join(algo_html(a) for a in CITY_ALGOS)}
</section>

<section class="chapter">
  <div class="kicker">Chapter 4</div><h2>Results from the verified runs<small>Read from outputs/reports at build time</small></h2>
  <div class="kpis">{''.join(f'<div class="kpi"><b>{v}</b><span>{l}</span></div>' for v, l in kpis)}</div>
  <div class="lbl">ETL record flow (run {etl.get('run_id', '—')})</div>
  <table class="t"><tr><th>Step</th><th>Status</th><th>Input rows</th><th>Output rows</th><th>Duplicates removed</th></tr>{steps_rows}</table>
  <div class="lbl">Spark ML - next-day AQI</div>{model_rows()}
  <div class="lbl">Streaming and storage</div>
  <table class="t"><tr><th>Measure</th><th>Value</th></tr>
  <tr><td>Valid events processed (last consumer run)</td><td>{cons.get('valid_total', 0):,}</td></tr>
  <tr><td>Invalid events rejected (by reason)</td><td>{cons.get('invalid_total', 0):,} - {escape(json.dumps(cons.get('invalid_reasons', {})))}</td></tr>
  <tr><td>1-hour windows emitted</td><td>{cons.get('windows_emitted', 0):,}</td></tr>
  <tr><td>HBase rows written by the stream</td><td>{escape(json.dumps(cons.get('hbase_rows_written', {})))}</td></tr>
  <tr><td>HBase put/get/scan verification</td><td>{hb.get('status', 'not run')} at {hb.get('completed_at_utc', '—')}</td></tr>
  <tr><td>Tests</td><td>host {pt.get('passed', 0)} passed / {pt.get('failed', 0)} failed; Spark container {pts.get('passed', 0)} passed / {pts.get('failed', 0)} failed</td></tr></table>
  <div class="lbl">Limitations recorded with the ML experiment</div>
  <ul>{''.join(f'<li>{escape(x)}</li>' for x in ml.get('limitations', []))}</ul>
</section>

<section class="chapter">
  <div class="kicker">Chapter 5</div><h2>Scripts and commands<small>Run from the GeoPulse folder in Windows PowerShell</small></h2>
  <table class="t"><tr><th>Script</th><th>Command</th><th>Purpose</th></tr>
  {''.join(f'<tr><td><code>{escape(f)}</code></td><td><code>{escape(c)}</code></td><td>{escape(p)}</td></tr>' for f, c, p in SCRIPTS)}</table>
  <div class="callout"><b>First run.</b> Start Docker Desktop (WSL2 backend), place the Kaggle CSVs in <code>data\\raw\\</code>, then run
  <code>.\\scripts\\setup.ps1</code> followed by <code>.\\scripts\\start_dashboard.ps1</code> and open http://localhost:8501.</div>
</section>

<section class="chapter">
  <div class="kicker">Chapter 6</div><h2>Complete source code<small>{len(code_files)} files · {total_lines:,} lines · line-numbered</small></h2>
  <table class="t"><tr><th>File</th><th>Lines</th></tr>
  {''.join(f'<tr><td><code>{escape(f)}</code></td><td>{len((ROOT / f).read_text(encoding="utf-8", errors="replace").splitlines())}</td></tr>' for f in code_files)}</table>
  {''.join(listing(f) for f in code_files)}
</section>
</body></html>"""

HTML_OUT.parent.mkdir(parents=True, exist_ok=True)
HTML_OUT.write_text(html, encoding="utf-8")

from playwright.sync_api import sync_playwright  # noqa: E402

footer = ('<div style="width:100%;font-family:Segoe UI,sans-serif;font-size:7.5px;color:#64748B;padding:0 17mm;'
          'display:flex;justify-content:space-between"><span>GeoPulse · Technical Reference</span>'
          '<span><span class="pageNumber"></span> / <span class="totalPages"></span></span></div>')
with sync_playwright() as p:
    browser = p.chromium.launch(channel="chrome")
    page = browser.new_page()
    page.goto(HTML_OUT.as_uri(), wait_until="load", timeout=60000)
    page.evaluate("document.fonts.ready.then(() => true)")
    page.pdf(path=str(OUT), format="A4", print_background=True, display_header_footer=True,
             header_template="<div></div>", footer_template=footer, prefer_css_page_size=True)
    browser.close()
print(f"wrote {OUT} ({OUT.stat().st_size / 1e6:.1f} MB)")
