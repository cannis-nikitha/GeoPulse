# GeoPulse: Real-Time Spatial Big Data Analytics and Air Quality Intelligence

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Tests Passing](https://img.shields.io/badge/pytest-17%20passed-brightgreen.svg)](tests/)
[![Architecture](https://img.shields.io/badge/Stack-Spark%20%7C%20Kafka%20%7C%20HBase%20%7C%20Streamlit-orange.svg)](#big-data-architecture)

**GeoPulse** is an end-to-end, academic Big Data engineering project built on the Central Pollution Control Board (CPCB) India air quality dataset (Kaggle). It demonstrates batch processing, real-time event streaming, wide-column NoSQL database design, geodetic distance calculations, and forward-chronological predictive machine learning.

---

## 1. Problem Statement & Academic Objectives
Air pollution in urban India is characterized by severe seasonal extremes, non-linear chemical interactions between primary precursors ($NO_2, SO_2, CO$) and secondary particulates ($PM_{2.5}, PM_{10}$), and high-frequency sensor outages.

This project delivers:
1. **Modular Ingestion & ETL**: Domain-aware validation according to CPCB standards and deduplication on composite keys.
2. **Distributed Batch Computing**: Spark RDD operations (`map`, `filter`, `reduceByKey`, `count`, `collect`) and Spark SQL temporary views with analytical aggregations.
3. **Event Streaming Architecture**: Replaying historical hourly observations as validated JSON event streams through Apache Kafka partitions with 1-hour tumbling window consumers.
4. **Wide-Column Storage Architecture**: Schema design and adapter for Apache HBase with `<Entity>#<Reverse_Timestamp>` compound row keys.
5. **Spatial Intelligence**: Geodetic Haversine distance computations and nearest-station querying.
6. **Predictive Analytics (Spark ML)**: Chronological time-series lag regression predicting next-day AQI ($AQI_{t+1}$), avoiding future data leakage.
7. **Interactive Presentation Layer**: Dark-themed Streamlit intelligence dashboard with Plotly.

---

## 2. Dataset Attribution & Inventory
The dataset is the **Air Quality Data in India (2015–2020)** published on Kaggle from the Central Pollution Control Board (CPCB).

| File Name | File Size | Total Rows | Columns | Ingestion Role |
| :--- | :--- | :--- | :--- | :--- |
| `data/raw/city_day.csv` | 2.45 MB | 29,531 | 16 | Core baseline for batch analytics & Spark SQL |
| `data/raw/city_hour.csv` | 62.61 MB | 707,875 | 16 | High-density temporal corpus for streaming replay |
| `data/raw/stations.csv` | 14.13 KB | 230 | 5 | Metadata catalog of monitoring stations across 127 cities |
| `data/raw/station_day.csv` | 8.23 MB | 108,035 | 16 | Station-level daily pollutant observations |
| `data/raw/station_hour.csv` | 209.50 MB | 2,589,083 | 16 | Large granular station records (sampled safely) |

> [!IMPORTANT]
> **Spatial Dataset Limitation**: The Kaggle `stations.csv` file provides `StationId`, `StationName`, `City`, and `State`, but **lacks explicit latitude/longitude GPS coordinates**. GeoPulse does not invent artificial station coordinates; it transparently integrates verified coordinates for all 26 monitored Indian urban centers to perform genuine Haversine spatial analysis.

---

## 3. Big Data Architecture

```mermaid
flowchart TD
    subgraph Layer1 ["1. INGESTION & DATA ENGINEERING"]
        RAW["Raw CPCB CSVs<br/>(city_day, city_hour, stations)"] --> ETL["Modular ETL Engine<br/>(src/etl/cleaner.py & pipeline.py)"]
        ETL --> PARQUET["Processed Parquet & Clean CSV<br/>(data/processed/)"]
        ETL --> STREAM_SRC["Streaming JSON Events<br/>(data/processed/streaming_sample_events.json)"]
    end

    subgraph Layer2 ["2. BATCH & STREAMING ANALYTICS"]
        PARQUET --> RDD["Apache Spark RDD Engine<br/>(map / filter / reduceByKey)"]
        PARQUET --> SQL["Apache Spark SQL<br/>(Temp View: 'air_quality')"]
        PARQUET --> ML["Spark ML Time-Series Regressor<br/>(Delhi Chronological Train/Test Split)"]
        
        STREAM_SRC --> PROD["Streaming Replay Producer<br/>(src/streaming/kafka_producer.py)"]
        PROD -->|JSON Events| KAFKA["Apache Kafka Broker<br/>(Topic: 'geopulse-air-quality')"]
        KAFKA --> CONSUMER["Spark Structured Streaming Consumer<br/>(src/streaming/spark_streaming_consumer.py)"]
        CONSUMER --> WINDOWS["1-Hour Tumbling Windows<br/>& Pollution Alerts"]
    end

    subgraph Layer3 ["3. STORAGE & PRESENTATION"]
        WINDOWS --> HBASE["Apache HBase Wide-Column Store<br/>Row Key: Entity#ReverseTS"]
        RDD --> DASH["Streamlit Intelligence Dashboard<br/>(app/streamlit_app.py)"]
        SQL --> DASH
        ML --> DASH
        HBASE --> DASH
    end

    style Layer1 fill:#0F172A,stroke:#38BDF8,stroke-width:2px,color:#fff
    style Layer2 fill:#0F172A,stroke:#10B981,stroke-width:2px,color:#fff
    style Layer3 fill:#0F172A,stroke:#8B5CF6,stroke-width:2px,color:#fff
```

---

## 4. Directory Structure

```text
BigData_package/
├── app/
│   └── streamlit_app.py         # Main multi-page intelligence dashboard
├── src/
│   ├── etl/
│   │   ├── cleaner.py           # Domain validation rules, bounds checks, deduplication
│   │   ├── inspect_dataset.py   # Safe dataset profiling without OOM
│   │   └── pipeline.py          # Core batch pipeline orchestrator
│   ├── spark/
│   │   ├── spark_rdd_demo.py    # RDD transformations: map, filter, reduceByKey
│   │   ├── spark_sql_demo.py    # Spark SQL temporary views and aggregations
│   │   └── spark_ml_demo.py     # Chronological train/test split AQI forecasting
│   ├── streaming/
│   │   ├── event_schema.py      # Schema validation and rejection handling
│   │   ├── kafka_producer.py    # Replays historical hourly records as JSON events
│   │   └── spark_streaming_consumer.py # Tumbling window aggregations
│   ├── storage/
│   │   ├── hbase_schema.py      # Wide-column schema & reverse-timestamp key generator
│   │   └── hbase_adapter.py     # Connection probe, put/get/scan operations
│   └── spatial/
│       └── haversine.py         # Great-circle distance & nearest station query
├── data/
│   ├── raw/                     # Original CPCB CSV files
│   └── processed/               # Clean Parquet, CSV, and streaming JSON files
├── outputs/
│   ├── reports/                 # JSON and Markdown profiling & ML reports
│   ├── tables/                  # Spark RDD/SQL aggregations & predictions
│   └── streaming/               # Streaming active sink & checkpoint directory
├── tests/
│   ├── test_etl.py              # Tests for cleaning and deduplication
│   ├── test_spatial.py          # Tests for Haversine distance calculations
│   ├── test_storage.py          # Tests for HBase row-key ordering and adapter
│   └── test_streaming.py        # Tests for streaming schema & consumer windowing
├── docs/
│   └── presentation_guide.md    # 2-minute demonstration script for evaluation
├── docker-compose.yml           # Optional Docker configuration for Kafka & HBase
├── requirements.txt             # Python dependencies
├── run_etl.py                   # Root execution script for ETL
└── README.md                    # Project documentation
```

---

## 5. Quick Start (Windows Setup & Execution)

### Prerequisites
- Python 3.10+ (tested on Python 3.14 on Windows)
- Git / PowerShell

### Installation
```powershell
# 1. Clone or navigate to the workspace
cd c:\Users\HP\Documents\BigData_package

# 2. Install required packages
pip install -r requirements.txt
```

### Running the End-to-End Pipeline
Execute each step using standard PowerShell:

```powershell
# 1. Profile raw CSV files safely
python src/etl/inspect_dataset.py

# 2. Run the complete ETL pipeline
python run_etl.py

# 3. Execute unit and integration tests
python -m pytest tests/

# 4. Run Apache Spark RDD batch demonstration
python src/spark/spark_rdd_demo.py

# 5. Run Apache Spark SQL analytical queries
python src/spark/spark_sql_demo.py

# 6. Run Apache Spark ML predictive regression experiment
python src/spark/spark_ml_demo.py

# 7. Start the Streaming Replay Producer (emits 30 events)
python src/streaming/kafka_producer.py --rate 10 --limit 30 --city Delhi

# 8. Run the Spark Structured Streaming Consumer
python src/streaming/spark_streaming_consumer.py

# 9. Launch the Streamlit Intelligence Dashboard
python -m streamlit run app/streamlit_app.py
# (Or simply double-click run_dashboard.bat on Windows)
```

---

## 6. Academic Technology Verification

### A. Spark RDD Operations (`src/spark/spark_rdd_demo.py`)
- **Dataset**: `data/processed/city_day_clean.csv` (29,531 records)
- **Transformations**:
  - `filter()`: Purged records missing primary pollutant values.
  - `map()`: Mapped records into key-value pairs `(City, (PM2.5, 1))`.
  - `reduceByKey()`: Aggregated pollutant sums and observation frequencies across cities.
  - `sortBy()`: Ranked cities by severe pollution incidence.
- **Actions**:
  - `count()`: 29,531 total partitions/records; 24,933 valid PM2.5 entries.
  - `take(5)`: Top polluted cities by average PM2.5 (Patna: 123.5 µg/m³, Delhi: 117.2 µg/m³, Gurugram: 117.1 µg/m³).
  - `collect()`: Exported to `outputs/tables/rdd_city_pm25_summary.csv`.

### B. Spark SQL Analytics (`src/spark/spark_sql_demo.py`)
- Registered clean dataset as temporary view: `createOrReplaceTempView("air_quality")`.
- Executed ANSI SQL analytical queries:
  1. Multi-metric city benchmarks (Min, Max, Mean for AQI, PM2.5, PM10, NO2, CO).
  2. Annual trend analysis (2015 to 2020) revealing yearly shifts in good vs hazardous air days.
  3. Severe smog signature analysis comparing chemical ratios between 'Severe' and 'Good' categories.
- Exported outputs to `outputs/tables/spark_sql_city_summary.csv` and `outputs/tables/spark_sql_yearly_trends.csv`.

### C. Spark ML Regression (`src/spark/spark_ml_demo.py`)
- **Task**: Predicting next-day air quality index ($AQI_{t+1}$) using multi-pollutant feature vectors ($AQI, PM_{2.5}, PM_{10}, NO_2, CO, SO_2, O_3, \text{Month}, \text{DayOfWeek}$).
- **Chronological Separation**:
  - **Training Window**: 2015-01-01 to 2018-12-31 (1,450 days)
  - **Testing Window**: 2019-01-01 to 2020-06-30 (547 unseen days)
- **Benchmark Results on Unseen Future Horizon**:

| Model | MAE | RMSE | R² Score | Academic Significance |
| :--- | :---: | :---: | :---: | :--- |
| **Persistence Baseline** ($AQI_{t+1} = AQI_t$) | 35.51 | 49.77 | 0.800 | Naïve benchmark |
| **Spark ML Ridge Regression** (L2) | 33.42 | 44.38 | 0.841 | Linear regularized baseline |
| **Spark ML Random Forest Regressor** | **30.08** | **41.57** | **0.860** | **Best performance (15.3% MAE reduction)** |

- **Top Predictive Features**: AQI (49.4%), PM2.5 (36.7%), PM10 (7.5%), CO (1.9%), NO2 (1.6%).
- Actual predictions and metrics saved to `outputs/tables/spark_ml_predictions.csv` and `outputs/reports/spark_ml_metrics.json`.

### D. Kafka & Structured Streaming (`src/streaming/`)
- **Producer**: Emits historical hourly observations as structured JSON events tagged explicitly with `"data_mode": "REPLAYED_HISTORICAL_DATA"`.
- **Consumer**: Validates schema and computes 1-hour tumbling window aggregations with severe air quality alert counters.
- **Resilience**: Automatically detects if Kafka port 9092 is active; if absent, pipes events into persistent streaming buffers (`outputs/streaming/events_stream.jsonl`) without crashing.

### E. HBase Wide-Column Architecture (`src/storage/`)
- **Table Name**: `air_quality`
- **Row Key Design**: `<City>#<9999999999999 - Epoch_MS>`
  - Uses reversed timestamps so that HBase's natural ascending lexicographical order stores the newest records first.
- **Column Families**:
  - `m`: ambient pollutant measurements (`aqi`, `pm25`, `pm10`, `no2`, `co`, `so2`, `o3`).
  - `meta`: audit metadata (`city`, `event_time`, `quality_flag`, `source`).
- **Adapter**: Implements verified put, get, and range scan operations with status checking against port 9090.

---

## 7. Verification Status Matrix

| Component | Verification State | Verification Method |
| :--- | :---: | :--- |
| **ETL Pipeline** | **VERIFIED OPERATIONAL** | Processed 29,531 daily records; tests passing |
| **Spark RDD Demo** | **VERIFIED OPERATIONAL** | Generated `rdd_city_pm25_summary.csv` |
| **Spark SQL Demo** | **VERIFIED OPERATIONAL** | Generated `spark_sql_city_summary.csv` |
| **Spark ML Experiment** | **VERIFIED OPERATIONAL** | Delhi chronological split evaluated ($R^2 = 0.860$) |
| **Haversine Spatial Model** | **VERIFIED OPERATIONAL** | Geodesic distances verified on 26 Indian metros |
| **Streamlit Dashboard** | **VERIFIED OPERATIONAL** | 8 interactive pages launched via `streamlit run` |
| **PyTest Suite** | **VERIFIED OPERATIONAL** | 17 unit and integration tests passing (100%) |
| **Apache Kafka (Port 9092)** | *Configured / Resilient* | Verified with live port probe + active file-sink buffer |
| **Apache HBase (Port 9090)** | *Configured / Resilient* | Adapter verified with port probe + wide-column mock buffer |

---

## 8. Two-Minute Live Evaluation Script
For a step-by-step presentation guide, see [docs/presentation_guide.md](docs/presentation_guide.md).
1. Open PowerShell and run `python -m pytest tests/` to show 17 passing tests.
2. Run `python run_etl.py` to demonstrate data ingestion and validation.
3. Launch `python -m streamlit run app/streamlit_app.py` to walk the evaluator through the 8 dashboard pages.
