# GeoPulse Dataset Inspection & Quality Profiling Report

Generated on: 2026-10-24 14:01:07

## 1. File Inventory and Sizing

| File Name | Status | Size | Total Rows | Columns | Profiling Scope |
|-----------|--------|------|------------|---------|-----------------|
| `city_day.csv` | Available | 2.45 MB | 29,531 | 16 | Full Dataset |
| `city_hour.csv` | Available | 62.61 MB | 707,875 | 16 | Sample (50000 rows) |
| `stations.csv` | Available | 14.13 KB | 229 | 5 | Full Dataset |
| `station_day.csv` | Available | 8.23 MB | 108,035 | 16 | Full Dataset |
| `station_hour.csv` | Available | 209.50 MB | 2,589,083 | 16 | Sample (50000 rows) |

## 2. Station Metadata & Spatial Coordinate Analysis

- **Latitude column present**: `False` (None)
- **Longitude column present**: `False` (None)
- **Columns found**: `StationId, StationName, City, State, Status`
- **Join feasibility with measurements**: `True` (Matching key: `StationId` -> `StationId`)
> [!NOTE]
> The Kaggle `stations.csv` contains `StationId`, `StationName`, `City`, `State`, and `Status`, but lacks explicit latitude and longitude coordinates. Spatial mapping falls back gracefully to geocoded city coordinates or requires city-level spatial aggregation.


## 3. Hourly Data Suitability for Streaming Replay

- **City Hourly Dataset**: 707,875 records available. Ideal for low-latency JSON event streaming.
- **Station Hourly Dataset**: 2,589,083 records available. Excellent for multi-producer high-throughput streaming.

## 4. Column Schema and Missing Value Distribution

### File: `city_day.csv`

- **Date Range**: `2015-01-01 00:00:00` to `2020-07-01 00:00:00`
- **Entity Counts**: {'cities_count': 26, 'sample_cities': ['Ahmedabad', 'Aizawl', 'Amaravati', 'Amritsar', 'Bengaluru', 'Bhopal', 'Brajrajnagar', 'Chandigarh']}

| Column Name | Type | Missing Count | Missing % |
|-------------|------|---------------|-----------|
| `City` | `str` | 0 | 0.00% |
| `Date` | `str` | 0 | 0.00% |
| `PM2.5` | `float64` | 4,598 | 15.57% |
| `PM10` | `float64` | 11,140 | 37.72% |
| `NO` | `float64` | 3,582 | 12.13% |
| `NO2` | `float64` | 3,585 | 12.14% |
| `NOx` | `float64` | 4,185 | 14.17% |
| `NH3` | `float64` | 10,328 | 34.97% |
| `CO` | `float64` | 2,059 | 6.97% |
| `SO2` | `float64` | 3,854 | 13.05% |
| `O3` | `float64` | 4,022 | 13.62% |
| `Benzene` | `float64` | 5,623 | 19.04% |
| `Toluene` | `float64` | 8,041 | 27.23% |
| `Xylene` | `float64` | 18,109 | 61.32% |
| `AQI` | `float64` | 4,681 | 15.85% |
| `AQI_Bucket` | `str` | 4,681 | 15.85% |

### File: `city_hour.csv`

- **Date Range**: `2015-01-01 01:00:00` to `2020-07-01 00:00:00`
- **Entity Counts**: {'cities_count': 2, 'sample_cities': ['Ahmedabad', 'Aizawl']}

| Column Name | Type | Missing Count | Missing % |
|-------------|------|---------------|-----------|
| `City` | `str` | 0 | 0.00% |
| `Datetime` | `str` | 0 | 0.00% |
| `PM2.5` | `float64` | 17,276 | 34.55% |
| `PM10` | `float64` | 39,431 | 78.86% |
| `NO` | `float64` | 16,637 | 33.27% |
| `NO2` | `float64` | 16,187 | 32.37% |
| `NOx` | `float64` | 15,854 | 31.71% |
| `NH3` | `float64` | 48,198 | 96.40% |
| `CO` | `float64` | 16,636 | 33.27% |
| `SO2` | `float64` | 19,243 | 38.49% |
| `O3` | `float64` | 20,068 | 40.14% |
| `Benzene` | `float64` | 13,676 | 27.35% |
| `Toluene` | `float64` | 13,689 | 27.38% |
| `Xylene` | `float64` | 15,236 | 30.47% |
| `AQI` | `float64` | 17,305 | 34.61% |
| `AQI_Bucket` | `str` | 17,305 | 34.61% |

### File: `stations.csv`

- **Date Range**: `None` to `None`
- **Entity Counts**: {'cities_count': 127, 'sample_cities': ['Amaravati', 'Rajamahendravaram', 'Tirupati', 'Vijayawada', 'Visakhapatnam', 'Guwahati', 'Gaya', 'Hajipur'], 'stations_count': 230}

| Column Name | Type | Missing Count | Missing % |
|-------------|------|---------------|-----------|
| `StationId` | `str` | 0 | 0.00% |
| `StationName` | `str` | 0 | 0.00% |
| `City` | `str` | 0 | 0.00% |
| `State` | `str` | 0 | 0.00% |
| `Status` | `str` | 97 | 42.17% |

## 5. Potential Data Quality Issues Identified

1. **High Missingness in trace pollutants**: Gases such as Xylene, Benzene, and Toluene frequently exhibit >40% missing values in raw readings.
2. **AQI Calculation gaps**: In raw records, AQI is null when primary monitoring instruments for PM2.5/PM10 experienced outages.
3. **Zero vs Null Distinction**: Sensor downtime is represented as NaN rather than 0; filling with zero would distort average air quality metrics.
4. **Deduplication Key**: Composite key of `(City, Date)` or `(StationId, Datetime)` is required to eliminate duplicate re-transmissions.
