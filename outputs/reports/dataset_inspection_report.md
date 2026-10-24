# GeoPulse Dataset Inspection Report

Generated: 2026-10-24T11:12:15+00:00 (UTC)  
Raw directory: `data/raw`

## Files

| File | Status | Size | Rows | Columns | Key | Duplicate keys | Entities | Coverage | Coordinates |
|---|---|---|---:|---:|---|---:|---:|---|---|
| `city_day.csv` | OK | 2.45 MB | 29,531 | 16 | City, Date | 0 | 26 | 2015-01-01 → 2020-07-01 | no |
| `city_hour.csv` | OK | 62.61 MB | 707,875 | 16 | City, Datetime | 0 | 26 | 2015-01-01 01:00:00 → 2020-07-01 00:00:00 | no |
| `station_day.csv` | OK | 8.23 MB | 108,035 | 16 | StationId, Date | 0 | 110 | 2015-01-01 → 2020-07-01 | no |
| `station_hour.csv` | OK | 209.50 MB | 2,589,083 | 16 | StationId, Datetime | 0 | 110 | 2015-01-01 01:00:00 → 2020-07-01 00:00:00 | no |
| `stations.csv` | OK | 14.13 KB | 230 | 5 | — | None | None | — | no |

## Missing values (% of rows)

### `city_day.csv`

| Column | dtype | Missing | Missing % |
|---|---|---:|---:|
| City | str | 0 | 0.0 |
| Date | str | 0 | 0.0 |
| PM2.5 | float64 | 4,598 | 15.57 |
| PM10 | float64 | 11,140 | 37.72 |
| NO | float64 | 3,582 | 12.13 |
| NO2 | float64 | 3,585 | 12.14 |
| NOx | float64 | 4,185 | 14.17 |
| NH3 | float64 | 10,328 | 34.97 |
| CO | float64 | 2,059 | 6.97 |
| SO2 | float64 | 3,854 | 13.05 |
| O3 | float64 | 4,022 | 13.62 |
| Benzene | float64 | 5,623 | 19.04 |
| Toluene | float64 | 8,041 | 27.23 |
| Xylene | float64 | 18,109 | 61.32 |
| AQI | float64 | 4,681 | 15.85 |
| AQI_Bucket | str | 4,681 | 15.85 |

### `city_hour.csv`

| Column | dtype | Missing | Missing % |
|---|---|---:|---:|
| City | str | 0 | 0.0 |
| Datetime | str | 0 | 0.0 |
| PM2.5 | float64 | 145,088 | 20.5 |
| PM10 | float64 | 296,737 | 41.92 |
| NO | float64 | 116,632 | 16.48 |
| NO2 | float64 | 117,122 | 16.55 |
| NOx | float64 | 123,224 | 17.41 |
| NH3 | float64 | 272,542 | 38.5 |
| CO | float64 | 86,517 | 12.22 |
| SO2 | float64 | 130,373 | 18.42 |
| O3 | float64 | 129,208 | 18.25 |
| Benzene | float64 | 163,646 | 23.12 |
| Toluene | float64 | 220,607 | 31.16 |
| Xylene | float64 | 455,829 | 64.39 |
| AQI | float64 | 129,080 | 18.23 |
| AQI_Bucket | str | 129,080 | 18.23 |

### `station_day.csv`

| Column | dtype | Missing | Missing % |
|---|---|---:|---:|
| StationId | str | 0 | 0.0 |
| Date | str | 0 | 0.0 |
| PM2.5 | float64 | 21,625 | 20.02 |
| PM10 | float64 | 42,706 | 39.53 |
| NO | float64 | 17,106 | 15.83 |
| NO2 | float64 | 16,547 | 15.32 |
| NOx | float64 | 15,500 | 14.35 |
| NH3 | float64 | 48,105 | 44.53 |
| CO | float64 | 12,998 | 12.03 |
| SO2 | float64 | 25,204 | 23.33 |
| O3 | float64 | 25,568 | 23.67 |
| Benzene | float64 | 31,455 | 29.12 |
| Toluene | float64 | 38,702 | 35.82 |
| Xylene | float64 | 85,137 | 78.81 |
| AQI | float64 | 21,010 | 19.45 |
| AQI_Bucket | str | 21,010 | 19.45 |

### `station_hour.csv`

| Column | dtype | Missing | Missing % |
|---|---|---:|---:|
| StationId | str | 0 | 0.0 |
| Datetime | str | 0 | 0.0 |
| PM2.5 | float64 | 647,689 | 25.02 |
| PM10 | float64 | 1,119,252 | 43.23 |
| NO | float64 | 553,711 | 21.39 |
| NO2 | float64 | 528,973 | 20.43 |
| NOx | float64 | 490,808 | 18.96 |
| NH3 | float64 | 1,236,618 | 47.76 |
| CO | float64 | 499,302 | 19.28 |
| SO2 | float64 | 742,737 | 28.69 |
| O3 | float64 | 725,973 | 28.04 |
| Benzene | float64 | 861,579 | 33.28 |
| Toluene | float64 | 1,042,366 | 40.26 |
| Xylene | float64 | 2,075,104 | 80.15 |
| AQI | float64 | 570,190 | 22.02 |
| AQI_Bucket | str | 570,190 | 22.02 |

### `stations.csv`

| Column | dtype | Missing | Missing % |
|---|---|---:|---:|
| StationId | str | 0 | 0.0 |
| StationName | str | 0 | 0.0 |
| City | str | 0 | 0.0 |
| State | str | 0 | 0.0 |
| Status | str | 97 | 42.17 |

## Join compatibility

```json
{
  "stations_metadata": {
    "station_ids": 230,
    "duplicate_station_ids": 0,
    "cities": 127,
    "has_coordinates": false
  },
  "station_day_to_stations": {
    "observed_station_ids": 110,
    "matched_in_metadata": 110,
    "unmatched_ids": [],
    "metadata_stations_without_observations": 120
  },
  "station_hour_to_stations": {
    "observed_station_ids": 110,
    "matched_in_metadata": 110,
    "unmatched_ids": [],
    "metadata_stations_without_observations": 120
  },
  "city_day_to_station_cities": {
    "city_day_cities": 26,
    "cities_with_station_metadata": 26,
    "cities_without_station_metadata": []
  }
}
```

## Spatial finding

None of the raw files contains latitude/longitude columns. Station locations cannot be mapped from this dataset alone; GeoPulse maps cities at cited GeoNames reference points and plots stations only if a genuine data/raw/station_coordinates.csv is supplied.
