# data/raw

Place the Kaggle dataset **"Air Quality Data in India (2015-2020)"** (Vopani,
source: CPCB) here. Files are not committed (≈290 MB):

| File | Rows | Key |
|---|---:|---|
| `city_day.csv` | 29,531 | City, Date |
| `city_hour.csv` | 707,875 | City, Datetime |
| `station_day.csv` | 108,035 | StationId, Date |
| `station_hour.csv` | 2,589,083 | StationId, Datetime |
| `stations.csv` | 230 | StationId |

## Optional: genuine station coordinates

`stations.csv` has **no latitude/longitude**, so GeoPulse cannot place
monitoring stations on the map by itself. If you obtain real station
coordinates (e.g. from the CPCB CAAQMS portal or the OpenAQ API), save them as
`data/raw/station_coordinates.csv`:

```csv
StationId,Latitude,Longitude,Source
DL001,28.6,77.2,"<where these coordinates came from>"
```

Rules applied on load (`src/spatial/haversine.py::load_station_coordinates`):
rows must have valid WGS-84 values inside India, no duplicate `StationId`, and
are joined to `stations.csv` **only on `StationId`**. Unknown IDs are reported
and ignored. When the file is absent, the map shows city reference points only.
