"""
Load the clean lake zone into PostGIS.

    python -m src.db.load                 # all tables, only files not loaded before
    python -m src.db.load --table incidents --force

Each clean Parquet file is streamed with COPY into a temporary staging table and then
inserted with geometry construction (ST_SetSRID(ST_MakePoint(lon, lat), 4326)) and
ON CONFLICT handling, so loads are idempotent. lake_loads records (table, file, etl_job_id)
to skip files that were already loaded. After loading, incidents / stations / facilities are
assigned to their neighbourhood (NTA) with a spatial join (ST_Within).
Rejected and needs-review rows are loaded into quality_records for the data-quality API.
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pandas as pd

from src import config
from src.db.conn import direct_conn

log = logging.getLogger("geopulse.load")

# table -> (staging columns, INSERT ... SELECT statement from the staging table "stg")
SPECS: dict[str, tuple[list[str], str]] = {
    "areas": (["area_id", "area_type", "name", "borough", "nta_type", "geometry_geojson", "data_origin",
               "source_dataset", "etl_job_id"], """
        INSERT INTO areas (area_id, area_type, name, borough, nta_type, geom, area_km2, data_origin, source_dataset, etl_job_id)
        SELECT area_id, area_type, name, borough, nta_type,
               ST_Multi(ST_MakeValid(ST_SetSRID(ST_GeomFromGeoJSON(geometry_geojson), 4326))),
               ST_Area(ST_SetSRID(ST_GeomFromGeoJSON(geometry_geojson), 4326)::geography) / 1e6,
               data_origin, source_dataset, etl_job_id
        FROM stg
        ON CONFLICT (area_id) DO UPDATE SET geom = EXCLUDED.geom, name = EXCLUDED.name, area_km2 = EXCLUDED.area_km2"""),
    "facilities": (["facility_id", "name", "facility_type", "capabilities", "address", "zip", "phone", "borough",
                    "ownership_type", "operator_name", "lat", "lon", "data_origin", "source_dataset", "etl_job_id"], """
        INSERT INTO facilities (facility_id, name, facility_type, capabilities, address, zip, phone, borough,
                                ownership_type, operator_name, geom, data_origin, source_dataset, etl_job_id)
        SELECT facility_id, name, facility_type, capabilities, address, zip, phone, borough, ownership_type,
               operator_name, ST_SetSRID(ST_MakePoint(lon::float8, lat::float8), 4326), data_origin, source_dataset, etl_job_id
        FROM stg
        ON CONFLICT (facility_id) DO NOTHING"""),
    "incidents": (["incident_id", "occurred_at", "occurred_at_local", "borough", "zip_code", "on_street_name",
                   "incident_type", "severity", "involves", "number_of_persons_injured", "number_of_persons_killed",
                   "number_of_pedestrians_injured", "number_of_pedestrians_killed", "number_of_cyclist_injured",
                   "number_of_cyclist_killed", "number_of_motorist_injured", "number_of_motorist_killed",
                   "contributing_factor", "vehicle_type", "latitude", "longitude", "data_origin", "source_dataset",
                   "source_partition", "source_row", "etl_job_id"], """
        INSERT INTO incidents (incident_id, occurred_at, occurred_at_local, borough, zip_code, street, incident_type,
            severity, involves, persons_injured, persons_killed, pedestrians_injured, pedestrians_killed,
            cyclists_injured, cyclists_killed, motorists_injured, motorists_killed, contributing_factor, vehicle_type,
            geom, data_origin, source_dataset, source_partition, source_row, etl_job_id)
        SELECT incident_id, occurred_at::timestamptz, occurred_at_local::timestamp, borough, zip_code, on_street_name,
            incident_type, severity, involves,
            number_of_persons_injured::float8::int, number_of_persons_killed::float8::int,
            number_of_pedestrians_injured::float8::int, number_of_pedestrians_killed::float8::int,
            number_of_cyclist_injured::float8::int, number_of_cyclist_killed::float8::int,
            number_of_motorist_injured::float8::int, number_of_motorist_killed::float8::int,
            contributing_factor, vehicle_type, ST_SetSRID(ST_MakePoint(longitude::float8, latitude::float8), 4326),
            data_origin, source_dataset, source_partition, source_row::int, etl_job_id
        FROM stg
        ON CONFLICT (incident_id) DO NOTHING"""),
    "road_links": (["link_id", "link_name", "borough", "geom_wkt", "data_origin", "etl_job_id"], """
        INSERT INTO road_links (link_id, link_name, borough, geom, length_m, data_origin, etl_job_id)
        SELECT link_id, link_name, borough, ST_GeomFromText(geom_wkt, 4326),
               ST_Length(ST_GeomFromText(geom_wkt, 4326)::geography), data_origin, etl_job_id
        FROM stg
        ON CONFLICT (link_id) DO UPDATE SET geom = EXCLUDED.geom, length_m = EXCLUDED.length_m"""),
    "congestion_link_daily": (["link_id", "borough", "day", "avg_speed_mph", "avg_speed_kmh", "min_speed_mph",
                               "n_valid", "n_invalid", "data_origin", "etl_job_id"], """
        INSERT INTO congestion_link_daily (link_id, day, borough, avg_speed_mph, avg_speed_kmh, min_speed_mph,
                                           n_valid, n_invalid, data_origin, etl_job_id)
        SELECT link_id, day::date, borough, avg_speed_mph::float8, avg_speed_kmh::float8, min_speed_mph::float8,
               n_valid::float8::int, n_invalid::float8::int, data_origin, etl_job_id
        FROM stg
        ON CONFLICT (link_id, day) DO NOTHING"""),
    "congestion_borough_hourly": (["borough", "hour_start", "hour_local", "avg_speed_mph", "avg_speed_kmh", "n_valid",
                                   "data_origin", "etl_job_id"], """
        INSERT INTO congestion_borough_hourly (borough, hour_start, hour_local, avg_speed_mph, avg_speed_kmh, n_valid,
                                               data_origin, etl_job_id)
        SELECT borough, hour_start::timestamptz, hour_local::timestamp, avg_speed_mph::float8, avg_speed_kmh::float8,
               n_valid::float8::int, data_origin, etl_job_id
        FROM stg
        ON CONFLICT (borough, hour_start) DO NOTHING"""),
    "weather_hourly": (["place", "lat", "lon", "observed_at", "observed_at_local", "temperature_c", "humidity_pct",
                        "precipitation_mm", "rain_mm", "snowfall_cm", "wind_kmh", "weather_code", "data_origin",
                        "etl_job_id"], """
        WITH pts AS (
            INSERT INTO weather_points (place, borough, geom)
            SELECT DISTINCT place, place, ST_SetSRID(ST_MakePoint(lon::float8, lat::float8), 4326) FROM stg
            ON CONFLICT (place) DO NOTHING RETURNING place)
        INSERT INTO weather_hourly (place, observed_at, observed_at_local, temperature_c, humidity_pct,
            precipitation_mm, rain_mm, snowfall_cm, wind_kmh, weather_code, data_origin, etl_job_id)
        SELECT place, observed_at::timestamptz, observed_at_local::timestamp, temperature_c::float8,
            humidity_pct::float8, precipitation_mm::float8, rain_mm::float8, snowfall_cm::float8, wind_kmh::float8,
            weather_code::float8::int, data_origin, etl_job_id
        FROM stg
        ON CONFLICT (place, observed_at) DO NOTHING"""),
    "aq_hourly": (["station_id", "site_name", "lat", "lon", "datum", "parameter", "observed_at", "observed_at_local",
                   "value", "unit", "value_ugm3", "data_origin", "etl_job_id"], """
        WITH st AS (
            INSERT INTO aq_stations (station_id, site_name, datum, geom)
            SELECT DISTINCT ON (station_id) station_id, site_name, datum,
                   ST_SetSRID(ST_MakePoint(lon::float8, lat::float8), 4326)
            FROM stg ORDER BY station_id
            ON CONFLICT (station_id) DO NOTHING RETURNING station_id)
        INSERT INTO aq_hourly (station_id, parameter, observed_at, observed_at_local, value, unit, value_ugm3,
                               data_origin, etl_job_id)
        SELECT station_id, parameter, observed_at::timestamptz, observed_at_local::timestamp, value::float8, unit,
               value_ugm3::float8, data_origin, etl_job_id
        FROM stg
        ON CONFLICT (station_id, parameter, observed_at) DO NOTHING"""),
}
LOAD_ORDER = ["areas", "facilities", "road_links", "incidents", "congestion_link_daily", "congestion_borough_hourly",
              "weather_hourly", "aq_hourly"]

POST_LOAD = [
    # spatial joins: assign points to neighbourhoods (GiST-accelerated ST_Within)
    """UPDATE incidents i SET nta_id = a.area_id FROM areas a
       WHERE i.nta_id IS NULL AND a.area_type = 'nta' AND ST_Within(i.geom, a.geom)""",
    # 30% of NYPD records carry no borough label: derive it from the containing neighbourhood polygon
    """UPDATE incidents i SET borough = a.borough FROM areas a
       WHERE i.borough IS NULL AND i.nta_id = a.area_id""",
    """UPDATE facilities f SET nta_id = a.area_id FROM areas a
       WHERE f.nta_id IS NULL AND a.area_type = 'nta' AND ST_Within(f.geom, a.geom)""",
    """UPDATE aq_stations s SET nta_id = a.area_id, borough = a.borough FROM areas a
       WHERE s.nta_id IS NULL AND a.area_type = 'nta' AND ST_Within(s.geom, a.geom)""",
    "ANALYZE incidents", "ANALYZE facilities", "ANALYZE areas", "ANALYZE aq_hourly", "ANALYZE weather_hourly",
]


def _copy_frame(conn, df: pd.DataFrame, columns: list[str]) -> None:
    cols = [c for c in columns if c in df.columns]
    conn.execute(f"CREATE TEMP TABLE stg ({', '.join(f'{c} text' for c in columns)}) ON COMMIT DROP")
    buf = io.StringIO()
    df[cols].to_csv(buf, header=False, index=False, na_rep="\\N")
    with conn.cursor().copy(f"COPY stg ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')") as cp:
        cp.write(buf.getvalue())


def load_table(table: str, force: bool = False) -> dict:
    columns, insert_sql = SPECS[table]
    files = sorted((config.LAKE_DIR / "clean" / table).glob("*.parquet"))
    out = {"table": table, "files": 0, "skipped": 0, "rows_in": 0, "rows_inserted": 0}
    with direct_conn(autocommit=True) as conn:
        loaded = {(r["file"], r["etl_job_id"]) for r in conn.execute(
            "SELECT file, etl_job_id FROM lake_loads WHERE table_name = %s", (table,))}
        for f in files:
            df = pd.read_parquet(f)
            if df.empty:
                continue
            job_id = str(df["etl_job_id"].iloc[0])
            if not force and (f.name, job_id) in loaded:
                out["skipped"] += 1
                continue
            t0 = time.time()
            with conn.transaction():
                _copy_frame(conn, df, columns)
                inserted = conn.execute(insert_sql).rowcount
                conn.execute("""INSERT INTO lake_loads (table_name, file, etl_job_id, rows_loaded, rows_skipped)
                                VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING""",
                             (table, f.name, job_id, inserted, len(df) - inserted))
            out["files"] += 1
            out["rows_in"] += len(df)
            out["rows_inserted"] += max(inserted, 0)
            log.info("%s <- %s: %s rows, %s inserted (%.1fs)", table, f.name, f"{len(df):,}", f"{inserted:,}",
                     time.time() - t0)
    return out


def load_quality_records() -> int:
    """Replace quality_records with the current rejected and review zones."""
    n = 0
    with direct_conn(autocommit=True) as conn, conn.transaction():
        conn.execute("TRUNCATE quality_records")
        for zone in ("rejected", "review"):
            for f in sorted((config.LAKE_DIR / zone).glob("*/*.parquet")):
                df = pd.read_parquet(f)
                if df.empty:
                    continue
                table = f.parent.name
                recs = json.loads(df.drop(columns=["reason"]).to_json(orient="records", date_format="iso"))
                rows = [(zone, table, r.get("source_dataset"), r.get("source_partition"), r.get("etl_job_id"),
                         reason, json.dumps(r)) for r, reason in zip(recs, df["reason"].astype(str))]
                with conn.cursor() as cur:
                    cur.executemany("""INSERT INTO quality_records (zone, table_name, dataset, partition, etl_job_id,
                                       reason, record) VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)""", rows)
                n += len(rows)
    return n


def run_load(tables: list[str] | None = None, force: bool = False) -> list[dict]:
    results = [load_table(t, force) for t in (tables or LOAD_ORDER)
               if (config.LAKE_DIR / "clean" / t).exists()]
    with direct_conn(autocommit=True) as conn:
        for sql in POST_LOAD:
            t0 = time.time()
            n = conn.execute(sql).rowcount
            log.info("%s ... %s rows (%.1fs)", " ".join(sql.split())[:70], n, time.time() - t0)
    results.append({"table": "quality_records", "rows_inserted": load_quality_records()})
    return results


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Load the clean lake zone into PostGIS")
    ap.add_argument("--table", action="append", choices=list(SPECS))
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")
    for r in run_load(a.table, a.force):
        print(r)
    return 0


if __name__ == "__main__":
    sys.exit(main())
