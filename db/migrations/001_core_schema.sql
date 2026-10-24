-- GeoPulse smart-city schema (PostgreSQL 16 + PostGIS 3.4). SRID 4326 (WGS-84) everywhere.
-- Geometry columns use GiST indexes; radius queries use geography expression indexes so
-- distances are in metres on the spheroid.

CREATE EXTENSION IF NOT EXISTS postgis;

-- ---------------------------------------------------------------- operations / provenance
CREATE TABLE IF NOT EXISTS ingestion_batches (
    batch_id            text PRIMARY KEY,
    dataset             text NOT NULL,
    title               text,
    category            text,
    data_origin         text NOT NULL CHECK (data_origin IN ('REAL', 'SIMULATED')),
    publisher           text,
    license             text,
    source_url          text,
    status              text NOT NULL,
    partitions_total    int, partitions_fetched int, partitions_skipped int, partitions_failed int,
    rows_fetched        bigint, rows_total_in_raw bigint,
    errors              jsonb,
    started_at          timestamptz, completed_at timestamptz, duration_seconds numeric
);
CREATE INDEX IF NOT EXISTS ix_ingestion_batches_dataset ON ingestion_batches (dataset, started_at DESC);

CREATE TABLE IF NOT EXISTS etl_jobs (
    job_id              text PRIMARY KEY,
    job_type            text NOT NULL,
    status              text NOT NULL,
    started_at          timestamptz, completed_at timestamptz, duration_seconds numeric,
    totals              jsonb,
    partitions_processed int, partitions_failed int, partitions_skipped int,
    errors              jsonb
);

CREATE TABLE IF NOT EXISTS etl_job_steps (
    job_id      text REFERENCES etl_jobs(job_id) ON DELETE CASCADE,
    dataset     text, partition text, table_name text, status text,
    input_rows  bigint, accepted bigint, rejected bigint, review bigint, duplicates bigint,
    reasons     jsonb, steps jsonb, seconds numeric, error text,
    PRIMARY KEY (job_id, dataset, partition)
);

CREATE TABLE IF NOT EXISTS lake_loads (
    table_name  text, file text, etl_job_id text, rows_loaded bigint, rows_skipped bigint,
    loaded_at   timestamptz DEFAULT now(),
    PRIMARY KEY (table_name, file, etl_job_id)
);

CREATE TABLE IF NOT EXISTS quality_records (            -- rejected and needs-review rows
    id          bigserial PRIMARY KEY,
    zone        text NOT NULL CHECK (zone IN ('rejected', 'review')),
    table_name  text NOT NULL, dataset text NOT NULL, partition text, etl_job_id text,
    reason      text, record jsonb
);
CREATE INDEX IF NOT EXISTS ix_quality_records ON quality_records (table_name, zone, reason);

-- ---------------------------------------------------------------- geography
CREATE TABLE IF NOT EXISTS areas (
    area_id     text PRIMARY KEY,
    area_type   text NOT NULL CHECK (area_type IN ('borough', 'nta', 'custom')),
    name        text NOT NULL,
    borough     text,
    nta_type    text,
    geom        geometry(MultiPolygon, 4326) NOT NULL,
    area_km2    double precision,
    data_origin text NOT NULL DEFAULT 'REAL', source_dataset text, etl_job_id text
);
CREATE INDEX IF NOT EXISTS gx_areas_geom ON areas USING gist (geom);
CREATE INDEX IF NOT EXISTS ix_areas_type ON areas (area_type);

-- ---------------------------------------------------------------- incidents
CREATE TABLE IF NOT EXISTS incidents (
    incident_id         text PRIMARY KEY,
    occurred_at         timestamptz NOT NULL,
    occurred_at_local   timestamp NOT NULL,
    borough             text,
    nta_id              text REFERENCES areas(area_id),
    zip_code            text,
    street              text,
    incident_type       text NOT NULL,
    severity            text NOT NULL CHECK (severity IN ('property_damage', 'injury', 'fatal')),
    involves            text,
    persons_injured     int, persons_killed int,
    pedestrians_injured int, pedestrians_killed int,
    cyclists_injured    int, cyclists_killed int,
    motorists_injured   int, motorists_killed int,
    contributing_factor text, vehicle_type text,
    geom                geometry(Point, 4326) NOT NULL,
    data_origin         text NOT NULL, source_dataset text, source_partition text, source_row int, etl_job_id text
);
CREATE INDEX IF NOT EXISTS gx_incidents_geom ON incidents USING gist (geom);
CREATE INDEX IF NOT EXISTS gx_incidents_geog ON incidents USING gist ((geom::geography));
CREATE INDEX IF NOT EXISTS ix_incidents_time ON incidents (occurred_at);
CREATE INDEX IF NOT EXISTS ix_incidents_nta_time ON incidents (nta_id, occurred_at);
CREATE INDEX IF NOT EXISTS ix_incidents_severity ON incidents (severity);

-- ---------------------------------------------------------------- roads and congestion
CREATE TABLE IF NOT EXISTS road_links (
    link_id     text PRIMARY KEY,
    link_name   text, borough text,
    geom        geometry(LineString, 4326) NOT NULL,
    length_m    double precision,
    data_origin text NOT NULL DEFAULT 'REAL', etl_job_id text
);
CREATE INDEX IF NOT EXISTS gx_road_links_geom ON road_links USING gist (geom);

CREATE TABLE IF NOT EXISTS congestion_link_daily (
    link_id text, day date, borough text,
    avg_speed_mph double precision, avg_speed_kmh double precision, min_speed_mph double precision,
    n_valid int, n_invalid int,
    data_origin text NOT NULL DEFAULT 'REAL', etl_job_id text,
    PRIMARY KEY (link_id, day)
);
CREATE INDEX IF NOT EXISTS ix_cong_link_day ON congestion_link_daily (day);

CREATE TABLE IF NOT EXISTS congestion_borough_hourly (
    borough text, hour_start timestamptz, hour_local timestamp,
    avg_speed_mph double precision, avg_speed_kmh double precision, n_valid int,
    data_origin text NOT NULL DEFAULT 'REAL', etl_job_id text,
    PRIMARY KEY (borough, hour_start)
);

-- ---------------------------------------------------------------- weather
CREATE TABLE IF NOT EXISTS weather_points (
    place text PRIMARY KEY, borough text, geom geometry(Point, 4326) NOT NULL
);
CREATE TABLE IF NOT EXISTS weather_hourly (
    place text REFERENCES weather_points(place), observed_at timestamptz, observed_at_local timestamp,
    temperature_c double precision, humidity_pct double precision, precipitation_mm double precision,
    rain_mm double precision, snowfall_cm double precision, wind_kmh double precision, weather_code int,
    data_origin text NOT NULL DEFAULT 'REAL', etl_job_id text,
    PRIMARY KEY (place, observed_at)
);
CREATE INDEX IF NOT EXISTS ix_weather_time ON weather_hourly (observed_at);

-- ---------------------------------------------------------------- air quality
CREATE TABLE IF NOT EXISTS aq_stations (
    station_id text PRIMARY KEY, site_name text, borough text, nta_id text REFERENCES areas(area_id),
    datum text, geom geometry(Point, 4326) NOT NULL, data_origin text NOT NULL DEFAULT 'REAL'
);
CREATE INDEX IF NOT EXISTS gx_aq_stations_geom ON aq_stations USING gist (geom);

CREATE TABLE IF NOT EXISTS aq_hourly (
    station_id text REFERENCES aq_stations(station_id), parameter text, observed_at timestamptz,
    observed_at_local timestamp, value double precision, unit text, value_ugm3 double precision,
    data_origin text NOT NULL DEFAULT 'REAL', etl_job_id text,
    PRIMARY KEY (station_id, parameter, observed_at)
);
CREATE INDEX IF NOT EXISTS ix_aq_time ON aq_hourly (parameter, observed_at);

-- ---------------------------------------------------------------- facilities
CREATE TABLE IF NOT EXISTS facilities (
    facility_id text PRIMARY KEY, name text NOT NULL,
    facility_type text NOT NULL CHECK (facility_type IN ('hospital', 'clinic', 'firehouse')),
    capabilities text,            -- exactly as stated by the source register; nothing inferred
    address text, zip text, phone text, borough text, ownership_type text, operator_name text,
    nta_id text REFERENCES areas(area_id),
    geom geometry(Point, 4326) NOT NULL,
    data_origin text NOT NULL DEFAULT 'REAL', source_dataset text, etl_job_id text
);
CREATE INDEX IF NOT EXISTS gx_facilities_geom ON facilities USING gist (geom);
CREATE INDEX IF NOT EXISTS gx_facilities_geog ON facilities USING gist ((geom::geography));
CREATE INDEX IF NOT EXISTS ix_facilities_type ON facilities (facility_type);
