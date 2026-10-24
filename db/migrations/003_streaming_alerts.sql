-- Streaming events, alerts (deduplicated by alert_key), sensor freshness and surge baselines.

CREATE TABLE IF NOT EXISTS stream_events (
    event_id     text PRIMARY KEY,                -- duplicates from replays are ignored (ON CONFLICT)
    event_type   text NOT NULL CHECK (event_type IN ('incident', 'pollution', 'weather')),
    data_origin  text NOT NULL CHECK (data_origin IN ('REAL', 'SIMULATED')),
    data_mode    text NOT NULL CHECK (data_mode IN ('HISTORICAL_REPLAY', 'SIMULATED')),
    event_time   timestamptz NOT NULL,
    entity_id    text NOT NULL,
    area_id      text,
    geom         geometry(Point, 4326),
    payload      jsonb,
    kafka_topic  text, kafka_partition int, kafka_offset bigint,
    ingested_at  timestamptz DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_stream_events_time ON stream_events (event_type, event_time DESC);

CREATE TABLE IF NOT EXISTS stream_rejects (
    id bigserial PRIMARY KEY, reason text, payload text, kafka_topic text, kafka_offset bigint,
    received_at timestamptz DEFAULT now()
);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id     bigserial PRIMARY KEY,
    alert_key    text NOT NULL UNIQUE,            -- rule|entity|window (or event) -> one alert only
    rule         text NOT NULL,
    severity     text NOT NULL CHECK (severity IN ('info', 'warning', 'critical')),
    entity_id    text, area_id text,
    window_start timestamptz, window_end timestamptz, event_time timestamptz,
    value        double precision, threshold double precision,
    message      text NOT NULL,
    data_origin  text NOT NULL, data_mode text NOT NULL,
    geom         geometry(Point, 4326),
    created_at   timestamptz DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_alerts_rule_time ON alerts (rule, created_at DESC);

CREATE TABLE IF NOT EXISTS sensor_status (
    sensor_id text PRIMARY KEY, sensor_type text, last_event_time timestamptz, stale boolean DEFAULT false,
    data_mode text, updated_at timestamptz DEFAULT now()
);

CREATE TABLE IF NOT EXISTS incident_baselines (
    area_id text PRIMARY KEY REFERENCES areas(area_id),
    mean_per_hour double precision, sd_per_hour double precision, hours bigint, incidents bigint,
    period_start timestamp, period_end timestamp, method text, computed_at timestamptz DEFAULT now()
);
