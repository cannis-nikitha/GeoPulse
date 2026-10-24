-- Spark job metadata and benchmark results.

CREATE TABLE IF NOT EXISTS spark_jobs (
    job_id          text PRIMARY KEY,
    job_name        text NOT NULL,
    status          text NOT NULL,           -- RUNNING | SUCCESS | EMPTY_INPUT | FAILED
    master          text,
    workers         int,                     -- executors that registered (1 for local mode)
    cores           int,
    partitions      int,
    input_uri       text,
    output_uri      text,
    input_rows      bigint,
    output_rows     bigint,
    config          jsonb,
    error           text,
    submitted_at    timestamptz DEFAULT now(),
    started_at      timestamptz,
    completed_at    timestamptz,
    duration_s      numeric
);
CREATE INDEX IF NOT EXISTS ix_spark_jobs_name ON spark_jobs (job_name, started_at DESC);

CREATE TABLE IF NOT EXISTS benchmark_runs (
    run_id          text NOT NULL,
    task            text NOT NULL,           -- aggregation | hotspot_grid | area_time_join
    engine          text NOT NULL,           -- pandas | spark
    mode            text NOT NULL,           -- single-process | local[N] | standalone
    workers         int, cores int, partitions int,
    dataset_rows    bigint,
    replication     int,                     -- 1 = real rows only; >1 = real rows repeated (documented)
    repeat_index    int,
    seconds         double precision,
    rows_per_s      double precision,
    output_rows     bigint,
    environment     jsonb,
    created_at      timestamptz DEFAULT now(),
    PRIMARY KEY (run_id, task, engine, mode, partitions, dataset_rows, repeat_index)
);
