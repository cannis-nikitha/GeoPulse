-- Model registry for the experimental incident-risk model.
CREATE TABLE IF NOT EXISTS ml_models (
    version      text PRIMARY KEY,
    model_name   text NOT NULL,
    created_at   timestamptz DEFAULT now(),
    is_active    boolean DEFAULT false,
    artifact     text NOT NULL,           -- path to the joblib bundle
    config       jsonb, features jsonb, metrics jsonb, periods jsonb, notes text
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_ml_models_active ON ml_models (model_name) WHERE is_active;
