-- Ask GeoPulse query log (every question, its interpretation and outcome).
CREATE TABLE IF NOT EXISTS nlq_log (
    id bigserial PRIMARY KEY,
    asked_at timestamptz DEFAULT now(),
    question text NOT NULL,
    intent text, slots jsonb, status text NOT NULL, row_count int, elapsed_ms numeric, engine text,
    flagged_injection boolean DEFAULT false
);
