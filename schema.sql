CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY,
    accident_date DATE UNIQUE NOT NULL,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_location (
    location_key BIGSERIAL PRIMARY KEY,
    location_name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_severity (
    severity_key BIGSERIAL PRIMARY KEY,
    severity_name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS fact_accident (
    accident_id TEXT PRIMARY KEY,
    date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
    location_key BIGINT NOT NULL REFERENCES dim_location(location_key),
    severity_key BIGINT NOT NULL REFERENCES dim_severity(severity_key),
    casualties INTEGER NOT NULL,
    vehicles_involved INTEGER NOT NULL,
    source_file TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS rejected_rows (
    reject_id BIGSERIAL PRIMARY KEY,
    source_file TEXT NOT NULL,
    row_number BIGINT,
    reason TEXT NOT NULL,
    row_data JSONB NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS etl_run_log (
    run_id BIGSERIAL PRIMARY KEY,
    source_file TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    status TEXT NOT NULL,
    rows_read BIGINT NOT NULL DEFAULT 0,
    rows_loaded BIGINT NOT NULL DEFAULT 0,
    rows_rejected BIGINT NOT NULL DEFAULT 0,
    error_message TEXT
);

CREATE INDEX IF NOT EXISTS idx_fact_accident_date_key ON fact_accident(date_key);
CREATE INDEX IF NOT EXISTS idx_fact_accident_location_key ON fact_accident(location_key);
CREATE INDEX IF NOT EXISTS idx_fact_accident_severity_key ON fact_accident(severity_key);
