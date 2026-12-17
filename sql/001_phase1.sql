CREATE TABLE IF NOT EXISTS venue_master (
    venue_code SMALLINT PRIMARY KEY CHECK (venue_code BETWEEN 1 AND 24),
    venue_name TEXT NOT NULL,
    code_source TEXT NOT NULL DEFAULT 'boatraceopenapi v1 codes.md'
);

INSERT INTO venue_master (venue_code, venue_name) VALUES
    (1, '桐生'), (2, '戸田'), (3, '江戸川'), (4, '平和島'),
    (5, '多摩川'), (6, '浜名湖'), (7, '蒲郡'), (8, '常滑'),
    (9, '津'), (10, '三国'), (11, 'びわこ'), (12, '住之江'),
    (13, '尼崎'), (14, '鳴門'), (15, '丸亀'), (16, '児島'),
    (17, '宮島'), (18, '徳山'), (19, '下関'), (20, '若松'),
    (21, '芦屋'), (22, '福岡'), (23, '唐津'), (24, '大村')
ON CONFLICT (venue_code) DO NOTHING;

CREATE TABLE IF NOT EXISTS ingestion_runs (
    run_id UUID PRIMARY KEY,
    target_date DATE NOT NULL,
    requested_at TIMESTAMPTZ NOT NULL,
    retrieved_at TIMESTAMPTZ NOT NULL,
    source_url TEXT NOT NULL,
    fetch_status TEXT NOT NULL CHECK (fetch_status IN ('success', 'failed')),
    validation_status TEXT NOT NULL CHECK (validation_status IN ('valid', 'invalid', 'unconfirmed')),
    prediction_status TEXT NOT NULL DEFAULT 'not_recorded',
    preview_validation_status TEXT NOT NULL DEFAULT 'not_recorded',
    result_validation_status TEXT NOT NULL DEFAULT 'not_recorded',
    http_status INTEGER,
    payload_sha256 CHAR(64),
    raw_payload BYTEA,
    validator_version TEXT NOT NULL DEFAULT 'unknown',
    schema_version TEXT NOT NULL DEFAULT 'unknown',
    aggregation_version TEXT NOT NULL DEFAULT 'unknown',
    raw_payload_saved BOOLEAN NOT NULL DEFAULT FALSE,
    raw_payload_size BIGINT NOT NULL DEFAULT 0,
    compressed_payload_size BIGINT NOT NULL DEFAULT 0,
    raw_payload_ref TEXT,
    raw_payload_root_ref TEXT,
    persistence_status TEXT NOT NULL DEFAULT 'not_recorded',
    CONSTRAINT ingestion_runs_prediction_state_v2 CHECK (prediction_status IN ('valid', 'invalid', 'unconfirmed', 'not_recorded')),
    CONSTRAINT ingestion_runs_preview_state_v2 CHECK (preview_validation_status IN ('valid', 'invalid', 'unconfirmed', 'not_recorded')),
    CONSTRAINT ingestion_runs_result_state_v2 CHECK (result_validation_status IN ('valid', 'invalid', 'unconfirmed', 'not_recorded')),
    CONSTRAINT ingestion_runs_persistence_state_v2 CHECK (persistence_status IN ('local_saved', 'postgres_saved', 'partial', 'failed', 'not_saved', 'not_recorded', 'unknown'))
);

ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS validator_version TEXT NOT NULL DEFAULT 'unknown';
ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS schema_version TEXT NOT NULL DEFAULT 'unknown';
ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS aggregation_version TEXT NOT NULL DEFAULT 'unknown';
ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS prediction_status TEXT NOT NULL DEFAULT 'not_recorded';
ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS preview_validation_status TEXT NOT NULL DEFAULT 'not_recorded';
ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS result_validation_status TEXT NOT NULL DEFAULT 'not_recorded';
ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS raw_payload_saved BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS raw_payload_size BIGINT NOT NULL DEFAULT 0;
ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS compressed_payload_size BIGINT NOT NULL DEFAULT 0;
ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS raw_payload_ref TEXT;
ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS raw_payload_root_ref TEXT;
ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS persistence_status TEXT NOT NULL DEFAULT 'not_recorded';
ALTER TABLE ingestion_runs ALTER COLUMN prediction_status SET DEFAULT 'not_recorded';
ALTER TABLE ingestion_runs ALTER COLUMN preview_validation_status SET DEFAULT 'not_recorded';
ALTER TABLE ingestion_runs ALTER COLUMN result_validation_status SET DEFAULT 'not_recorded';
ALTER TABLE ingestion_runs ALTER COLUMN persistence_status SET DEFAULT 'not_recorded';

-- Replace constraints from the first migration version without changing historical rows.
ALTER TABLE ingestion_runs DROP CONSTRAINT IF EXISTS ingestion_runs_prediction_status_check;
ALTER TABLE ingestion_runs DROP CONSTRAINT IF EXISTS ingestion_runs_preview_validation_status_check;
ALTER TABLE ingestion_runs DROP CONSTRAINT IF EXISTS ingestion_runs_result_validation_status_check;

DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'ingestion_runs'::regclass AND conname = 'ingestion_runs_prediction_state_v2') THEN
        ALTER TABLE ingestion_runs ADD CONSTRAINT ingestion_runs_prediction_state_v2
            CHECK (prediction_status IN ('valid', 'invalid', 'unconfirmed', 'not_recorded')) NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'ingestion_runs'::regclass AND conname = 'ingestion_runs_preview_state_v2') THEN
        ALTER TABLE ingestion_runs ADD CONSTRAINT ingestion_runs_preview_state_v2
            CHECK (preview_validation_status IN ('valid', 'invalid', 'unconfirmed', 'not_recorded')) NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'ingestion_runs'::regclass AND conname = 'ingestion_runs_result_state_v2') THEN
        ALTER TABLE ingestion_runs ADD CONSTRAINT ingestion_runs_result_state_v2
            CHECK (result_validation_status IN ('valid', 'invalid', 'unconfirmed', 'not_recorded')) NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'ingestion_runs'::regclass AND conname = 'ingestion_runs_persistence_state_v2') THEN
        ALTER TABLE ingestion_runs ADD CONSTRAINT ingestion_runs_persistence_state_v2
            CHECK (persistence_status IN ('local_saved', 'postgres_saved', 'partial', 'failed', 'not_saved', 'not_recorded', 'unknown')) NOT VALID;
    END IF;
END $$;

ALTER TABLE ingestion_runs VALIDATE CONSTRAINT ingestion_runs_prediction_state_v2;
ALTER TABLE ingestion_runs VALIDATE CONSTRAINT ingestion_runs_preview_state_v2;
ALTER TABLE ingestion_runs VALIDATE CONSTRAINT ingestion_runs_result_state_v2;
ALTER TABLE ingestion_runs VALIDATE CONSTRAINT ingestion_runs_persistence_state_v2;

CREATE TABLE IF NOT EXISTS venue_acquisition_history (
    history_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES ingestion_runs(run_id),
    venue_code SMALLINT NOT NULL REFERENCES venue_master(venue_code),
    target_date DATE NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    daily_json_fetch_status TEXT NOT NULL CHECK (daily_json_fetch_status IN ('not_attempted', 'success', 'failed')),
    json_presence TEXT NOT NULL CHECK (json_presence IN ('present', 'absent', 'not_observed')),
    data_status TEXT NOT NULL CHECK (data_status IN ('not_attempted', 'fetch_failed', 'json_absent', 'success', 'invalid')),
    validation_status TEXT NOT NULL CHECK (validation_status IN ('valid', 'invalid', 'unconfirmed')),
    calendar_status TEXT NOT NULL CHECK (calendar_status IN ('scheduled', 'no_event', 'unconfirmed')),
    race_count INTEGER CHECK (race_count IS NULL OR race_count >= 0),
    calendar_source TEXT,
    calendar_evidence TEXT,
    UNIQUE (run_id, venue_code)
);

-- Rename the legacy per-venue column without rewriting or discarding its recorded values.
-- If both columns exist, stop instead of guessing which history should be authoritative.
DO $$
DECLARE
    has_legacy_fetch_status BOOLEAN;
    has_daily_json_fetch_status BOOLEAN;
BEGIN
    SELECT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = current_schema()
          AND table_name = 'venue_acquisition_history'
          AND column_name = 'fetch_status'
    ) INTO has_legacy_fetch_status;
    SELECT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = current_schema()
          AND table_name = 'venue_acquisition_history'
          AND column_name = 'daily_json_fetch_status'
    ) INTO has_daily_json_fetch_status;

    IF has_legacy_fetch_status AND has_daily_json_fetch_status THEN
        RAISE EXCEPTION 'Both venue fetch-status columns exist; reconcile them before migration';
    ELSIF has_legacy_fetch_status THEN
        ALTER TABLE venue_acquisition_history
            RENAME COLUMN fetch_status TO daily_json_fetch_status;
    ELSIF NOT has_daily_json_fetch_status THEN
        RAISE EXCEPTION
            'Neither legacy fetch_status nor daily_json_fetch_status exists; reconcile the schema before migration';
    END IF;
END $$;

COMMENT ON COLUMN venue_acquisition_history.daily_json_fetch_status IS
    'Status of the single daily JSON request for this run; venue-level state is stored in json_presence and data_status.';

CREATE INDEX IF NOT EXISTS venue_history_by_target
    ON venue_acquisition_history (target_date, venue_code, observed_at DESC);

CREATE TABLE IF NOT EXISTS validation_findings (
    finding_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES ingestion_runs(run_id),
    scope TEXT NOT NULL CHECK (scope IN ('file', 'race', 'field')),
    severity TEXT NOT NULL,
    code TEXT NOT NULL,
    field_path TEXT NOT NULL,
    message TEXT NOT NULL,
    venue_code SMALLINT REFERENCES venue_master(venue_code),
    race_number SMALLINT,
    expected_type TEXT,
    actual_type TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT validation_findings_severity_check
        CHECK (severity IN ('error', 'unconfirmed', 'info'))
);

-- Replace the legacy severity check without changing append-only finding rows.
ALTER TABLE validation_findings DROP CONSTRAINT IF EXISTS validation_findings_severity_check;
ALTER TABLE validation_findings
    ADD CONSTRAINT validation_findings_severity_check
    CHECK (severity IN ('error', 'unconfirmed', 'info')) NOT VALID;
ALTER TABLE validation_findings VALIDATE CONSTRAINT validation_findings_severity_check;

CREATE OR REPLACE FUNCTION reject_phase1_history_mutation()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Phase 1 history is append-only';
END;
$$;

DROP TRIGGER IF EXISTS ingestion_runs_immutable ON ingestion_runs;
CREATE TRIGGER ingestion_runs_immutable
BEFORE UPDATE OR DELETE ON ingestion_runs
FOR EACH ROW EXECUTE FUNCTION reject_phase1_history_mutation();

DROP TRIGGER IF EXISTS venue_history_immutable ON venue_acquisition_history;
CREATE TRIGGER venue_history_immutable
BEFORE UPDATE OR DELETE ON venue_acquisition_history
FOR EACH ROW EXECUTE FUNCTION reject_phase1_history_mutation();

DROP TRIGGER IF EXISTS validation_findings_immutable ON validation_findings;
CREATE TRIGGER validation_findings_immutable
BEFORE UPDATE OR DELETE ON validation_findings
FOR EACH ROW EXECUTE FUNCTION reject_phase1_history_mutation();
