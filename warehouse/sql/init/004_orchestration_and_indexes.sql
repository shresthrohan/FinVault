-- FinVault Phase 5: Pipeline Run & Task Execution Metadata Tables

CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    run_id VARCHAR(64) PRIMARY KEY,
    dag_id VARCHAR(64) NOT NULL,
    triggered_by VARCHAR(32) NOT NULL DEFAULT 'manual',
    input_dir TEXT NOT NULL,
    is_incremental BOOLEAN NOT NULL DEFAULT FALSE,
    status VARCHAR(32) NOT NULL CHECK (
        status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'PARTIALLY_SUCCEEDED', 'FAILED')
    ),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    duration_seconds NUMERIC(10, 3),
    rows_received INTEGER NOT NULL DEFAULT 0,
    rows_accepted INTEGER NOT NULL DEFAULT 0,
    rows_rejected INTEGER NOT NULL DEFAULT 0,
    error_summary TEXT
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_started_at
    ON meta.pipeline_runs (started_at DESC);

CREATE TABLE IF NOT EXISTS meta.pipeline_task_runs (
    task_run_id BIGSERIAL PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL REFERENCES meta.pipeline_runs(run_id) ON DELETE CASCADE,
    task_id VARCHAR(64) NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1,
    status VARCHAR(32) NOT NULL CHECK (
        status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'PARTIALLY_SUCCEEDED', 'FAILED', 'SKIPPED')
    ),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    duration_seconds NUMERIC(10, 3),
    log_output TEXT NOT NULL DEFAULT '',
    UNIQUE (run_id, task_id, attempt)
);

CREATE INDEX IF NOT EXISTS idx_pipeline_task_runs_run_id
    ON meta.pipeline_task_runs (run_id, task_run_id ASC);
