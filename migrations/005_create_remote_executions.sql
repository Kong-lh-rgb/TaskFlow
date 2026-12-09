-- Remote deep-research execution binding.
-- One TaskFlow task maps to exactly one stable remote execution_id.
-- Re-claims after lease expiry reuse this row; they must not create a new
-- remote research job.
CREATE TABLE IF NOT EXISTS remote_executions (
    execution_id VARCHAR(64) NOT NULL,
    task_id BIGINT NOT NULL,
    node_id VARCHAR(128) NOT NULL,
    query_hash CHAR(64) NOT NULL,
    report_type VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    report_path VARCHAR(512) NULL,
    report_sha256 CHAR(64) NULL,
    report_bytes BIGINT NULL,
    error TEXT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (execution_id),
    UNIQUE KEY uk_remote_executions_task (task_id),
    KEY idx_remote_executions_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
  COLLATE=utf8mb4_0900_ai_ci;
