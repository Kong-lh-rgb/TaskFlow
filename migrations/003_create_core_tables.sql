-- 任务与 Transactional Outbox 核心表。
-- 可重复执行：全新 MySQL 数据卷初始化时会按文件名顺序执行。
CREATE TABLE IF NOT EXISTS tasks (
    id BIGINT NOT NULL AUTO_INCREMENT,
    name VARCHAR(255) NOT NULL,
    description TEXT,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    attempt INT NOT NULL DEFAULT '0',
    lease_expires_at DATETIME(6) DEFAULT NULL,
    max_attempts INT NOT NULL DEFAULT '3',
    next_run_at DATETIME(6) DEFAULT NULL,
    result TEXT,
    PRIMARY KEY (id),
    KEY idx_tasks_status_id (status, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS outbox_events (
    id BIGINT NOT NULL AUTO_INCREMENT,
    task_id BIGINT NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    published_at DATETIME(6) DEFAULT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    KEY idx_outbox_pending (published_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
