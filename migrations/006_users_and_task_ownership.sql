-- V3: users, session-backed ownership, and user-scoped idempotency.
--
-- Existing tasks predate authentication. They are owned by a dedicated
-- "legacy-owner" account whose password hash is invalid, so no browser can
-- log in as that user. New accounts therefore never see historical rows.
--
-- The script is written to be re-runnable on MySQL 8.4: column/index/FK
-- creation is guarded through information_schema and prepared statements.

CREATE TABLE IF NOT EXISTS users (
    id BIGINT NOT NULL AUTO_INCREMENT,
    email VARCHAR(254) NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    UNIQUE KEY uk_users_email (email)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- A locked owner for rows created before authentication existed. '!locked'
-- is not a valid Argon2id encoding and verification always fails.
INSERT INTO users (email, password_hash)
VALUES ('legacy-owner@taskflow.internal', '!locked')
ON DUPLICATE KEY UPDATE id = LAST_INSERT_ID(id);

SET @legacy_user_id := LAST_INSERT_ID();

-- ---------------------------------------------------------------------------
-- tasks.user_id
-- ---------------------------------------------------------------------------
SET @col_exists := (
    SELECT COUNT(*)
    FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'tasks'
      AND COLUMN_NAME = 'user_id'
);

SET @ddl := IF(
    @col_exists = 0,
    'ALTER TABLE tasks ADD COLUMN user_id BIGINT NULL AFTER id',
    'SELECT 1'
);
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

UPDATE tasks
SET user_id = @legacy_user_id
WHERE user_id IS NULL;

ALTER TABLE tasks
    MODIFY COLUMN user_id BIGINT NOT NULL;

SET @idx_exists := (
    SELECT COUNT(*)
    FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'tasks'
      AND INDEX_NAME = 'idx_tasks_user_id'
);
SET @ddl := IF(
    @idx_exists = 0,
    'ALTER TABLE tasks ADD KEY idx_tasks_user_id (user_id, id)',
    'SELECT 1'
);
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @fk_exists := (
    SELECT COUNT(*)
    FROM information_schema.TABLE_CONSTRAINTS
    WHERE CONSTRAINT_SCHEMA = DATABASE()
      AND TABLE_NAME = 'tasks'
      AND CONSTRAINT_NAME = 'fk_tasks_user'
      AND CONSTRAINT_TYPE = 'FOREIGN KEY'
);
SET @ddl := IF(
    @fk_exists = 0,
    'ALTER TABLE tasks ADD CONSTRAINT fk_tasks_user FOREIGN KEY (user_id) REFERENCES users (id)',
    'SELECT 1'
);
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- ---------------------------------------------------------------------------
-- idempotency_records.user_id
-- ---------------------------------------------------------------------------
SET @col_exists := (
    SELECT COUNT(*)
    FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'idempotency_records'
      AND COLUMN_NAME = 'user_id'
);
SET @ddl := IF(
    @col_exists = 0,
    'ALTER TABLE idempotency_records ADD COLUMN user_id BIGINT NULL AFTER id',
    'SELECT 1'
);
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

UPDATE idempotency_records
SET user_id = @legacy_user_id
WHERE user_id IS NULL;

ALTER TABLE idempotency_records
    MODIFY COLUMN user_id BIGINT NOT NULL;

-- The old global unique key would still collide across users.
SET @idx_exists := (
    SELECT COUNT(*)
    FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'idempotency_records'
      AND INDEX_NAME = 'uk_idempotency_key'
);
SET @ddl := IF(
    @idx_exists > 0,
    'ALTER TABLE idempotency_records DROP INDEX uk_idempotency_key',
    'SELECT 1'
);
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @idx_exists := (
    SELECT COUNT(*)
    FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'idempotency_records'
      AND INDEX_NAME = 'uk_idempotency_user_key'
);
SET @ddl := IF(
    @idx_exists = 0,
    'ALTER TABLE idempotency_records ADD UNIQUE KEY uk_idempotency_user_key (user_id, idempotency_key)',
    'SELECT 1'
);
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @fk_exists := (
    SELECT COUNT(*)
    FROM information_schema.TABLE_CONSTRAINTS
    WHERE CONSTRAINT_SCHEMA = DATABASE()
      AND TABLE_NAME = 'idempotency_records'
      AND CONSTRAINT_NAME = 'fk_idempotency_user'
      AND CONSTRAINT_TYPE = 'FOREIGN KEY'
);
SET @ddl := IF(
    @fk_exists = 0,
    'ALTER TABLE idempotency_records ADD CONSTRAINT fk_idempotency_user FOREIGN KEY (user_id) REFERENCES users (id)',
    'SELECT 1'
);
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
