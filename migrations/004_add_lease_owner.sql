-- 为任务增加租约持有者，便于故障接管实验与线上排查。
-- 可重复执行：MySQL 不支持 ADD COLUMN IF NOT EXISTS，使用 information_schema 判断。
SET @col_exists := (
    SELECT COUNT(*)
    FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'tasks'
      AND COLUMN_NAME = 'lease_owner'
);

SET @ddl := IF(
    @col_exists = 0,
    'ALTER TABLE tasks ADD COLUMN lease_owner VARCHAR(128) NULL AFTER lease_expires_at',
    'SELECT 1'
);

PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
