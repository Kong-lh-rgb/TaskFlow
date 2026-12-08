-- 业务幂等示例：积分账户 + 已执行积分操作。
-- task_id 是业务操作 ID：同一任务重复执行时，point_operations 的唯一键阻止二次加积分。
-- 可重复执行：不会修改已有数据。
CREATE TABLE IF NOT EXISTS point_accounts (
    id BIGINT NOT NULL,
    points BIGINT NOT NULL DEFAULT 0,
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS point_operations (
    task_id BIGINT NOT NULL,
    account_id BIGINT NOT NULL,
    amount BIGINT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    -- 业务操作 ID 唯一：同一 task_id 只能生效一次
    PRIMARY KEY (task_id),
    KEY idx_point_operations_account (account_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
