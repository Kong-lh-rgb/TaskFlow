-- 仅用于性能基准测试的低风险观测设施。
--
-- tasks 表本身没有 started_at / completed_at，而端到端延迟和排队等待
-- 需要高精度状态变更时间。这里用触发器把状态变更记录到独立表，
-- 不修改 TaskFlow 业务代码，也不参与任务调度决策。
--
-- 该文件可重复执行；压测结束后可执行：
--   DROP TRIGGER IF EXISTS bench_tasks_ai;
--   DROP TRIGGER IF EXISTS bench_tasks_au;
-- 事件表 bench_task_transitions 保留为原始数据。

CREATE TABLE IF NOT EXISTS bench_task_transitions (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    task_id BIGINT NOT NULL,
    old_status VARCHAR(32) NOT NULL DEFAULT '',
    new_status VARCHAR(32) NOT NULL,
    at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    KEY idx_bench_transitions_task (task_id, id),
    KEY idx_bench_transitions_status (new_status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
  COLLATE=utf8mb4_0900_ai_ci;

DROP TRIGGER IF EXISTS bench_tasks_ai;
DROP TRIGGER IF EXISTS bench_tasks_au;

DELIMITER //

CREATE TRIGGER bench_tasks_ai
AFTER INSERT ON tasks
FOR EACH ROW
BEGIN
    INSERT INTO bench_task_transitions
        (task_id, old_status, new_status, at)
    VALUES
        (NEW.id, '', 'created', NOW(6));
END//

CREATE TRIGGER bench_tasks_au
AFTER UPDATE ON tasks
FOR EACH ROW
BEGIN
    IF NEW.status <> OLD.status THEN
        INSERT INTO bench_task_transitions
            (task_id, old_status, new_status, at)
        VALUES
            (NEW.id, OLD.status, NEW.status, NOW(6));
    END IF;
END//

DELIMITER ;
