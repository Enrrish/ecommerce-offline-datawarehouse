-- ==============================================================================
-- DWD 历史分区装载完成后，先重建这张维表，再计算 DWS。
-- 补入更早的分区可能改变已有用户的首活日期。先刷新维表，再重算受影响的
-- 用户日分区，让新老客、留存和 RFM 使用同一范围的历史记录。
-- ==============================================================================

USE mydb;

INSERT OVERWRITE TABLE mydb.dim_user_first_active
SELECT
    user_id,
    MIN(dt) AS first_active_date
FROM mydb.dwd_user_behavior_di
WHERE user_id IS NOT NULL      -- 缺少用户标识的事件无法归入用户维表。
GROUP BY user_id;

-- 汇总前检查维表中的用户总数和首活日期范围。
SELECT COUNT(1) AS user_cnt, MIN(first_active_date) AS min_dt, MAX(first_active_date) AS max_dt
FROM mydb.dim_user_first_active;
