-- ==============================================================================
-- dim_user_first_active.sql —— 重建用户首活日维表
-- 在 DWD 历史数据入仓后、DWS 汇总之前执行。
--
-- 只在两种时机跑：
--   1) 首次建仓
--   2) 新增了月份/补了历史更早的数据之后
-- 首活日必须覆盖所有已入仓事件。新增日期或补入更早历史时先刷新维表，
-- 再重算受影响的用户日分区，保证新老客、留存和 RFM 使用同一首活日。
-- ==============================================================================

USE mydb;

INSERT OVERWRITE TABLE mydb.dim_user_first_active
SELECT
    user_id,
    MIN(dt) AS first_active_date
FROM mydb.dwd_user_behavior_di
WHERE user_id IS NOT NULL      -- 防御：NULL 用户无法归属，且会在维表里形成一条垃圾记录
GROUP BY user_id;

-- 自检
SELECT COUNT(1) AS user_cnt, MIN(first_active_date) AS min_dt, MAX(first_active_date) AS max_dt
FROM mydb.dim_user_first_active;
