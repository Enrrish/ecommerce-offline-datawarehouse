USE mydb;

-- 每个用户一行，保存该用户在已入仓 DWD 历史中的最早活跃日。
-- 持久化 MIN(dt) 后，DWS 用户日表、留存和 RFM 可以使用同一首活日期，
-- 避免各个下游分别扫描和聚合事件明细。
DROP TABLE IF EXISTS dim_user_first_active;
CREATE TABLE IF NOT EXISTS dim_user_first_active (
    user_id            BIGINT COMMENT '用户ID',
    first_active_date  STRING COMMENT '数据范围内首次活跃日期 yyyy-MM-dd'
)
COMMENT '用户首活日维表'
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');
