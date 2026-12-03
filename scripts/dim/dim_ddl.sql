USE mydb;

-- Store one row per user with their earliest observed date in the loaded DWD history.
-- Persisting MIN(dt) lets DWS, retention, and RFM share the same first-active
-- date without each consumer scanning and aggregating the event history.
DROP TABLE IF EXISTS dim_user_first_active;
CREATE TABLE IF NOT EXISTS dim_user_first_active (
    user_id            BIGINT COMMENT '用户ID',
    first_active_date  STRING COMMENT '数据范围内首次活跃日期 yyyy-MM-dd'
)
COMMENT '用户首活日维表'
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');
