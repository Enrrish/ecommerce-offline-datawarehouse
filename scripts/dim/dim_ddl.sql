USE mydb;

-- 每个用户一行，首活日由 DWD 已入仓的完整历史确定。
-- 将 MIN(dt) 的计算结果持久化，DWS、留存和 RFM 共用，避免各自扫描明细重算。
DROP TABLE IF EXISTS dim_user_first_active;
CREATE TABLE IF NOT EXISTS dim_user_first_active (
    user_id            BIGINT COMMENT '用户ID',
    first_active_date  STRING COMMENT '数据范围内首次活跃日期 yyyy-MM-dd'
)
COMMENT '用户首活日维表'
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');
