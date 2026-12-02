-- ==============================================================================
-- dws_ddl.sql —— DWS 汇总层建表
-- 执行：hive -f dws_ddl.sql
--
-- DWS 与 DWD 的分界：
--   DWD 是"一行一次行为"（明细），谁都能查，但查指标要自己写聚合；
--   DWS 是"一行一个主题粒度"（汇总），把最常用的聚合固化下来，
--       并且——这一层开始引入"业务口径"，必须写进注释。
--
-- 本层两张表：
--   dws_user_action_day     用户 × 天
--   dws_product_action_day  商品 × 天
-- ==============================================================================

USE mydb;

-- ------------------------------------------------------------------------------
-- 表1：用户日行为汇总
-- 粒度：user_id × dt，一天一个用户一行
-- ------------------------------------------------------------------------------
DROP TABLE IF EXISTS dws_user_action_day;
CREATE TABLE IF NOT EXISTS dws_user_action_day (
    user_id            BIGINT        COMMENT '用户ID',
    view_cnt           BIGINT        COMMENT '当日浏览次数（PV，同人多次累加）',
    cart_cnt           BIGINT        COMMENT '当日加购次数',
    purchase_cnt       BIGINT        COMMENT '当日购买次数',
    total_gmv          DECIMAL(12,2) COMMENT '当日成交金额 = SUM(price) of purchase 事件。注意：源数据无 quantity 字段，因此严格含义是"成交单价之和"，不是含件数的商品交易总额',
    first_active_date  STRING        COMMENT '用户首次活跃日期（来自 dim_user_first_active）',
    is_new_user        TINYINT       COMMENT '是否新用户 1=当日为首次活跃 0=老用户'
)
COMMENT '用户日行为汇总表'
PARTITIONED BY (dt STRING COMMENT '业务日期 yyyy-MM-dd')
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');

-- ------------------------------------------------------------------------------
-- 表2：商品日行为汇总
-- 粒度：product_id × dt，一天一个商品一行
-- 维度属性取"当天事件里的值"（日快照），不做全期回填：
--   同一商品在 30 天内可能有 100 个换过品牌，日快照能保留变更痕迹，
--   全期最新值会让历史报表"回溯变形"（今天改了品牌，昨天报表也跟着变）。
-- ------------------------------------------------------------------------------
DROP TABLE IF EXISTS dws_product_action_day;
CREATE TABLE IF NOT EXISTS dws_product_action_day (
    product_id     BIGINT        COMMENT '商品ID',
    category_id    BIGINT        COMMENT '分类ID（取当天事件中的值，MAX 忽略 NULL）',
    category_code  STRING        COMMENT '分类代码（取当天事件中的值，可能为 NULL，源数据 31% 缺失）',
    brand          STRING        COMMENT '品牌（取当天事件中的值，可能为 NULL，源数据 13% 缺失）',
    view_cnt       BIGINT        COMMENT '当日浏览次数',
    cart_cnt       BIGINT        COMMENT '当日加购次数',
    purchase_cnt   BIGINT        COMMENT '当日购买次数',
    total_gmv      DECIMAL(12,2) COMMENT '当日成交金额 = SUM(price) of purchase 事件（无 quantity，同用户表口径）'
)
COMMENT '商品日行为汇总表'
PARTITIONED BY (dt STRING COMMENT '业务日期 yyyy-MM-dd')
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');

SHOW TABLES;
