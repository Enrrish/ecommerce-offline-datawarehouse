# ADS 报表应用层

从 DWS 与 DIM 生成交易概览、漏斗、留存、商品榜、品类、品牌和 RFM。当前 Spark 回放执行历史日报、留存和 RFM SQL，由 Spark 入口统一导出。

| 文件或子目录 | 用途 |
| --- | --- |
| [ads_ddl.sql](ads_ddl.sql) | 定义七张 ADS 表及各自的业务粒度、字段和日期分区。 |
| [ads_etl_day.sql](ads_etl_day.sql) | 覆盖写入指定业务日期的五张日报。漏斗复用用户日表计算行为人数和新老客指标。 |
| [ads_backfill.sql](ads_backfill.sql) | 批量生成五张日报，按日期动态写入，适用于整月历史回放。 |
| [ads_retention.sql](ads_retention.sql) | 按首活日期计算第 1、3、7、15、30 日留存，观察期不足的结果保留 NULL。 |
| [ads_rfm.sql](ads_rfm.sql) | 生成按统计截止日分区的用户价值快照，按 R、F、M 划分购买用户并单列未购买用户。 |
| [ads_load.sh](ads_load.sh) | 历史 Hive 流程的 ADS 装载入口，运行日报、留存及 RFM，并执行报表校验。 |
| [ads_export.sh](ads_export.sh) | 历史 Hive 导出入口，将七类报表及运行元信息写成看板使用的 JSON 和 JavaScript。 |
