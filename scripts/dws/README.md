# DWS 主题汇总层

分别以用户 × 日、商品 × 日汇总浏览、加购、购买次数与成交金额。当前 Spark 整月回放使用批量补数 SQL。

| 文件或子目录 | 用途 |
| --- | --- |
| [dws_ddl.sql](dws_ddl.sql) | 创建分区 ORC 用户日表和商品日表。 |
| [dws_etl_day.sql](dws_etl_day.sql) | 读取指定 DWD 日期分区，生成当日用户和商品汇总。用户汇总关联首活日维表。 |
| [dws_backfill.sql](dws_backfill.sql) | 按日期批量汇总历史事件，以动态分区写入两张 DWS 表。 |
| [dws_load.sh](dws_load.sh) | 历史 Hive 流程的 DWS 装载及核对入口，按需刷新首活维表，并核对订单数、GMV 与抽样行数。 |
