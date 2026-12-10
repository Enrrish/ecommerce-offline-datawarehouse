# ODS 贴源层

保存按业务日期拆分的原始行为。当前 Spark 入口在运行目录拆分文件，并通过 `MSCK REPAIR TABLE` 登记分区。

| 文件或子目录 | 用途 |
| --- | --- |
| [ods_ddl.sql](ods_ddl.sql) | 创建 `mydb` 和 `ods_user_behavior_di` 外部表，定义 CSV 读取方式与 `dt` 分区，通过 `ods_location` 接收数据目录。 |
| [ods_add_partition.sql](ods_add_partition.sql) | 供历史 Hive 流程登记指定日期的 ODS 分区，并查询分区行数。 |
| [ods_load.sh](ods_load.sh) | 历史 Hive/HDFS 流程的装载入口，将日文件上传到 HDFS，登记分区并与拆分清单逐日核对行数。 |
| [split_source.sh](split_source.sh) | 历史装载流程的 CSV 拆分工具，按日期输出无表头日文件和行数清单。 |
