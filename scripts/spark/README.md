# Spark 单节点运行与实验

当前项目的运行入口。Spark SQL 管理五层建表、分区写入和计算，Hive Metastore 保存表和分区信息。复跑命令见 [项目 README](../../README.md#快速复现)。

| 文件或子目录 | 用途 |
| --- | --- |
| [single_node.sh](single_node.sh) | 启动或停止同一节点上的 Spark Master 和 Worker。 |
| [run.py](run.py) | 拆分输入、创建独立仓库、运行五层 SQL、校验数据并导出看板。可覆盖 AQE 和初始 Shuffle 分区数。 |
| [validate.sql](validate.sql) | 按日核对订单数和成交金额，检查漏斗人数及日期，并核对 RFM 和首活维表的用户总数。 |
| [requirements.txt](requirements.txt) | 固定 Spark 批处理和实验所需的 PySpark 版本。 |
| [partition_pruning.py](partition_pruning.py) | 在已有 DWD 表上对比两种日期过滤写法，保存执行计划、文件扫描指标和任务输入字节。 |
| [benchmark_aqe.py](benchmark_aqe.py) | 固定同一套 SQL 与输入，重复回放以对比 AQE 开关和初始 Shuffle 分区数，核对七类报表并汇总事件日志指标。 |
