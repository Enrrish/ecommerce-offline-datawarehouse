# Spark on Hive 单机操作记录

每次部署、建模调整或数据回放在此按日期新增记录，注明改动文件、执行环境、验证结果和日志位置。README 同步当前架构与运行方式。

## 2026 年 12 月 2 日 · 单机迁移

2026 年 12 月 2 日，在 VMware 虚拟机 `hadoop1` 上部署 Spark 3.5.8 Standalone，并用原项目的 31 天电商行为数据跑通 ODS、DWD、DWS、ADS 和看板导出。Spark SQL 负责创建表、登记分区、计算指标和导出报表。Spark 内置的 Hive Metastore 使用 Derby 保存表结构、数据位置和分区信息，业务数据保存在虚拟机本地。

### 虚拟机部署

1. 通过 SSH 核实 `hadoop1` 的资源、现有组件及源文件。该虚拟机配置 4 个 vCPU、约 5.7 GiB 可用物理内存，完整 CSV 已在 `/home/cy/project/data/ecommerce_events.csv`。
2. 在 `/home/cy/ecommerce-spark` 部署项目脚本，安装项目专用 Python 3.11 和 PySpark 3.5.8。复用虚拟机上的 Java 8。
3. 启动一个 Spark Master 和一个 Worker，RPC 使用本机回环地址。Worker 提供两个计算核心。Driver 和 Executor 各使用 1 GB JVM 堆，Master 和 Worker 各使用 256 MB JVM 堆。
4. 隔离项目的 Spark、Hadoop 和 Hive 配置。首次启动时，旧环境中的 `SPARK_HOME` 指向 Spark 3.1.3，Hive 配置仍指定 MySQL 驱动。将各进程统一指向项目安装的 Spark 3.5.8，并为 Hive Metastore 显式指定 Derby 驱动后，样例运行通过。

### 仓库改动

| 文件或目录 | 操作 |
| --- | --- |
| `scripts/spark/single_node.sh` | 新增 Master 和 Worker 的启停脚本。 |
| `scripts/spark/requirements.txt` | 固定 PySpark 版本为 3.5.8。 |
| `scripts/spark/run.py` | 新增单机批处理入口，按日期拆分原始 CSV，在同一 Spark 会话中执行四层建表、注册 ODS 分区、转换、校验和导出。 |
| `scripts/spark/validate.sql` | 核对用户、商品、品类与交易概览的日订单数和成交金额，检查新老客支付人数及 RFM 人数。 |
| `scripts/ods/ods_ddl.sql` | 将 ODS 外部表位置改为运行时参数，使同一份建表 SQL 可以指向 Spark 单机目录或原 HDFS 目录。 |
| `dashboard/` | 保留原看板页面及其 JSON、JS 加载方式，更新页面的数据来源说明，将本次 Spark 导出的结果同步回宿主机。 |
| `README.md`、`docs/04_运行与校验手册.md`、`.gitignore` | 补充单机架构、资源配置、启停和运行命令，保留原环境的运行说明，将本地运行目录加入忽略规则。 |

初次迁移时沿用原四层、13 张表和指标定义。DWD 按日清洗与去重，首活日维表当时由 DWS 脚本构建。原 DolphinScheduler 工作流及排障文档保留。

### 运行验证

| 检查项 | 结果 |
| --- | ---: |
| 样例回放 | 4 天，10,000 条行为，317 笔订单 |
| 完整回放 | 2019-10-01 至 2019-10-31，共 31 天 |
| ODS、DWD 行数 | 逐日一致，各 9,244,421 行 |
| 月度订单数 | 291,157 笔 |
| 月度 GMV | 74,948,758.44 元 |
| RFM 覆盖用户数 | 3,021,953 人 |
| 完整回放耗时 | 约 2 分 45 秒，包含拆分、建表、计算、校验和导出 |

七类看板报表按日期和各表的业务键核对，原有字段的值均与迁移前一致。首次完整运行日志位于 `/home/cy/ecommerce-spark/.runtime/october-run.log`。

## 2026 年 12 月 2 日 · 五层建模与漏斗重构

1. 拆分 `scripts/dim/dim_ddl.sql` 和 `scripts/dim/dim_user_first_active.sql`。Spark 先构建 DWD，再生成用户首活日维表，供 DWS、ADS 留存和 RFM 共用。
2. DWS 保留用户日表和商品日表。重写 `scripts/ads/ads_etl_day.sql` 和 `scripts/ads/ads_backfill.sql` 的漏斗计算，从用户日表一次按日聚合出行为人数、新老客支付人数和 GMV，省去从 DWD 重新扫描、按用户日执行 Shuffle 聚合，以及写入和关联漏斗中间表。
3. Spark 入口核对实际建表清单，新增 ADS 漏斗按日唯一性检查，并对照交易概览的活跃和支付人数。同步更新 README、分层设计、指标定义及旧 Hive 运行手册。
4. 在 `hadoop1` 完成 31 天回放，核实 12 张表、9,244,421 条行为、291,157 笔订单、74,948,758.44 元 GMV。七类报表与重构前逐字段一致。重新执行 2019-10-02 的单日漏斗 SQL，所得分区与历史补数一致。
5. 将看板数据发布到虚拟机和宿主机。完整日志位于 `/home/cy/ecommerce-spark/.runtime/model12-run.log`。该次运行耗时 2 分 47.39 秒，记录的是单次整月回放耗时。

## 2026 年 12 月 2 日 · README 同步与提交

在 `hadoop1` 通过 `free -m` 核实来宾系统识别 8,813 MiB 内存，与 9 GiB 虚拟机配置相符。README 更新为现行五层模型、内存配置及验证结果，并链接此操作记录。迁移代码、看板和项目文档纳入本地 Git 提交。

## 2026 年 12 月 2 日至 3 日 · 漏斗性能对照

1. 在 `hadoop1` 的独立实验目录恢复 13 表方案的漏斗 SQL，与当前 12 表方案使用同一 Spark 配置。12 月 2 日完成前五轮。12 月 3 日启动虚拟机后补跑第六轮，保留初次尝试的日志。
2. 逐轮保存事件日志和报表，按 SQL 作业组统计耗时、任务数、Shuffle 和磁盘溢写。提取执行计划，核对 12 表版漏斗直接读取用户日表。六轮七类报表逐字段一致。
3. 将中位数和执行计划摘要同步到 README。完整结果及实验目录见 [漏斗重构性能对照](11_漏斗重构性能对照.md)。

## 2026 年 12 月 3 日 · ORC 分区裁剪对照

1. 在 `hadoop1` 使用五层仓库的 DWD 表，检查 31 天数据的事件日期与 `dt` 一致。新增 `scripts/spark/partition_pruning.py`，用两种写法各跑三次单日交易查询。
2. 从执行计划与 Spark 事件日志核对分区裁剪、读取列、文件数量和任务输入字节。六次订单数和 GMV 一致。
3. 记录实测数据和复跑命令，更新 README。结果文件、物理计划和事件日志保存在 `/home/cy/ecommerce-spark/.runtime/partition-pruning-20261203/`。 [ORC 分区裁剪性能对照](12_ORC分区裁剪性能对照.md)

## 2026 年 12 月 3 日 · Spark 代码注释

补充 Spark 批处理、ORC 裁剪实验、DIM 维表及 ADS 漏斗的中文注释，说明分区和表粒度、性能收益来源、实验测量范围及配置用途。后续新增和修改的代码按 [项目注释规范](../AGENTS.md) 使用中文注释。

## 2026 年 12 月 3 日 · AQE 与 Shuffle 配置调优

1. 在 `hadoop1` 上固定 12 表 SQL 和 31 天输入，对 `off-16`、`on-8`、`on-16`、`on-32` 各运行三次，并逐字段核对七类报表。
2. 从 Spark 事件日志统计任务数、Shuffle、磁盘溢写及 AQE 实际合并分区的次数。将项目默认配置设为开启 AQE、8 个初始 Shuffle 分区，并保留命令行覆盖参数。
3. 在 README 记录主要结果。逐轮日志和汇总位于 `/home/cy/ecommerce-spark/.runtime/aqe-benchmark/`。 [AQE 与 Shuffle 配置对照](13_AQE与Shuffle配置对照.md)

## 2026 年 12 月 3 日 · README 项目介绍

将 README 按项目成果、性能实测、架构取舍、数据模型和快速复现组织。公开复现使用仓库相对路径，机器专属配置在此记录。历史 Hive 和 DolphinScheduler 操作参见 [运行与校验手册](04_运行与校验手册.md) 和 [DolphinScheduler 部署手册](05_DolphinScheduler部署手册.md)。

### 已部署环境复跑

`hadoop1` 的项目目录为 `/home/cy/ecommerce-spark`，完整 CSV 位于 `/home/cy/project/data/ecommerce_events.csv`。项目专用 Python 3.11 位于 `runtime/python/bin/python`，虚拟环境位于 `.runtime/spark-venv/`。宿主机资源有限时，可以仅启动运行 Spark 的虚拟机。

```bash
cd /home/cy/ecommerce-spark
bash scripts/spark/single_node.sh start
.runtime/spark-venv/bin/python scripts/spark/run.py /home/cy/project/data/ecommerce_events.csv \
  --master spark://127.0.0.1:7077 --verify-october
```

## 2026 年 12 月 10 日 · 目录说明

为项目源代码、样例数据、调度定义、看板与文档目录添加 README，逐项说明文件用途，并链接当前 Spark 入口和历史 Hive 工具。根 README 提供各目录说明的入口。

[公共复现步骤](../README.md#快速复现) · [经营分析看板](../dashboard/index.html)
