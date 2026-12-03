# ORC 分区裁剪性能对照

2026 年 12 月 3 日，在 `hadoop1` 的 Spark 3.5.8 Standalone 上，对同一个含 31 天数据的 DWD ORC 表查询 2019-10-31 的订单数与 GMV。实验使用 2 个计算核心，Driver 和 Executor 各 1 GiB JVM 堆，16 个初始 Shuffle 分区。比较前检查整个 DWD 的事件日期与 `dt` 一致。该检查放在计时之前。业务日期与事件日期采用不同规则时，应保留事件过滤条件，并使用正确的业务日期分区范围。

## 查询

直接按事件时间取日期。

```sql
SELECT COUNT(*) AS orders, SUM(price) AS gmv
FROM mydb.dwd_user_behavior_di
WHERE event_type = 'purchase' AND CAST(event_time AS DATE) = DATE '2019-10-31';
```

直接过滤分区列，并让 ORC 只读取事件类型与金额。

```sql
SELECT COUNT(*) AS orders, SUM(price) AS gmv
FROM mydb.dwd_user_behavior_di
WHERE event_type = 'purchase' AND dt = '2019-10-31';
```

第一条查询的计划没有 `PartitionFilters`，`ReadSchema` 包含 `event_time`、`event_type` 和 `price`。Spark 仍把事件时间范围和购买事件条件下推给 ORC。第二条计划显示 `PartitionFilters` 仅保留 2019-10-31 目录，`ReadSchema` 只含 `event_type` 和 `price`，购买事件条件仍下推。实测体现的是分区裁剪与列裁剪的共同作用。

## 结果

在同一 Spark 会话内交替执行两种查询，每组 3 次。六次均得到 **8,153 笔订单、2,109,670.05 元 GMV**。

| 指标（三次运行中位数） | 事件日期过滤 | 分区列过滤 | 降幅 |
| --- | ---: | ---: | ---: |
| ORC 扫描选入文件数 | 74 | 2 | 97.3% |
| 选入文件总大小 | 498.08 MB | 15.19 MB | 96.9% |
| Spark 任务输入字节 | 7.12 MB | 1.03 MB | 85.5% |
| 查询耗时 | 0.491 秒 | 0.324 秒 | 33.9% |

文件总大小取自 Spark SQL 的扫描指标。任务输入字节取成功任务的 `Input Metrics.Bytes Read`，反映 Spark 记录的读取量。两组耗时分别为 1.416、0.491、0.412 秒和 0.438、0.324、0.200 秒。首轮受初始化和缓存影响，单次查询耗时也较短，适合优先引用文件数与任务输入字节。整月回放需要覆盖全部有效日期。

## 复跑

在 `hadoop1` 项目目录启动 Spark 后，传入一次已完成的 Spark 仓库目录和一个新的输出目录。

```text
.runtime/spark-venv/bin/python scripts/spark/partition_pruning.py .runtime/spark/run-20261202-155957-327015 .runtime/partition-pruning-repeat --date 2019-10-31
```

本次结果位于 `/home/cy/ecommerce-spark/.runtime/partition-pruning-20261203/`，包含 `summary.json`、两份物理计划和 Spark 事件日志。
