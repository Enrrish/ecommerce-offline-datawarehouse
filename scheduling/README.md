# 历史调度定义

保存原 Hive 批处理阶段的 T+1 调度工作流。当前 Spark 回放入口见 [scripts/spark](../scripts/spark/README.md)。

| 文件或子目录 | 用途 |
| --- | --- |
| [ecommerce_workflow.json](ecommerce_workflow.json) | DolphinScheduler 工作流导出文件。计算上一日业务日期，依次调用 ODS、DWD、DWS 和 ADS 的 Shell 任务。 |
