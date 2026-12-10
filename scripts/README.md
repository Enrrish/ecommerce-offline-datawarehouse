# 数仓脚本

按数仓分层组织 SQL。当前历史回放由 [Spark 批处理入口](spark/run.py) 串行执行建表、装载、校验和看板导出。单日 SQL 和 Hive Shell 脚本保留了日批与历史部署的执行方式。

| 文件或子目录 | 用途 |
| --- | --- |
| [ods/](ods/README.md) | 拆分源 CSV、定义贴源表并登记业务日期分区。 |
| [dwd/](dwd/README.md) | 清洗事件明细，转换字段类型并在日期分区内去重。 |
| [dim/](dim/README.md) | 建表并计算用户首活日维度。 |
| [dws/](dws/README.md) | 生成用户日与商品日汇总。 |
| [ads/](ads/README.md) | 计算七类应用报表及看板导出。 |
| [spark/](spark/README.md) | 启动单节点 Spark、运行批处理、校验及复现性能实验。 |
| [ops/](ops/README.md) | 记录原 Hadoop、ZooKeeper 和 DolphinScheduler 集群运维入口。 |
