# 历史集群运维

此目录对应早期 Hive MapReduce、Hadoop 与 DolphinScheduler 环境。当前单节点 Spark 的启停脚本位于 [scripts/spark](../spark/README.md)。

| 文件或子目录 | 用途 |
| --- | --- |
| [dw-cluster.sh](dw-cluster.sh) | 启动、停止及检查原三节点环境中的 ZooKeeper、HDFS、YARN 和 DolphinScheduler，支持集群和本机命令。 |
