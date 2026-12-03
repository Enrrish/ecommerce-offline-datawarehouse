"""对比事件日期过滤与直接过滤分区列时，Spark 读取 ORC 文件的开销。

先核对现有仓库的事件日期与分区日期，再重复执行两种单日订单数和 GMV 查询。
保存物理执行计划、文件扫描指标和任务输入字节，便于核对分区裁剪和列裁剪。
"""

import argparse
import json
import os
from datetime import date
from pathlib import Path
from statistics import median
from time import perf_counter


TABLE = "mydb.dwd_user_behavior_di"
SCAN_METRICS = ("number of files read", "size of files read")


def scan_accumulators(node):
    """遍历物理执行计划，找出文件扫描指标对应的累加器 ID。"""
    for metric in node["metrics"]:
        if metric["name"] in SCAN_METRICS:
            yield metric["name"], metric["accumulatorId"]
    for child in node["children"]:
        yield from scan_accumulators(child)


def read_metrics(events, results):
    """利用 Spark 事件日志，将各轮查询关联到 SQL 执行及成功任务的指标。"""
    groups, executions, scans, accumulators = {}, {}, {}, {}
    for line in events.read_text(encoding="utf-8").splitlines():
        event = json.loads(line)
        kind = event["Event"]
        if kind == "SparkListenerJobStart":
            # AQE 开启时，一次查询可能启动多个作业。用执行查询前设置的
            # spark.jobGroup.id 将这些作业的阶段归到同一轮实验。
            props = event.get("Properties") or {}
            group = props.get("spark.jobGroup.id")
            if group in results:
                executions[group] = int(props["spark.sql.execution.id"])
                for stage in event["Stage IDs"]:
                    groups[stage] = group
        elif kind == "SparkListenerTaskEnd" and event["Task End Reason"]["Reason"] == "Success":
            # 任务输入字节取自读取器上报的指标。ORC 可以只读所需的列和数据块，
            # 因此这个值可能远小于扫描选入文件的总大小。
            group = groups.get(event["Stage ID"])
            if group:
                metrics = event["Task Metrics"]
                results[group]["input_bytes"] += metrics.get("Input Metrics", {}).get("Bytes Read", 0)
        elif kind.endswith(("SparkListenerSQLExecutionStart", "SparkListenerSQLAdaptiveExecutionUpdate")):
            # AQE 可能更新初始执行计划。每个 SQL 执行的扫描指标使用
            # 最新一次计划中为该指标登记的累加器 ID。
            scans.setdefault(event["executionId"], {}).update(scan_accumulators(event["sparkPlanInfo"]))
        elif kind.endswith("SparkListenerDriverAccumUpdates"):
            accumulators.update(event["accumUpdates"])

    for group, execution in executions.items():
        for metric in SCAN_METRICS:
            results[group][metric] = accumulators[scans[execution][metric]]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("warehouse_run", type=Path)
    parser.add_argument("output", type=Path, help="new directory for plans, event log and results")
    parser.add_argument("--date", type=date.fromisoformat, default=date(2019, 10, 31))
    args = parser.parse_args()
    work, output = args.warehouse_run.resolve(), args.output.resolve()
    if not (work / "metastore_db").is_dir():
        parser.error("warehouse_run must contain an existing metastore_db")
    output.mkdir(parents=True, exist_ok=False)
    events = output / "events"
    events.mkdir()
    conf = output / "conf"
    conf.mkdir()

    import pyspark
    from pyspark.sql import SparkSession

    # 从当前 Python 环境定位 Spark 发行包，并使用独立目录加载配置，
    # 避免继承 hadoop1 上旧 Hive 和 Hadoop 的系统配置。
    os.environ["SPARK_HOME"] = str(Path(pyspark.__file__).parent)
    for key in ("SPARK_CONF_DIR", "HIVE_CONF_DIR", "HADOOP_CONF_DIR", "YARN_CONF_DIR"):
        os.environ[key] = str(conf)
    os.environ.pop("SPARK_DIST_CLASSPATH", None)
    # Derby 会相对当前工作目录解析元数据库路径，先切换到已有仓库目录。
    os.chdir(work)
    spark = (
        SparkSession.builder.appName("ecommerce-partition-pruning")
        .master("spark://127.0.0.1:7077")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "1g")
        .config("spark.executor.cores", "2")
        .config("spark.cores.max", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", events.as_uri())
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.warehouse.dir", (work / "warehouse").as_uri())
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.hadoop.hive.metastore.uris", "")
        .config("spark.hadoop.javax.jdo.option.ConnectionURL", "jdbc:derby:;databaseName=metastore_db")
        .config("spark.hadoop.javax.jdo.option.ConnectionDriverName", "org.apache.derby.jdbc.EmbeddedDriver")
        .enableHiveSupport()
        .getOrCreate()
    )
    bizdate = args.date.isoformat()
    results = {}
    try:
        spark.sparkContext.setLogLevel("ERROR")
        # ODS 拆分 CSV 时按日设置 dt。先确认当前仓库的 dt 与事件日期一致，
        # 再用分区谓词替换事件日期谓词，保证两组查询选中同一批记录。
        mismatch = spark.sql(f"""
            SELECT 1 FROM {TABLE}
            WHERE NOT (CAST(event_time AS DATE) <=> CAST(dt AS DATE))
            LIMIT 1
        """).take(1)
        if mismatch:
            raise ValueError("event_time date and dt differ in the selected warehouse")
        queries = {
            "event_date": f"CAST(event_time AS DATE) = DATE '{bizdate}'",
            # Spark 可直接筛选 dt 分区目录。查询也无需再从 ORC 读取
            # event_time，所以读取量的差异包含分区裁剪和列裁剪的共同作用。
            "partition_dt": f"dt = '{bizdate}'",
        }
        reference = None
        # 在同一会话中交替执行两种写法，使每组都覆盖较早和较晚的轮次，
        # 减少 JVM 预热和文件系统缓存对单组计时的影响。
        for index, variant in enumerate(("event_date", "partition_dt", "partition_dt",
                                          "event_date", "event_date", "partition_dt"), 1):
            group = f"{index}-{variant}"
            spark.sparkContext.setJobGroup(group, group)
            sql = f"""
                SELECT COUNT(*) AS orders, SUM(price) AS gmv
                FROM {TABLE}
                WHERE event_type = 'purchase' AND {queries[variant]}
            """
            started = perf_counter()
            query = spark.sql(sql)
            # first() 触发实际计算并返回结果。计时结束后再单独执行 EXPLAIN，
            # 使查询耗时只覆盖从提交到取得结果的过程。
            row = query.first()
            results[group] = {"variant": variant, "seconds": perf_counter() - started, "input_bytes": 0}
            if reference is None:
                reference = row
            if row != reference or not row.orders:
                raise ValueError(f"unexpected result for {group}: {row}")
            if index <= 2:
                plan = spark.sql("EXPLAIN FORMATTED " + sql).first()[0]
                (output / f"{variant}.plan.txt").write_text(plan, encoding="utf-8")
    finally:
        spark.stop()

    # 停止 Spark 后再读取事件日志，确保最后一次累加器更新已写入。
    event_log, = (path for path in events.iterdir() if not path.name.startswith("."))
    read_metrics(event_log, results)
    summaries = {
        variant: {
            metric: median(row[metric] for row in results.values() if row["variant"] == variant)
            for metric in ("seconds", "input_bytes", *SCAN_METRICS)
        }
        for variant in queries
    }
    summary = {"date": bizdate, "orders": reference.orders, "gmv": str(reference.gmv),
               "runs": results, "medians": summaries}
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
