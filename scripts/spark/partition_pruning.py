"""Measure how a direct date-partition filter changes an ORC scan.

Both queries return daily purchase count and GMV. The experiment checks that
event dates match partition dates, then records physical plans and scan metrics
for repeated queries against the same warehouse.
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
    """Find the accumulator IDs attached to file scans in a Spark plan tree."""
    for metric in node["metrics"]:
        if metric["name"] in SCAN_METRICS:
            yield metric["name"], metric["accumulatorId"]
    for child in node["children"]:
        yield from scan_accumulators(child)


def read_metrics(events, results):
    """Match each timed query to its SQL execution and successful task metrics."""
    groups, executions, scans, accumulators = {}, {}, {}, {}
    for line in events.read_text(encoding="utf-8").splitlines():
        event = json.loads(line)
        kind = event["Event"]
        if kind == "SparkListenerJobStart":
            # A query can launch several jobs under AQE. Their stages share the
            # job group assigned before the query, which identifies the trial.
            props = event.get("Properties") or {}
            group = props.get("spark.jobGroup.id")
            if group in results:
                executions[group] = int(props["spark.sql.execution.id"])
                for stage in event["Stage IDs"]:
                    groups[stage] = group
        elif kind == "SparkListenerTaskEnd" and event["Task End Reason"]["Reason"] == "Success":
            # Task input bytes measure data reported by the reader. They can
            # be much smaller than the sum of the selected ORC file sizes.
            group = groups.get(event["Stage ID"])
            if group:
                metrics = event["Task Metrics"]
                results[group]["input_bytes"] += metrics.get("Input Metrics", {}).get("Bytes Read", 0)
        elif kind.endswith(("SparkListenerSQLExecutionStart", "SparkListenerSQLAdaptiveExecutionUpdate")):
            # AQE can replace the initial plan. Keep the latest accumulator ID
            # seen for each scan metric in this execution.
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

    # Resolve the Spark distribution from the active Python environment and
    # isolate the query from system-wide Hive and Hadoop settings on hadoop1.
    os.environ["SPARK_HOME"] = str(Path(pyspark.__file__).parent)
    for key in ("SPARK_CONF_DIR", "HIVE_CONF_DIR", "HADOOP_CONF_DIR", "YARN_CONF_DIR"):
        os.environ[key] = str(conf)
    os.environ.pop("SPARK_DIST_CLASSPATH", None)
    # Derby resolves the existing metastore path relative to the working directory.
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
        # ODS assigns dt during day splitting. Establish equivalence for this warehouse
        # before replacing the event-time predicate with a direct partition predicate.
        mismatch = spark.sql(f"""
            SELECT 1 FROM {TABLE}
            WHERE NOT (CAST(event_time AS DATE) <=> CAST(dt AS DATE))
            LIMIT 1
        """).take(1)
        if mismatch:
            raise ValueError("event_time date and dt differ in the selected warehouse")
        queries = {
            "event_date": f"CAST(event_time AS DATE) = DATE '{bizdate}'",
            # The direct predicate prunes directories. event_time is also no longer
            # needed in the ORC reader, so this comparison includes column pruning.
            "partition_dt": f"dt = '{bizdate}'",
        }
        reference = None
        # Interleave the predicates so both variants run early and late in the
        # same session, where JVM warm-up and filesystem caching can affect timing.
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
            # first() forces Spark's lazy execution. Capture the plan after
            # timing so EXPLAIN does not contribute to the query measurement.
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

    # Read the log after Spark stops and flushes the last accumulator updates.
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
