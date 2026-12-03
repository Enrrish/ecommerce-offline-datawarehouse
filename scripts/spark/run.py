"""Run the existing ecommerce warehouse SQL in a single Spark session."""

import argparse
import json
import os
import re
from collections import Counter
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory


ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
DDL = ("ods/ods_ddl.sql", "dwd/dwd_ddl.sql", "dim/dim_ddl.sql",
       "dws/dws_ddl.sql", "ads/ads_ddl.sql")
WAREHOUSE_TABLES = {
    "ods_user_behavior_di", "dwd_user_behavior_di", "dim_user_first_active",
    "dws_user_action_day", "dws_product_action_day",
    "ads_trade_overview_day", "ads_user_funnel_day", "ads_user_retention_day",
    "ads_product_rank_day", "ads_category_sales_day", "ads_brand_sales_day",
    "ads_user_value_rfm",
}
REPORTS = {
    "overview": "SELECT * FROM ads_trade_overview_day ORDER BY dt",
    "funnel": "SELECT * FROM ads_user_funnel_day ORDER BY dt",
    "retention": "SELECT * FROM ads_user_retention_day ORDER BY dt",
    "products": "SELECT * FROM ads_product_rank_day ORDER BY dt, rank_no",
    "categories": "SELECT * FROM ads_category_sales_day ORDER BY dt, gmv_rank",
    "brands": "SELECT * FROM ads_brand_sales_day ORDER BY dt, gmv_rank",
    "rfm": """
        SELECT rfm_type, COUNT(*) AS cnt, ROUND(SUM(monetary), 2) AS gmv,
               ROUND(AVG(recency_days), 1) AS avg_recency,
               ROUND(AVG(frequency), 2) AS avg_frequency,
               ROUND(AVG(monetary), 2) AS avg_monetary
        FROM ads_user_value_rfm
        GROUP BY rfm_type ORDER BY rfm_type
    """,
}


def execute_file(spark, filename, **variables):
    """Run a shared warehouse SQL file with the variables supplied by the caller."""
    lines = (SCRIPTS / filename).read_text(encoding="utf-8").splitlines()
    # Skip comments and Hive-only settings before splitting the SQL file into
    # statements. The original Hive CLI scripts still read these same files.
    sql = "\n".join(
        line for line in lines if not re.match(r"^\s*(--|SET\s+hive\.)", line, re.I)
    )
    for name, value in variables.items():
        sql = sql.replace("${hivevar:" + name + "}", value)
    for statement in sql.split(";"):
        if statement.strip():
            spark.sql(statement).collect()


def stage_source(source, ods):
    """Split the input into headerless daily CSV files and count their records."""
    counts = Counter()
    files = {}
    try:
        with source.open(encoding="utf-8-sig") as stream:
            header = next(stream, "").rstrip("\r\n")
            if header != "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session":
                raise ValueError(f"源文件表头有误 {source}")
            for row_number, row in enumerate(stream, start=2):
                day = row[:10]
                if day not in files:
                    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
                        raise ValueError(f"第 {row_number} 行业务日期有误")
                    date.fromisoformat(day)
                    # This layout lets Spark discover ODS partitions with MSCK
                    # REPAIR TABLE. Keep each input line intact for OpenCSVSerde.
                    partition = ods / f"dt={day}"
                    partition.mkdir(parents=True)
                    files[day] = (partition / f"ecommerce_events_{day}.csv").open(
                        "w", encoding="utf-8", newline="\n"
                    )
                files[day].write(row.rstrip("\r\n") + "\n")
                counts[day] += 1
    finally:
        for file in files.values():
            file.close()
    if not counts:
        raise ValueError("源文件没有行为记录")
    return dict(sorted(counts.items()))


def validate(spark, counts, verify_october):
    """Check the catalog and reconcile daily counts, orders, GMV and RFM."""
    tables = {row.tableName for row in spark.sql("SHOW TABLES IN mydb").collect()
              if not row.isTemporary}
    if tables != WAREHOUSE_TABLES:
        raise ValueError(f"建表结果不一致，缺少 {sorted(WAREHOUSE_TABLES - tables)}，"
                         f"多出 {sorted(tables - WAREHOUSE_TABLES)}")
    for table in ("ods_user_behavior_di", "dwd_user_behavior_di"):
        actual = {
            row.dt: row.n for row in spark.sql(f"SELECT dt, COUNT(*) n FROM {table} GROUP BY dt").collect()
        }
        if actual != counts:
            raise ValueError(f"{table} 按日行数与源文件不一致")
    for statement in (SCRIPTS / "spark/validate.sql").read_text(encoding="utf-8").split(";"):
        if statement.strip():
            errors = spark.sql(statement).take(5)
            if errors:
                raise ValueError(f"指标校验失败 {errors}")
    summary = spark.sql("""
        SELECT COUNT(*) AS days, SUM(purchase_pv) AS orders, SUM(total_gmv) AS gmv
        FROM ads_trade_overview_day
    """).first()
    if summary.days != len(counts):
        raise ValueError(f"ADS 日期数与源文件不一致 {summary.days} / {len(counts)}")
    if verify_october and (
        summary.days != 31 or min(counts) != "2019-10-01" or max(counts) != "2019-10-31"
        or sum(counts.values()) != 9_244_421
        or summary.orders != 291_157 or summary.gmv != Decimal("74948758.44")
    ):
        raise ValueError(f"2019 年 10 月的历史指标校验失败 {summary}")
    print(f"[PASS] {len(tables)} 张表，{summary.days} 天，{sum(counts.values())} 条行为，"
          f"{summary.orders} 笔订单，GMV {summary.gmv}", flush=True)


def export_dashboard(spark, output, counts):
    """Publish the JSON and JavaScript files consumed by the offline dashboard."""
    reports = {
        name: "[" + ",".join(spark.sql(query).toJSON().collect()) + "]"
        for name, query in REPORTS.items()
    }
    reports["meta"] = json.dumps({
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "start": min(counts), "end": max(counts), "days": len(counts), "db": "mydb",
    })
    output.mkdir(parents=True, exist_ok=True)
    # Validate and write the entire export first. Staging beside the destination
    # also lets each final replacement take place on the same filesystem.
    with TemporaryDirectory(dir=output) as staging:
        for name, payload in reports.items():
            json.loads(payload)
            (Path(staging) / f"{name}.json").write_text(payload + "\n", encoding="utf-8")
            script = f"window.DATA_{name.upper()} = {payload};\n"
            (Path(staging) / f"{name}.js").write_text(script, encoding="utf-8")
        for file in Path(staging).iterdir():
            file.replace(output / file.name)


def main():
    parser = argparse.ArgumentParser(description="运行电商离线数仓 Spark 单机批处理")
    parser.add_argument("source", type=Path)
    parser.add_argument("--state-dir", type=Path, default=ROOT / ".runtime" / "spark")
    parser.add_argument("--dashboard-data", type=Path, default=ROOT / "dashboard" / "data")
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--verify-october", action="store_true")
    args = parser.parse_args()
    source, state, output = (path.resolve() for path in (args.source, args.state_dir, args.dashboard_data))
    if not source.is_file():
        parser.error(f"找不到源文件 {source}")

    import pyspark
    from pyspark.sql import SparkSession

    os.environ["SPARK_HOME"] = str(Path(pyspark.__file__).parent)

    # Each replay gets a separate warehouse, Derby catalog and ODS directory.
    # This keeps DROP TABLE statements confined to the current replay.
    state.mkdir(parents=True, exist_ok=True)
    work = state / datetime.now().strftime("run-%Y%m%d-%H%M%S-%f")
    work.mkdir()
    conf = work / "conf"
    conf.mkdir()
    # The virtual machine also hosts an older Spark and a MySQL-backed Hive
    # installation. Start this session with its own configuration directory.
    for name in ("SPARK_CONF_DIR", "HADOOP_CONF_DIR", "YARN_CONF_DIR", "HIVE_CONF_DIR"):
        os.environ[name] = str(conf)
    os.environ.pop("SPARK_DIST_CLASSPATH", None)
    ods = work / "ods"
    counts = stage_source(source, ods)
    print(f"[ODS] {len(counts)} 天，{sum(counts.values())} 行，工作目录 {work}", flush=True)
    os.chdir(work)
    spark = (
        SparkSession.builder.appName("ecommerce-spark-on-hive")
        .master(args.master)
        .config("spark.driver.memory", "1g" if args.master.startswith("spark://") else "2g")
        .config("spark.executor.memory", "1g")
        .config("spark.executor.cores", "2")
        .config("spark.cores.max", "2")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.session.timeZone", "UTC")
        # Use shuffle joins on the two-core profile to keep automatic broadcasts
        # from competing with the rest of the replay for executor memory.
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.jsonGenerator.ignoreNullFields", "false")
        .config("spark.sql.warehouse.dir", (work / "warehouse").as_posix())
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.hadoop.hive.metastore.uris", "")
        .config("spark.hadoop.javax.jdo.option.ConnectionURL", "jdbc:derby:;databaseName=metastore_db;create=true")
        .config("spark.hadoop.javax.jdo.option.ConnectionDriverName", "org.apache.derby.jdbc.EmbeddedDriver")
        .config("spark.hadoop.hive.metastore.schema.verification", "false")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        for filename in DDL:
            execute_file(spark, filename, ods_location=ods.as_uri().replace("'", "%27"))
        spark.sql("MSCK REPAIR TABLE mydb.ods_user_behavior_di")
        print("[DWD] 按日清洗和去重", flush=True)
        for day in counts:
            execute_file(spark, "dwd/dwd_etl.sql", bizdate=day)
        print("[DIM] 用户首活日", flush=True)
        execute_file(spark, "dim/dim_user_first_active.sql")
        print("[DWS] 用户日与商品日汇总", flush=True)
        execute_file(spark, "dws/dws_backfill.sql")
        print("[ADS] 日报、留存和 RFM", flush=True)
        execute_file(spark, "ads/ads_backfill.sql")
        execute_file(spark, "ads/ads_retention.sql", min_date=min(counts), max_date=max(counts))
        execute_file(spark, "ads/ads_rfm.sql", stat_date=max(counts))
        validate(spark, counts, args.verify_october)
        export_dashboard(spark, output, counts)
        print(f"[PASS] 看板数据已写入 {output}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
