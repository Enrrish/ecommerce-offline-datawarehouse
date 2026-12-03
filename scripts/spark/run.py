"""在同一个 Spark 会话中完成五层建仓、指标校验和看板数据导出。"""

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
    """将调用方传入的变量替换到共享 SQL 中，再逐条执行。"""
    lines = (SCRIPTS / filename).read_text(encoding="utf-8").splitlines()
    # 先跳过整行注释和 Hive 专用配置，再按分号拆分 SQL。
    # 这些配置留在原文件中，供 Hive CLI 入口读取。
    sql = "\n".join(
        line for line in lines if not re.match(r"^\s*(--|SET\s+hive\.)", line, re.I)
    )
    for name, value in variables.items():
        sql = sql.replace("${hivevar:" + name + "}", value)
    for statement in sql.split(";"):
        if statement.strip():
            spark.sql(statement).collect()


def stage_source(source, ods):
    """按业务日期拆分 CSV，去掉表头并记录每个日期的源文件行数。"""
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
                    # 按 dt=日期 建目录，供 MSCK REPAIR TABLE 发现并登记 ODS 分区。
                    # 保留各行的 CSV 字段文本，由 OpenCSVSerde 解析引号和分隔符。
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
    """核对 12 张表的实际清单，并校验日行数、订单数、GMV 和 RFM 人数。"""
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
    """生成离线看板所需的 JSON 数据和可由页面直接加载的 JavaScript。"""
    reports = {
        name: "[" + ",".join(spark.sql(query).toJSON().collect()) + "]"
        for name, query in REPORTS.items()
    }
    reports["meta"] = json.dumps({
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "start": min(counts), "end": max(counts), "days": len(counts), "db": "mydb",
    })
    output.mkdir(parents=True, exist_ok=True)
    # 先在目标目录下的临时目录中生成全部文件，并逐份验证 JSON 能否解析。
    # 全部验证通过后逐个替换目标文件，临时文件与目标文件位于同一文件系统。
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
    parser.add_argument("--aqe", choices=("on", "off"), default="on", help="是否启用 AQE")
    parser.add_argument("--shuffle-partitions", type=int, default=8, help="初始 Shuffle 分区数")
    args = parser.parse_args()
    if args.shuffle_partitions < 1:
        parser.error("--shuffle-partitions 必须为正整数")
    source, state, output = (path.resolve() for path in (args.source, args.state_dir, args.dashboard_data))
    if not source.is_file():
        parser.error(f"找不到源文件 {source}")

    import pyspark
    from pyspark.sql import SparkSession

    os.environ["SPARK_HOME"] = str(Path(pyspark.__file__).parent)

    # 每轮回放创建独立的仓库、Derby 元数据目录和 ODS 日文件目录。
    # 建表 SQL 中的 DROP TABLE 只作用于当前回放使用的目录和表。
    state.mkdir(parents=True, exist_ok=True)
    work = state / datetime.now().strftime("run-%Y%m%d-%H%M%S-%f")
    work.mkdir()
    conf = work / "conf"
    conf.mkdir()
    # 虚拟机上还部署了旧版 Spark 和使用 MySQL 存储元数据的 Hive。
    # 本次回放使用独立的配置目录，避免继承旧安装中的类路径和元数据库设置。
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
        # hadoop1 的双核实验中，AQE 开启且初始分区设为 8 时，任务数和 ORC
        # 文件数均低于 16 和 32 的两组，耗时中位数也最低。初始配置可以按输入规模覆盖。
        # AQE 会在运行时合并部分分区，最终任务数以事件日志为准。
        .config("spark.sql.adaptive.enabled", str(args.aqe == "on").lower())
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        # 两核配置的 Executor 堆空间有限。关闭自动广播连接，避免大表被自动广播
        # 后占用执行器内存。涉及大表的等值连接由 Spark 按执行计划分发数据。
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
