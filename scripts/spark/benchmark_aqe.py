"""对同一套 SQL 重复回放，比较 AQE 开关及初始 Shuffle 分区数。"""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter


PROFILES = {"off-16": ("off", 16), "on-8": ("on", 8),
            "on-16": ("on", 16), "on-32": ("on", 32)}
ORDERS = (
    ("off-16", "on-16", "on-8", "on-32"),
    ("on-32", "on-8", "on-16", "off-16"),
    ("on-16", "on-32", "off-16", "on-8"),
)
METRICS = ("tasks", "shuffle_read_bytes", "shuffle_write_bytes", "disk_spill_bytes",
           "task_ms_median", "task_ms_max", "coalesced_shuffle_executions", "orc_files")


def read_event_metrics(event_log, expected):
    """读取成功任务的指标，并按 SQL 执行次数统计 AQE 合并分区。"""
    counts = {"tasks": 0, "shuffle_read_bytes": 0, "shuffle_write_bytes": 0,
              "disk_spill_bytes": 0}
    durations = []
    coalesced = set()
    with event_log.open(encoding="utf-8") as source:
        for line in source:
            event = json.loads(line)
            kind = event["Event"]
            if kind == "SparkListenerEnvironmentUpdate":
                properties = event["Spark Properties"]
                for key, value in expected.items():
                    if properties.get(key) != value:
                        raise ValueError(f"配置不一致 {key}={properties.get(key)}，预期 {value}")
            elif kind.endswith("SparkListenerSQLAdaptiveExecutionUpdate"):
                plan = event.get("physicalPlanDescription", "")
                if "AQEShuffleRead" in plan and "coalesced" in plan:
                    coalesced.add(event["executionId"])
            elif kind == "SparkListenerTaskEnd" and event["Task End Reason"]["Reason"] == "Success":
                metrics = event["Task Metrics"]
                reads = metrics.get("Shuffle Read Metrics", {})
                counts["tasks"] += 1
                counts["shuffle_read_bytes"] += reads.get("Local Bytes Read", 0) + reads.get("Remote Bytes Read", 0)
                counts["shuffle_write_bytes"] += metrics.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
                counts["disk_spill_bytes"] += metrics.get("Disk Bytes Spilled", 0)
                task = event["Task Info"]
                durations.append(task["Finish Time"] - task["Launch Time"])
    counts["task_ms_median"] = median(durations)
    counts["task_ms_max"] = max(durations)
    counts["coalesced_shuffle_executions"] = len(coalesced)
    return counts


def run_profile(source, directory, profile):
    aqe, partitions = PROFILES[profile]
    events = directory / "events"
    events.mkdir(parents=True)
    dashboard = directory / "dashboard"
    env = os.environ.copy()
    env["PYSPARK_SUBMIT_ARGS"] = (
        f"--conf spark.eventLog.enabled=true --conf spark.eventLog.compress=false "
        f"--conf spark.eventLog.dir={events.as_uri()} pyspark-shell"
    )
    # 每轮使用新进程、元数据库和输出目录。计时结束后删除临时仓库，
    # 保留事件日志与报表，避免存放十二份 ODS 和 ORC 数据。
    with TemporaryDirectory(prefix="warehouse-", dir=directory) as state:
        command = [sys.executable, str(Path(__file__).with_name("run.py").resolve()),
                   str(source), "--state-dir", state, "--dashboard-data", str(dashboard),
                   "--master", "spark://127.0.0.1:7077", "--verify-october",
                   "--aqe", aqe, "--shuffle-partitions", str(partitions)]
        with (directory / "run.log").open("w", encoding="utf-8") as log:
            started = perf_counter()
            subprocess.run(command, env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
            elapsed = perf_counter() - started
        files = sum(1 for _ in Path(state).rglob("*.orc"))

    event_log, = (path for path in events.iterdir() if not path.name.startswith("."))
    metrics = read_event_metrics(event_log, {
        "spark.sql.adaptive.enabled": str(aqe == "on").lower(),
        "spark.sql.shuffle.partitions": str(partitions),
    })
    metrics.update(seconds=elapsed, orc_files=files, profile=profile)
    (directory / "metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    return metrics


def read_reports(directory):
    # meta.json 带有每轮运行的生成时间。比较其余七份报表的实际字段和行顺序。
    return {path.stem: json.loads(path.read_text(encoding="utf-8"))
            for path in (directory / "dashboard").glob("*.json") if path.stem != "meta"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    source, output = args.source.resolve(), args.output.resolve()
    if not source.is_file():
        parser.error(f"找不到完整源文件 {source}")
    output.mkdir(parents=True, exist_ok=True)
    ref = None
    runs = []
    for repeat, order in enumerate(ORDERS, 1):
        for profile in order:
            directory = output / f"{repeat}-{profile}"
            saved = directory / "metrics.json"
            # 仅复用成功并保存了指标的轮次。中断后的临时日志保存在独立目录。
            if saved.is_file():
                metrics = json.loads(saved.read_text(encoding="utf-8"))
            else:
                if directory.exists():
                    directory.rename(directory.with_name(f"{directory.name}-partial-{os.getpid()}"))
                print(f"开始第 {repeat} 轮 {profile}", flush=True)
                metrics = run_profile(source, directory, profile)
            reports = read_reports(directory)
            if ref is None:
                ref = reports
            if len(reports) != 7 or reports != ref:
                raise ValueError(f"第 {repeat} 轮 {profile} 的七类报表与首轮结果不一致")
            runs.append({"repeat": repeat, **metrics})
            print(json.dumps(runs[-1]), flush=True)

    comparison = {
        profile: {name: median(run[name] for run in runs if run["profile"] == profile)
                  for name in ("seconds", *METRICS)}
        for profile in PROFILES
    }
    summary = {"runs": runs, "medians": comparison,
               "reports": {name: len(rows) for name, rows in ref.items()}}
    (output / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(comparison, indent=2))


if __name__ == "__main__":
    main()
