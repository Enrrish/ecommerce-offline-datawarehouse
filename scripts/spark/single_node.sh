#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
python="$root/.runtime/spark-venv/bin/python"
state="$root/.runtime/spark-cluster"
master_url="spark://127.0.0.1:7077"
mkdir -p "$state/conf"

is_running() {
    local pidfile="$state/$1.pid"
    [ -s "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null &&
        grep -Fq "org.apache.spark.deploy.$2" "/proc/$(cat "$pidfile")/cmdline"
}

case "${1:-}" in
    start)
        spark_home=$("$python" -c 'import pathlib, pyspark; print(pathlib.Path(pyspark.__file__).parent)')
        export SPARK_HOME="$spark_home"
        export SPARK_CONF_DIR="$state/conf"
        export HADOOP_CONF_DIR="$state/conf"
        export YARN_CONF_DIR="$state/conf"
        export HIVE_CONF_DIR="$state/conf"
        unset SPARK_DIST_CLASSPATH
        export SPARK_LOCAL_IP=127.0.0.1
        export SPARK_DAEMON_MEMORY=256m
        if ! is_running master master.Master; then
            nohup "$spark_home/bin/spark-class" org.apache.spark.deploy.master.Master \
                --host 127.0.0.1 --port 7077 --webui-port 18080 \
                > "$state/master.log" 2>&1 < /dev/null &
            echo "$!" > "$state/master.pid"
        fi
        for attempt in {1..30}; do
            if (echo > /dev/tcp/127.0.0.1/7077) 2>/dev/null; then break; fi
            sleep 1
        done
        if ! is_running master master.Master || ! (echo > /dev/tcp/127.0.0.1/7077) 2>/dev/null; then
            tail -30 "$state/master.log"
            exit 1
        fi
        if ! is_running worker worker.Worker; then
            nohup "$spark_home/bin/spark-class" org.apache.spark.deploy.worker.Worker \
                --host 127.0.0.1 --port 7078 --webui-port 18081 \
                --cores 2 --memory 1g --work-dir "$state/work" "$master_url" \
                > "$state/worker.log" 2>&1 < /dev/null &
            echo "$!" > "$state/worker.pid"
        fi
        for attempt in {1..30}; do
            if is_running worker worker.Worker && grep -Fq 'Successfully registered with master' "$state/worker.log"; then
                echo "Spark Master / Worker 已启动 $master_url"
                exit 0
            fi
            sleep 1
        done
        tail -30 "$state/worker.log"
        exit 1
        ;;
    stop)
        if is_running worker worker.Worker; then kill "$(cat "$state/worker.pid")"; fi
        if is_running master master.Master; then kill "$(cat "$state/master.pid")"; fi
        ;;
    *)
        echo "用法 bash scripts/spark/single_node.sh start|stop" >&2
        exit 2
        ;;
esac
