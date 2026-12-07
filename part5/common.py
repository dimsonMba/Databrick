"""Shared helpers: Spark session in local mode, task-time stats, hardware report."""
import json
import os
import platform
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
RESULTS = ROOT / "results"
JAVA_HOME_DEFAULT = "/opt/homebrew/opt/openjdk@21"   # Homebrew Java on macOS


def ensure_java():
    if "JAVA_HOME" not in os.environ and Path(JAVA_HOME_DEFAULT).exists():
        os.environ["JAVA_HOME"] = JAVA_HOME_DEFAULT


def get_spark(cores, app, shuffle_partitions=None, extra=None, driver_mem="6g"):
    """Local-mode Spark with exactly `cores` worker threads (local[N])."""
    ensure_java()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    b = (SparkSession.builder
         .master(f"local[{cores}]")
         .appName(app)
         .config("spark.driver.memory", driver_mem)
         .config("spark.driver.host", "localhost")
         .config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.sql.shuffle.partitions", str(shuffle_partitions or 2 * cores))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.local.dir", str(ROOT / ".tmp" / "spark-local")))
    for k, v in (extra or {}).items():
        b = b.config(k, str(v))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def _rest(spark, path):
    sc = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}{path}"
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.load(r)


def stage_task_stats(spark, job_group):
    """Per-stage task run times (ms) for every job tagged with `job_group`.

    Reads the same numbers the Spark UI shows, through its REST API.
    """
    jobs = []
    for _ in range(40):                       # listener bus is asynchronous
        jobs = [j for j in _rest(spark, "/jobs") if j.get("jobGroup") == job_group]
        if jobs and all(j["status"] != "RUNNING" for j in jobs):
            break
        time.sleep(0.25)
    stats = []
    for sid in sorted({s for j in jobs for s in j["stageIds"]}):
        for att in _rest(spark, f"/stages/{sid}"):
            if att["status"] != "COMPLETE":
                continue                       # SKIPPED stages reuse earlier shuffle output
            tasks = _rest(spark, f"/stages/{sid}/{att['attemptId']}/taskList?length=100000")
            t = sorted(x["taskMetrics"]["executorRunTime"] for x in tasks if x.get("taskMetrics"))
            if not t:
                continue
            stats.append({
                "stage_id": sid,
                "name": att["name"][:60],
                "num_tasks": len(t),
                "shuffle_read_mb": round(att.get("shuffleReadBytes", 0) / 2**20, 2),
                "task_ms_median": t[len(t) // 2],
                "task_ms_max": t[-1],
                "task_ms_sum": sum(t),
            })
    return stats


def hardware_info():
    def sh(cmd):
        try:
            return subprocess.run(cmd, capture_output=True, text=True, timeout=10).stdout.strip()
        except Exception:
            return ""

    ensure_java()
    java = subprocess.run([str(Path(os.environ.get("JAVA_HOME", "")) / "bin" / "java"), "-version"],
                          capture_output=True, text=True).stderr.splitlines()
    import pyspark
    mem = sh(["sysctl", "-n", "hw.memsize"])
    return {
        "cpu": sh(["sysctl", "-n", "machdep.cpu.brand_string"]) or platform.processor(),
        "logical_cores": os.cpu_count(),
        "performance_cores": sh(["sysctl", "-n", "hw.perflevel0.physicalcpu"]),
        "efficiency_cores": sh(["sysctl", "-n", "hw.perflevel1.physicalcpu"]),
        "memory_gb": round(int(mem) / 2**30, 1) if mem.isdigit() else None,
        "os": platform.platform(),
        "python": platform.python_version(),
        "java": java[0] if java else "",
        "spark": pyspark.__version__,
    }


def write_json(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, default=str))
