"""Run a job from jobs/ as a test, over Spark Connect from the laptop. Every endpoint-specific value the jobs
need is in JOBS below; connect.py opens the session. The output is also written to findings/local/jobs/.

    .venv/Scripts/python run.py sail etl                    # pysail + pyspark-client
    .venv-fabric/Scripts/python run.py fabric etl           # fabric-spark-livy-connect (Python 3.13)
    python run.py sail tpch --args --sf 10                  # extra job arguments

Needs `az login` (sail, fabric) and the repo-root .env (see .env.example).
"""
import argparse, logging, os, runpy, sys, time, traceback
from pathlib import Path
from connect import ROOT, connect, sail_schema  # also loads the repo-root .env


def local(p):
    return (ROOT / p).resolve().as_posix()


def fabric_raw():
    ws, lh = os.environ["FABRIC_SPARK_LAKEHOUSE"].split("/")
    return f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/{lh}/Files/raw"


def upload_onelake(folder):
    """Tooling, not a job: copy jobs/<x>/data to OneLake Files/raw/<x>/ (ADLS Gen2 DFS REST)."""
    import requests
    from azure.identity import AzureCliCredential
    ws, lh = os.environ["FABRIC_SPARK_LAKEHOUSE"].split("/")
    dfs = f"https://onelake.dfs.fabric.microsoft.com/{ws}/{lh}/Files/raw"
    s = requests.Session()
    s.headers.update({"Authorization": "Bearer " + AzureCliCredential().get_token(
        "https://storage.azure.com/.default").token, "x-ms-version": "2023-11-03"})
    src = ROOT / folder
    sent = 0
    for f in sorted(p for p in src.rglob("*") if p.is_file()):
        url = f"{dfs}/{src.parent.name}/{f.relative_to(src).as_posix()}"
        size = f.stat().st_size
        head = s.head(url)
        if head.ok and int(head.headers.get("Content-Length", -1)) == size:
            continue
        s.put(url, params={"resource": "file"}).raise_for_status()
        with open(f, "rb") as fh:
            pos = 0
            while chunk := fh.read(64 << 20):
                s.patch(url, params={"action": "append", "position": pos}, data=chunk).raise_for_status()
                pos += len(chunk)
        s.patch(url, params={"action": "flush", "position": size}).raise_for_status()
        sent += 1
    print(f"upload {folder} -> Files/raw/{src.parent.name}: {sent} file(s) sent")


# endpoint: name: job file, job arguments, result table to show
JOBS = {
    "sail": {
        "simple":       dict(job="jobs/simple/simple.py", args=["--table", "dbo.simple_demo"], result="dbo.simple_demo"),
        "etl":          dict(job="jobs/etl/etl.py", args=["--raw", local("jobs/etl/data"), "--schema", "spark_demo"],
                             result="spark_demo.ETL_AGG_DAILY_COUNTRY"),
        "etl_check":    dict(job="jobs/etl/check.py",
                             args=["--expected", local("jobs/etl/data/expected/expected.json"), "--schema", "spark_demo"]),
        "coffee_gen":   dict(job="jobs/coffee/coffee_gen.py",
                             args=["--raw", local("jobs/coffee/data/coffee_dims"), "--schema", "coffee"]),
        "coffee_bench": dict(job="jobs/coffee/coffee_bench.py",
                             args=["--sql", local("jobs/coffee/data/coffee_sql/queries.sql"), "--schema", "coffee"],
                             result="coffee.TIMINGS_SPARK"),
        "dml":          dict(job="jobs/dml/dml.py", args=["--schema", "dml", "--tag", "sail"], result="dml.RESULTS_SAIL"),
        "tpch_gen":     dict(job="jobs/tpch/tpch_gen.py", args=["--raw", local("jobs/tpch/data/sf1")]),
        "tpch":         dict(job="jobs/tpch/tpch.py", args=["--raw", local("jobs/tpch/data/sf1"), "--schema", "tpch_sf1",
                                                            "--sql", local("jobs/tpch/data/tpch_sql/tpch.sql")],
                             result="tpch_sf1.TIMINGS"),
    },
    # Fabric reads abfss:// paths from OneLake; local data folders are uploaded to Files/raw/ first.
    # Fabric Lakehouse tables use Delta (--format delta).
    "fabric": {
        "simple":       dict(job="jobs/simple/simple.py", args=["--table", "dbo.simple_demo", "--format", "delta"],
                             result="dbo.simple_demo"),
        "etl":          dict(job="jobs/etl/etl.py", data="jobs/etl/data",
                             args=["--raw", "{RAW}/etl", "--schema", "spark_demo", "--format", "delta"],
                             result="spark_demo.ETL_AGG_DAILY_COUNTRY", session=dict(allow_python_udfs=True)),
        "etl_check":    dict(job="jobs/etl/check.py", data="jobs/etl/data",
                             args=["--expected", "{RAW}/etl/expected/expected.json", "--schema", "spark_demo"]),
        "coffee_gen":   dict(job="jobs/coffee/coffee_gen.py", data="jobs/coffee/data",
                             args=["--raw", "{RAW}/coffee/coffee_dims", "--schema", "coffee", "--format", "delta"]),
        "coffee_bench": dict(job="jobs/coffee/coffee_bench.py", data="jobs/coffee/data",
                             args=["--sql", "{RAW}/coffee/coffee_sql/queries.sql", "--schema", "coffee", "--format", "delta"],
                             result="coffee.TIMINGS_SPARK"),
        "dml":          dict(job="jobs/dml/dml.py", args=["--schema", "dml", "--tag", "fabric", "--format", "delta"],
                             result="dml.RESULTS_FABRIC"),
        "tpch":         dict(job="jobs/tpch/tpch.py", data="jobs/tpch/data",
                             args=["--raw", "{RAW}/tpch/sf1", "--schema", "tpch_sf1",
                                   "--sql", "{RAW}/tpch/tpch_sql/tpch.sql", "--format", "delta"],
                             result="tpch_sf1.TIMINGS",
                             # Q16 returns 18,314 rows; the connector default caps typed results at 10,000 rows / 1 MB.
                             session=dict(max_result_rows=100_000, max_result_bytes=16 * 1024 * 1024)),
    },
}


class Tee:
    def __init__(self, *streams): self.streams = streams
    def write(self, s):
        for t in self.streams:
            t.write(s)
    def flush(self):
        for t in self.streams:
            t.flush()


p = argparse.ArgumentParser()
p.add_argument("endpoint", choices=JOBS)
p.add_argument("name", help="a job name from JOBS, or a path to any .py job")
p.add_argument("--args", nargs=argparse.REMAINDER, default=[], help="extra arguments passed to the job")
a = p.parse_args()
cfg = JOBS[a.endpoint][a.name] if a.name in JOBS[a.endpoint] else dict(job=str(Path(a.name).resolve()))
job = ROOT / cfg["job"]                        # an absolute job path stays as is
name = a.name if a.name in JOBS[a.endpoint] else job.stem

log_path = ROOT / "findings" / "local" / "jobs" / f"{a.endpoint}-{name}.log"
log_path.parent.mkdir(parents=True, exist_ok=True)
log_file = open(log_path, "w", encoding="utf-8")
sys.stdout = Tee(sys.__stdout__, log_file)
logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s", stream=sys.stdout)
for noisy in ("py4j", "azure", "urllib3", "httpx", "fabric"):
    logging.getLogger(noisy).setLevel(logging.WARNING)

try:
    if a.endpoint == "fabric" and cfg.get("data"):
        upload_onelake(cfg["data"])
    spark, close, info = connect(a.endpoint, **cfg.get("session", {}))
except Exception as e:
    print(f"setup FAILED {type(e).__name__}: {' '.join(str(e).split())[:1500]}")
    sys.exit(1)
try:
    raw_base = fabric_raw() if a.endpoint == "fabric" else ""
    job_args = [x.replace("{RAW}", raw_base) for x in cfg.get("args", [])] + a.args
    print(f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} {a.endpoint}: {info['url']} | client {info['client']} | "
          f"engine {info['engine']}\njob {name}: {' '.join(job_args)}")

    sys.argv = [str(job)] + job_args
    if info.get("warehouse") and "--schema" in job_args:
        # Tooling: place the job's schema at Tables/<schema> before the job's own CREATE SCHEMA (a no-op then).
        sail_schema(spark, info["warehouse"], job_args[job_args.index("--schema") + 1])
    t0, status = time.time(), "DONE"
    try:
        runpy.run_path(str(job), init_globals={"spark": spark}, run_name="__main__")
    except SystemExit as e:
        status = f"EXIT {e.code}" if e.code else "DONE"
    except Exception as e:
        at = [f for f in traceback.extract_tb(e.__traceback__) if Path(f.filename) == job]
        status = f"FAILED {type(e).__name__}: {' '.join(str(e).split())[:1500]}" + (
            f"\n  at {job.name}:{at[-1].lineno}: {at[-1].line}" if at else "")
    print(f"\njob {name}: {status} in {time.time() - t0:.1f}s")

    if cfg.get("result") and status == "DONE":
        try:
            spark.table(cfg["result"]).show(50, truncate=False)
        except Exception as e:
            status = f"result table read failed: {type(e).__name__}: {' '.join(str(e).split())[:1500]}"
            print(status)
finally:
    close()
sys.exit(0 if status == "DONE" else 1)
