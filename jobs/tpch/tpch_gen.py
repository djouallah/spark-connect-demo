"""Generate TPC-H parquet with tpchgen-cli into --raw, one folder per table (what tpch.py --raw reads).

    --raw <destination>  [--sf 1]  [--force]

tpchgen-cli runs where this script runs (the laptop, under run.py) and writes straight into --raw, a local
folder. A table whose --raw folder already has the TPC-H row count (read through Spark) is skipped.
"""
import logging, math, shutil, subprocess, sys, time
from pathlib import Path
from pyspark.sql import SparkSession

log = logging.getLogger("quack.tpch_gen")
log.setLevel(logging.INFO)
spark = SparkSession.builder.getOrCreate()


def arg(name, default=None):
    """Job argument `--name value`. Every platform-specific value (paths, schema, format) comes in this way."""
    if name in sys.argv:
        return sys.argv[sys.argv.index(name) + 1]
    if default is None:
        raise SystemExit(f"missing job argument {name}")
    return default


RAW = arg("--raw").rstrip("/")
SF = int(arg("--sf", "1"))
FORCE = "--force" in sys.argv
TABLES = ("lineitem", "orders", "partsupp", "part", "customer", "nation", "region", "supplier")
MIB_PER_SF = {"lineitem": 221, "orders": 61, "partsupp": 43, "customer": 14, "part": 7,
              "supplier": 1, "nation": 1, "region": 1}   # measured at SF1
PART_MIB = 128                                 # many small files: one 221 MiB file loaded in 174 s vs 16 x 14 MiB in 14 s
EXPECTED = {"orders": 1_500_000 * SF, "partsupp": 800_000 * SF, "part": 200_000 * SF, "customer": 150_000 * SF,
            "supplier": 10_000 * SF, "nation": 25, "region": 5, "lineitem": 6_000_000 * SF}


# Which engine runs this script. Every `if ENGINE == ...` below is a difference between engines (findings/<engine>.md).
# Spark SQL version() is the engine's own version: spark.version starts with it on Spark (vendor builds add a suffix),
# not on Sail.
ENGINE = "spark" if spark.version.startswith(spark.sql("SELECT version()").first()[0].split()[0]) else "sail"
log.info("ENGINE|%s", ENGINE)


def done(t):
    """True if <RAW>/<t>/ already holds the TPC-H row count."""
    if FORCE:
        return False
    try:
        n = spark.read.parquet(f"{RAW}/{t}/").count()
    except Exception:
        return False
    return abs(n - EXPECTED[t]) <= EXPECTED[t] * 0.001 if t == "lineitem" else n == EXPECTED[t]


todo = [t for t in TABLES if not done(t)]
log.info("CHECK|to generate: %s", ",".join(todo) or "nothing")

exe = shutil.which("tpchgen-cli") or str(Path(sys.executable).parent / "tpchgen-cli")
if todo and not Path(exe).exists():
    raise SystemExit("tpchgen-cli not installed (pip install tpchgen-cli)")

for t in todo:
    parts = max(1, math.ceil(SF * MIB_PER_SF[t] / PART_MIB))
    shutil.rmtree(Path(RAW) / t, ignore_errors=True)
    g0 = time.time()
    for part in range(1, parts + 1):
        p = subprocess.run([exe, "parquet", "-s", str(SF), "--tables", t, "--parts", str(parts), "--part", str(part),
                            "--output-dir", RAW, "--no-progress"], capture_output=True, text=True)
        if p.returncode:
            raise SystemExit(f"tpchgen-cli failed for {t} part {part}: {p.stderr[-800:]}")
    log.info("GEN|%s|%d parts|gen %.2fs", t, parts, time.time() - g0)

log.info("DONE|sf=%d|generated %d tables into %s", SF, len(todo), RAW)
