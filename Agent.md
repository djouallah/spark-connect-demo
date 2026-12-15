# Spark Connect demo

## INVARIANT: Spark Connect only
Every engine is reached from the laptop over Spark Connect, through `connect.py`. No job submission, no
platform-side runner: the jobs run in the laptop's Python, and only their Spark plans go to the engine.

## INVARIANT: job code is pure PySpark / Spark SQL
The whole point of this repo is to test what Spark supports on each platform.
- Jobs in `jobs/` use only the PySpark DataFrame API and `spark.sql()` with Spark SQL syntax.
- **Never** use platform-specific SQL or APIs in a job: no platform SDK sessions, no platform-only syntax, no passthrough of any kind.
- Jobs name no platform: data paths, schema names and table format come in as job arguments (`--raw`, `--schema`, `--format`, ...).
- If a Spark API or Spark SQL statement fails, that failure **is the finding**. Log it, report it and record it in `findings/<platform>.md`. Do not work around it with platform SQL.
- Engine differences are the point of the repo. Each job detects `ENGINE` (`sail`, or `spark` for Spark itself, including Fabric Spark) at the top. Where an engine needs something different, write it inline at that spot as `if ENGINE == "<engine>": ... else: <standard Spark>`, marked `NON-STANDARD`, and record it in `findings/<engine>.md`. Don't add helper modules, per-engine files or abstractions: each job stays one plain Spark script.
- Tooling (`connect.py`, `run.py`, `platforms/`) may use platform APIs: starting a server, opening a session, uploading local data to OneLake.

## INVARIANT: Table format via `--format`
Jobs accept `--format` (default `iceberg` for Sail on OneLake Iceberg catalog; `delta` for Fabric Lakehouse).

## Layout
- `jobs/<test>/`: one folder per test (`simple`, `etl`, `coffee`, `dml`, `tpch`) with its portable Spark job(s) and its `data/`.
- `connect.py`: `connect(endpoint)` opens the Spark Connect session: `sail` (in-process Sail server, OneLake Iceberg catalog), `fabric` (Fabric Spark Livy Connect via `arshadali-dev/fabric-spark-livy-connect`), or any `sc://` URL.
- `run.py`: `run.py <endpoint> <job>` runs a job as a test. `JOBS` holds every endpoint-specific job argument. Each run's output goes to `findings/local/jobs/<endpoint>-<job>.log`.
- `spark_connect.ipynb`: 41 pure-Spark checks (catalog, DataFrame, SQL, UDFs, table writes) on `ENDPOINT`, through `connect.py`. Results go to `findings/local/<endpoint>.csv`.
- Interpreters: a single Python 3.13 environment (`.venv-fabric`, provisioned via `platforms/fabric/install.ps1`) holds `pysail`, `fabric-spark-livy-connect`, `microsoft-fabric-livy`, `pyspark-client` 4.1.1, and `tpchgen-cli` so local LakeSail tests and remote Fabric execution use the exact same client. (An optional `.venv` with `pysail` + `pyspark-client` 4.2.0 also works for Sail-only testing.)
- `findings/`: the results, one file per platform.
