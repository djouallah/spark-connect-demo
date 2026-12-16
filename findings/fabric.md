# Spark on Microsoft Fabric (Fabric Spark Livy Connect)

## Setup
- **Engine:** Microsoft Fabric Runtime 2.0 (Spark `4.1.1`), reached remotely from the laptop through the public community preview [Fabric Spark Livy Connect](https://github.com/arshadali-dev/fabric-spark-livy-connect) (`fabric-spark-livy-connect` `1.0.1.dev1` + `microsoft-fabric-livy` `0.1.0.dev2`, commit `bc3b29f8`). Not an official Microsoft connector.
- **Client:** `pyspark-client` `4.1.1` on Python 3.13 (`.venv-fabric`, provisioned via `platforms/fabric/install.ps1`). The same environment also installs `pysail`, so local LakeSail tests and remote Fabric execution share one client.
- **Tables:** Delta (`--format delta`) in a schema-enabled Fabric Lakehouse (`FABRIC_SPARK_LAKEHOUSE=<workspace id>/<lakehouse id>`).
- **Inputs:** Local `jobs/<test>/data/` folders are uploaded once by `run.py` to OneLake `Files/raw/<test>/` over ADLS Gen2 DFS REST, then passed to the job as `abfss://` paths.
- **Auth:** Azure CLI (`az login`) via `authentication="azure-cli"`, `livy_client="sdk"`.
- **Session conf:** `spark.sql.session.timeZone=UTC`, `spark.sql.ansi.enabled=false` (jobs are Spark 3.5 code). Python UDF jobs (`etl`, `spark_connect.ipynb`) opt in via `allow_python_udfs=True`. `tpch` raises the typed-result cap to `max_result_rows=100_000`, `max_result_bytes=16 MiB` (defaults 10,000 rows / 1 MB) so Q16's 18,314 rows can be collected.

## Job tests (`run.py fabric <job>`)
Run of 2026-12-15, `fabric-spark-livy-connect` `1.0.1.dev1`, `microsoft-fabric-livy` `0.1.0.dev2`, `pyspark-client` `4.1.1`, Fabric Spark `4.1.1`. Per run: `findings/local/jobs/fabric-<job>.log`.

| Job | Result |
|---|---|
| `simple` | PASS (58.9 s), same answers as LakeSail |
| `etl` → `etl_check` | ALL PASS (148.3 s + 70.0 s): Python UDF, pandas UDF (`allow_python_udfs=True`), windows, date-partitioned Delta table, 15/15 verification checks |
| `coffee_gen` | PASS (356.6 s): 10M-order parameter, all naming checks pass (`USE SCHEMA`, `setCurrentDatabase`, `listTables`), `FACT_SALES` written as Delta |
| `coffee_bench` | PASS (386.7 s): 18/18 queries OK, including 3 `CREATE OR REPLACE TABLE ... USING delta AS` |
| `dml` (`--format delta`) | **28 of 31 PASS, 0 WRONG, 3 FAIL** across standard Spark Delta DML/DDL/time-travel (`INSERT`, `UPDATE`, `DELETE`, all 4 `MERGE` variants, `TRUNCATE`, `writeTo`, `CTAS`, `ALTER TABLE ADD/RENAME/DROP COLUMN`, `RENAME TO`, `mergeSchema`, `CREATE VIEW`, `TIMESTAMP AS OF`, `VERSION AS OF 0`, `versionAsOf`). The 3 failures are connector-level exclusions: `spark.sql.sources.partitionOverwriteMode` allowlist, `DESCRIBE HISTORY` unsupported DESCRIBE syntax, and `RESTORE TABLE` unsupported SQL command |
| `tpch` (SF1, `--format delta`) | 8 tables verified in `tpch_sf1` (`lineitem` 6,001,215 rows). **Q01–Q15 OK** (7.3–20.1 s each). **Q16 FAIL** (`DATA_LOSS: The remote typed result exceeds max_result_rows; no rows were returned` — Q16 returns 18,314 rows), which poisons the client for Q17–Q22 and the final `TIMINGS` write |

## `spark_connect.ipynb`
**41 of 41 pass on Fabric Spark 4.1.1** (run of 2026-12-15 through `connect.py` with `FORMAT="delta"` and `allow_python_udfs=True`, per check: [`local/fabric.csv`](local/fabric.csv)). Catalog, DataFrame API, Spark SQL, Python, pandas and registered UDFs, and Delta append, insert, overwrite, `MERGE`, `UPDATE`, `DELETE`, `writeTo().append()`, and partitioned `CREATE TABLE` all pass.

## Key findings & differences from local LakeSail
- **Same client, zero job changes:** Every pure PySpark job (`simple`, `etl`, `etl_check`, `coffee_gen`, `coffee_bench`, `tpch`) runs unchanged on both LakeSail (local) and Fabric Spark (remote) using `pyspark-client` `4.1.1` and Delta tables (`--format delta`). Only data paths (local path vs `abfss://`) differ in `run.py`.
- **`max_result_rows` limit on `collect()`:** TPC-H Q16 returns 18,314 rows and hits `DATA_LOSS: The remote typed result exceeds max_result_rows; no rows were returned.`
- **Client poisoning after a remote failure:** After a `DATA_LOSS` (`tpch` Q16) error, subsequent operations on the same `FabricSparkSession` immediately fail with `INTERNAL: A prior operation failed; close this client.`
- **Connector SQL exclusions (work in standard Fabric Spark Delta):** Changing `spark.sql.sources.partitionOverwriteMode` is rejected by the session SQL allowlist; `DESCRIBE HISTORY` and `RESTORE TABLE` are rejected as unsupported SQL commands.
- **Shared Delta interop (CI verified):** Both Fabric Spark and LakeSail read and write the exact same Delta table (`dbo.shared_delta_ci`) on OneLake using the same `pyspark-client` `4.1.1`.
