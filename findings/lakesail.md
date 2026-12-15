# Spark on LakeSail (Sail) with OneLake Delta

## Setup
- **Engine:** Sail `0.8.0` (`pysail`), started in-process by `connect.py` (`run.py sail <job>`, or the notebook) on the GitHub Actions runner (`ubuntu-latest`). It's a Rust Spark Connect server with no JVM.
- **Client:** `pyspark-client` `4.1.1` (shared with Fabric Spark in one Python 3.13 environment) or `4.3.0`.
- **Storage & Format:** Delta tables (`--format delta`) written directly to a schema-enabled OneLake Lakehouse (`abfss://.../Tables/`), directly interoperable with Fabric Spark on the exact same Delta table.
- **Auth:** Entra token for `https://storage.azure.com/` via Azure OIDC (`azure/login@v2`) in GitHub Actions or `az login`.

## Job tests (`run.py sail <job>`)
Run of 2026-12-15 on GitHub Actions (`#49531890534`), Sail `0.8.0`, `pyspark-client` `4.3.0`, Delta on OneLake (`mimtest/test`). Per run: `findings/local/jobs/sail-<job>.log`.

| Job | Result |
|---|---|
| `simple` | PASS (**3.3 s**), same answers as Fabric Spark |
| `etl` → `etl_check` | `etl` PASS (**9.4 s**): Python UDF, pandas UDF, windows, date-partitioned Delta table (`etl_check` 15/15 PASS) |
| `coffee_gen` | PASS (**82.2 s**): 10M-order parameter, all 8 quarters + `FACT_SALES` (**14,419,492 Delta rows** written in 16.7 s) |
| `dml` | **30 of 31 PASS, 0 WRONG, 1 FAIL** across standard Spark Delta DML/DDL/time-travel (`INSERT`, `UPDATE`, `DELETE`, all 4 `MERGE` variants, `TRUNCATE`, `writeTo`, dynamic partition overwrite, `CTAS`, `ALTER TABLE ADD/RENAME/DROP COLUMN`, `RENAME TO`, `mergeSchema`, `CREATE VIEW`, `DESCRIBE HISTORY`, `TIMESTAMP AS OF`, `VERSION AS OF 0`, `versionAsOf`). Only `RESTORE TABLE TO VERSION AS OF 0` fails (`RESTORE` not parsed yet) |
| `tpch_gen` | `tpchgen-cli` 4.0.0, SF1 into local parquet (8 tables, **13.1 s**) |
| `tpch` (SF1) | 8 Delta tables loaded into OneLake (`lineitem` 6,001,215 rows) + **22/22** queries OK in **55.0 s** total query time (79.0 s wall) |

## `spark_connect.ipynb`
**41 of 41 pass on Sail 0.8.0 (Delta)** (run of 2026-12-15 on GitHub Actions, per check: [`local/sail.csv`](local/sail.csv)). Catalog, DataFrame API, Spark SQL, Python, pandas and registered UDFs, and Delta append, insert, overwrite, `MERGE`, `UPDATE`, `DELETE`, `writeTo().append()`, and partitioned `CREATE TABLE` all pass.

## Shared Delta Interop (CI verified)
LakeSail `0.8.0` and Fabric Spark `4.1.1` both read and write the exact same Delta table (`dbo.shared_delta_ci`) on OneLake using the same `pyspark-client` `4.1.1` (Fabric creates → Sail reads & appends → Fabric reads, updates & inserts → Sail reads back identically).
