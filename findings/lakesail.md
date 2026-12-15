# Spark on LakeSail (Sail) with OneLake Delta

## Setup
- **Engine:** Sail 0.7.3 (`pysail`; 0.8.0 in CI), started in-process by `connect.py` (`run.py sail <job>`, or the notebook). It's a Rust Spark Connect server with no JVM.
- **Client:** `pyspark-client` 4.1.1 (shared with Fabric Spark in one Python 3.13 environment) or `4.2.0` (`pysail` 0.7.3 rejects `4.3.0`; `pysail` 0.8.0 in CI supports `4.3.0`).
- **Storage & Format:** Delta tables (`--format delta`) on a schema-enabled OneLake Lakehouse (`abfss://.../Tables/`), directly interoperable with Fabric Spark on the exact same Delta table.
- **Inputs:** local files on the laptop, passed to the jobs as ordinary paths.
- **Auth:** one Entra token for `https://storage.azure.com/`, taken from `az login` (or Azure OIDC in GitHub Actions).

## Job tests (`run.py sail <job>`)
Run of 2026-12-15, Sail 0.7.3, from the laptop to a lakehouse in North Europe. Per run: `findings/local/jobs/sail-<job>.log`.

| Job | Result |
|---|---|
| `simple` | PASS (27.1 s locally; 4.3–5.3 s in CI on Sail 0.8.0), same answers as Fabric Spark |
| `etl` → `etl_check` | ALL PASS (58.9 s + 44.2 s): Python UDF, pandas UDF, windows, date-partitioned table |
| `coffee_gen` | FAIL at the last step. All naming checks pass (`USE SCHEMA`, `setCurrentDatabase`, 1-, 2- and 3-part names, `listTables`) and all 8 quarters of the 10M-order parameter were appended to `FACTSBASE`. The final `FACT_SALES` write failed with a OneLake blob `PUT` timeout after 10 retries (`retry_timeout: 180s - HTTP error: error sending request`) — laptop-to-OneLake network transfer, not Spark. |
| `coffee_bench` | Not meaningful: no `FACT_SALES` (only warm-up `Q00` ran) |
| `dml` | **29 of 35** pass, **0 WRONG**, 6 fail (up from 18/35 and 1 WRONG on 0.7.2; details below) |
| `tpch_gen` | `tpchgen-cli` on the laptop, SF1 into a local folder (8 tables, 346 MB) |
| `tpch` (SF1) | 8 tables loaded (`lineitem` 6,001,215 rows), **22/22** queries OK, **490.4 s** of query time (down from 865 s on 0.7.2; 7–57 s each, every scan crosses from the laptop to North Europe) |

**One non-standard branch.** **Sail can't replace a table on this catalog** ("Replace table is not supported yet"), and every job overwrites its outputs. So each job does `if ENGINE == "sail":` drop the table, then create it, `else:` overwrite it, right at each write and marked `NON-STANDARD`.

**How a job knows its engine:** Spark SQL `version()` returns Sail's own version (`0.7.3` / `0.8.0`) on Sail, while on Spark (including Fabric Spark 4.1.1) `spark.version` starts with `version()`.

**The storage token expires mid-run.** Sail reads the Entra token once, when the server starts, and never refreshes it. A run that outlives it (about 79 minutes from issue, and `az` may hand out one that's already half used) loses every later OneLake call with `400 Bad Request`. `connect.py` prints the token's expiry when it starts Sail.

**Table names are case-sensitive on this catalog.** A job writes `ETL_AGG_DAILY_COUNTRY`; `spark.table("spark_demo.ETL_AGG_DAILY_COUNTRY")` finds it and `spark.table("spark_demo.etl_agg_daily_country")` doesn't (`TABLE_OR_VIEW_NOT_FOUND`).

## `spark_connect.ipynb`
**41 of 41 pass on Sail 0.7.3** (run of 2026-12-15 through `connect.py`, per check: [`local/sail.csv`](local/sail.csv)). Catalog, DataFrame API, Spark SQL, Python, pandas and registered UDFs, and Delta append, insert, overwrite, `MERGE`, `UPDATE`, `DELETE`, `writeTo().append()` and partitioned `CREATE TABLE` all pass.

## DML / DDL matrix (`jobs/dml/dml.py`, Sail 0.7.3)
**29 of 35 checks pass, 0 WRONG, 6 fail** (0.7.2: 18 / 1 / 16; 0.7.1: 14 / 1 / 20).

| Result | Checks |
|---|---|
| PASS (29) | `INSERT VALUES` / `INSERT SELECT`, `INSERT OVERWRITE`, `DELETE WHERE`, `UPDATE WHERE`, `MERGE` upsert (`UPDATE SET *` / `INSERT *`), `MERGE` conditional DELETE, `MERGE WHEN NOT MATCHED BY SOURCE` DELETE and UPDATE, `TRUNCATE`, append `saveAsTable`, `insertInto`, `insertInto(overwrite=True)`, `writeTo.append`, `writeTo.overwritePartitions()`, `INSERT OVERWRITE` dynamic partition (fixed from WRONG in 0.7.2!), `CREATE TABLE ... PARTITIONED BY (days())`, `ALTER TABLE ADD / RENAME / DROP COLUMN`, append with `mergeSchema`, `DROP TABLE`, metadata `.snapshots` (SQL, `spark.table`, 1-part after `USE`) and `.history`, time travel `TIMESTAMP AS OF` and `VERSION AS OF`, `CALL system.rollback_to_snapshot` |
| FAIL (6) | `writeTo.overwrite(cond)`: predicate overwrite supports only identity-partition columns |
| FAIL | `CTAS` (`CREATE OR REPLACE`): "Replace table is not supported yet" |
| FAIL | `ALTER TABLE RENAME TO`: "not supported: RENAME TABLE for catalog onelake" |
| FAIL | Persistent `CREATE VIEW`: "Failed to create view ... 404 Not Found" from the OneLake catalog |
| FAIL | `spark.read.format(...).load("t.snapshots")` and `as-of-timestamp` read option: table location must be an absolute path or URL |

## Gotchas
- **ANSI mode is on, as in Spark 4.** A bad `to_timestamp()` or `cast` raises an error instead of returning NULL. The jobs are Spark 3.5 code, so `connect.py` sets `spark.sql.ansi.enabled=false` and `spark.sql.session.timeZone=UTC`.
- **Name the table format.** Every job passes `--format delta` (default `delta`).
- **The catalog list is read once, at server start.** Setting `SAIL_CATALOG__LIST` after `SparkConnectServer()` starts has no effect.
- **Shared Delta interop (CI verified):** LakeSail and Fabric Spark both read and write the exact same Delta table (`dbo.shared_delta_ci`) on OneLake using the same `pyspark-client` `4.1.1`.
