# Spark on LakeSail (Sail) with the OneLake Iceberg catalog

## Setup
- **Engine:** Sail 0.7.3 (`pysail`; 0.7.2 on 2026-10-06, 0.7.1 until 2026-10-01), started in-process by `connect.py` (`run.py sail <job>`, or the notebook). It's a Rust Spark Connect server with no JVM.
- **Client:** `pyspark-client` 4.2.0 (`pysail` 0.7.3 rejects `pyspark-client` 4.3.0 with `unsupported PySpark version: 4.3.0`; `pyspark-client` 4.1.1 also works, allowing local Sail and remote Fabric Spark to share one Python 3.13 environment). `spark_connect.ipynb` was also verified with PySpark 3.5.6.
- **Catalog:** Sail's built-in `onelake` catalog (`api="iceberg"`) on a schema-enabled OneLake lakehouse. Tables are written as Iceberg to OneLake.
- **Inputs:** local files on the laptop, passed to the jobs as ordinary paths.
- **Auth:** one Entra token for `https://storage.azure.com/`, taken from `az login`. Sail has no credential vending, so `connect.py` passes the token twice: `bearer_token` for the catalog and `AZURE_STORAGE_TOKEN` for the files.

## Job tests (`run.py sail <job>`)
Run of 2026-12-15, Sail 0.7.3, `pyspark-client` 4.2.0, from the laptop to a lakehouse in North Europe. Per run: `findings/local/jobs/sail-<job>.log`.

| Job | Result |
|---|---|
| `simple` | PASS (27.1 s), same answers as Fabric Spark |
| `etl` → `etl_check` | ALL PASS (58.9 s + 44.2 s): Python UDF, pandas UDF, windows, a date-partitioned Iceberg table |
| `coffee_gen` | FAIL at the last step. All naming checks pass (`USE SCHEMA`, `setCurrentDatabase`, 1-, 2- and 3-part names, `listTables`) and all 8 quarters of the 10M-order parameter were appended to `FACTSBASE`. The final `FACT_SALES` write failed with a OneLake blob `PUT` timeout after 10 retries (`retry_timeout: 180s - HTTP error: error sending request`) — laptop-to-OneLake network transfer, not Spark. |
| `coffee_bench` | Not meaningful: no `FACT_SALES` (only warm-up `Q00` ran) |
| `dml` | **29 of 35** pass, **0 WRONG**, 6 fail (up from 18/35 and 1 WRONG on 0.7.2; details below) |
| `tpch_gen` | `tpchgen-cli` on the laptop, SF1 into a local folder (8 tables, 346 MB) |
| `tpch` (SF1) | 8 tables already loaded in OneLake Iceberg (`lineitem` 6,001,215 rows), **22/22** queries OK, **490.4 s** of query time (down from 865 s on 0.7.2; 7–57 s each, every scan crosses from the laptop to North Europe) |

**One non-standard branch.** **Sail can't replace a table on this catalog** ("Replace table is not supported yet"), and every job overwrites its outputs. So each job does `if ENGINE == "sail":` drop the table, then create it, `else:` overwrite it, right at each write and marked `NON-STANDARD`.

**How a job knows its engine:** Spark SQL `version()` returns Sail's own version (`0.7.3`) on Sail, while on Spark (including Fabric Spark 4.1.1) `spark.version` starts with `version()`.

**The storage token expires mid-run.** Sail reads the Entra token once, when the server starts, and never refreshes it. A run that outlives it (about 79 minutes from issue, and `az` may hand out one that's already half used) loses every later OneLake call with "Failed to load table ...: response error: status code 400 Bad Request". `connect.py` prints the token's expiry when it starts Sail.

**Table names are case-sensitive on this catalog.** A job writes `ETL_AGG_DAILY_COUNTRY`; `spark.table("spark_demo.ETL_AGG_DAILY_COUNTRY")` finds it and `spark.table("spark_demo.etl_agg_daily_country")` doesn't (`TABLE_OR_VIEW_NOT_FOUND`). Spark resolves identifiers case-insensitively by default.

## `spark_connect.ipynb`
**41 of 41 pass on Sail 0.7.3** (run of 2026-12-15 through `connect.py`, per check: [`local/sail.csv`](local/sail.csv)). Catalog, DataFrame API, Spark SQL, Python, pandas and registered UDFs, and Iceberg append, insert, overwrite, `MERGE`, `UPDATE`, `DELETE`, `writeTo().append()` and partitioned `CREATE TABLE` all pass.

On Sail 0.7.1 (2026-09-27) it was 38 of 41 (`MERGE`, `DELETE`, `UPDATE` failed); 0.7.2 unified row-level operations and brought it to 41 of 41, and 0.7.3 keeps 41 of 41.

## DML / DDL matrix (`jobs/dml/dml.py`, Iceberg on OneLake, Sail 0.7.3)
**29 of 35 checks pass, 0 WRONG, 6 fail** (0.7.2: 18 / 1 / 16; 0.7.1: 14 / 1 / 20).

| Result | Checks |
|---|---|
| PASS (29) | `INSERT VALUES` / `INSERT SELECT`, `INSERT OVERWRITE`, `DELETE WHERE`, `UPDATE WHERE`, `MERGE` upsert (`UPDATE SET *` / `INSERT *`), `MERGE` conditional DELETE, `MERGE WHEN NOT MATCHED BY SOURCE` DELETE and UPDATE, `TRUNCATE`, append `saveAsTable`, `insertInto`, `insertInto(overwrite=True)`, `writeTo.append`, `writeTo.overwritePartitions()`, `INSERT OVERWRITE` dynamic partition (fixed from WRONG in 0.7.2!), `CREATE TABLE ... PARTITIONED BY (days())`, `ALTER TABLE ADD / RENAME / DROP COLUMN`, append with `mergeSchema`, `DROP TABLE`, metadata `.snapshots` (SQL, `spark.table`, 1-part after `USE`) and `.history`, time travel `TIMESTAMP AS OF` and `VERSION AS OF`, `CALL system.rollback_to_snapshot` |
| FAIL (6) | `writeTo.overwrite(cond)`: "Iceberg predicate overwrite supports only identity-partition columns; use DELETE ... WHERE followed by INSERT for 'id'" |
| FAIL | `CTAS` (`CREATE OR REPLACE`): "Replace table is not supported yet" |
| FAIL | `ALTER TABLE RENAME TO`: "not supported: RENAME TABLE for catalog onelake" |
| FAIL | Persistent `CREATE VIEW`: "Failed to create view ... 404 Not Found" from the OneLake catalog |
| FAIL | `spark.read.format("iceberg").load("t.snapshots")` and `as-of-timestamp` read option: "Iceberg table location must be an absolute path or URL" |

**The 0.7.1 workaround now hurts.** On 0.7.1, DELETE/UPDATE/MERGE needed `write.*.mode=merge-on-read` set at create time, and `dml.py` did that on Sail. On 0.7.2 the same properties make `UPDATE` fail ("merge-on-read requires format-version 3") and `DELETE` fail ("float and double cannot be equality delete keys"), and the metadata checks after them: 15 / 1 / 19. The branch now only drops and creates, and the default copy-on-write passes.

## Table writes (probed on Sail 0.7.1)
| Works | Fails |
|---|---|
| `CREATE SCHEMA`, `DROP TABLE IF EXISTS` | `USE <schema>`: "expected 'DATABASE', 'SCHEMA', 'NAMESPACE', or 'CATALOG'". Spark SQL accepts the bare form. |
| `saveAsTable`, mode append (new or existing table) or errorifexists | `saveAsTable`, mode **overwrite** (new or existing table): "Replace table is not supported yet" |
| `CREATE TABLE ... USING iceberg AS SELECT` | `CREATE OR REPLACE TABLE ... AS`: same "Replace table" error |
| `writeTo(t).using("iceberg").create()` | `writeTo(t).createOrReplace()`: same "Replace table" error |
| `CREATE TABLE (...) USING iceberg`, including `TBLPROPERTIES (...)` | `writeTo(t).overwrite(df.id > 0)`: "attribute id is missing from the schema" |
| `INSERT INTO`, `INSERT OVERWRITE`, `insertInto(t, overwrite=True)` | `DELETE`: "Iceberg DELETE with `write.delete.mode=copy-on-write` is not supported yet; set `write.delete.mode=merge-on-read`" |
| `USE SCHEMA <schema>` (the jobs use this form now) | `TRUNCATE TABLE`: not parsed |
| | `ALTER TABLE ... SET TBLPROPERTIES`: "ALTER TABLE is not yet supported for catalog-managed Iceberg tables" |
| | `DELETE ... WHERE id = 1` on a bigint column: "Invalid comparison operation: Int64 == Int32". The literal isn't coerced. |

## Gotchas
- **ANSI mode is on, as in Spark 4.** A bad `to_timestamp()` or `cast` raises an error ("expected numeric datetime field", "Cannot cast string 'x'") instead of returning NULL. The jobs are Spark 3.5 code, so `connect.py` sets `spark.sql.ansi.enabled=false` and `spark.sql.session.timeZone=UTC`. `try_to_timestamp` also works.
- **Name the table format.** With no format, `saveAsTable` uses Spark's default source (parquet), which an Iceberg REST catalog can't create ("Iceberg REST catalog cannot create 'parquet' tables"). Every job passes `--format`, with Iceberg as the default on Sail.
- **The catalog list is read once, at server start.** Setting `SAIL_CATALOG__LIST` after `SparkConnectServer()` starts has no effect.
- **pandas 3 isn't supported by the client yet.** `pyspark-client` 4.2.0 warns about it, so the Sail venv pins `pandas<3`.
