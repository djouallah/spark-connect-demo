# Spark Connect demo

**Local testing with LakeSail, remote execution on Microsoft Fabric Spark — same pure PySpark jobs, same Spark Connect client (`pyspark-client` 4.1.1).**

- **Local dev & tests (`sail`)**: in-process [LakeSail](https://github.com/lakehq/sail) (`pysail`) Spark Connect server on the laptop (no JVM, Iceberg tables on OneLake or local storage).
- **Remote execution (`fabric`)**: Microsoft Fabric Spark via the public community preview [Fabric Spark Livy Connect](https://github.com/arshadali-dev/fabric-spark-livy-connect) (Delta tables on a Fabric Lakehouse).

Both endpoints share the exact same `jobs/` scripts and can run from a single Python 3.13 environment provisioned by [platforms/fabric/install.ps1](platforms/fabric/install.ps1):

```powershell
powershell -ExecutionPolicy Bypass -File platforms\fabric\install.ps1

# Local testing with LakeSail (same client)
.venv-fabric/Scripts/python run.py sail etl       # simple, etl, etl_check, coffee_gen, coffee_bench, dml, tpch_gen, tpch

# Remote execution on Microsoft Fabric Spark (same client)
.venv-fabric/Scripts/python run.py fabric etl
```

[spark_connect.ipynb](spark_connect.ipynb) runs 41 smaller checks on both endpoints. Results are in [findings/](findings/) ([lakesail.md](findings/lakesail.md), [fabric.md](findings/fabric.md)). Repo rules: [Agent.md](Agent.md).

![How the notebook and run.py reach Sail and Fabric](architecture.svg)

Editable source: [architecture.excalidraw](architecture.excalidraw) (open it at [excalidraw.com](https://excalidraw.com) or with the Excalidraw VS Code extension).
