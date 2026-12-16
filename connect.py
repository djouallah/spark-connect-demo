"""One Spark Connect session per endpoint, from the laptop. Used by run.py and spark_connect.ipynb.

    spark, close, info = connect("sail")    # or "fabric", "sc://host:port"

- sail: a Sail server started in-process (pysail), Delta tables directly in OneLake `Tables/` via `abfss://`. The
  Lakehouse is also attached read-only as catalog `onelake`; its existing Delta tables are registered in the session
  catalog at startup, so every new session sees tables written by earlier jobs (Sail or Fabric).
- fabric: Fabric Spark Livy Connect (arshadali-dev/fabric-spark-livy-connect, run from .venv-fabric),
  plans run on a Fabric Lakehouse Livy session using Azure CLI sign-in.

Session conf, the same everywhere: UTC; ANSI off on Sail and Fabric, which follow Spark 4 (the jobs are Spark 3.5 code).
"""
import os, time
from importlib.metadata import version
from pathlib import Path

ROOT = Path(__file__).resolve().parent

if (ROOT / ".env").exists():
    for line in open(ROOT / ".env"):
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def connect(endpoint, **options):
    """Returns (spark, close, info): the session, a function that stops it and anything started for it, and
    dict(url, client, engine). The session is also the default one, so a job's SparkSession.builder.getOrCreate()
    returns it."""
    import pyspark
    from pyspark.sql import SparkSession

    if endpoint == "fabric":
        from fabric.spark.livy.connect import FabricSparkSession

        ws, lh = os.environ["FABRIC_SPARK_LAKEHOUSE"].split("/")
        spark = FabricSparkSession(workspace_id=ws, lakehouse_id=lh, authentication="azure-cli",
                                   livy_client="sdk", **options)
        try:
            spark.conf.set("spark.sql.session.timeZone", "UTC")
            spark.conf.set("spark.sql.ansi.enabled", "false")      # Spark 3.5 semantics, as the jobs expect
            engine = spark.sql("SELECT version()").first()[0]
            # PySpark checks the URL before consulting the active Connect session.
            os.environ["SPARK_REMOTE"] = f"sc://{spark.client._builder.endpoint}"
            client = (f"fabric-spark-livy-connect {version('fabric-spark-livy-connect')} + "
                      f"microsoft-fabric-livy {version('microsoft-fabric-livy')} + pyspark-client {pyspark.__version__}")
        except BaseException:
            spark.stop()
            raise
        return spark, spark.stop, dict(url=f"lakehouse {lh}", client=client, engine=engine)

    server = None
    client = f"pyspark {pyspark.__version__}"
    if endpoint == "sail":
        # One Entra token for https://storage.azure.com/ covers direct abfss:// Delta reads and writes to OneLake.
        from azure.identity import AzureCliCredential
        access = AzureCliCredential().get_token("https://storage.azure.com/.default")
        token = access.token
        print(f"sail: storage token valid until {time.strftime('%H:%M:%SZ', time.gmtime(access.expires_on))} "
              "(no refresh: OneLake calls fail after that)")
        ws, lh = os.environ["ONELAKE_WAREHOUSE"].split("/")
        # OneLake's Delta (Unity) endpoint is read-only, so it is attached only to list existing tables; the
        # default memory catalog holds them as external tables and takes writes under spark.sql.warehouse.dir.
        os.environ["SAIL_CATALOG__LIST"] = (
            f'[{{type="memory", name="sail", initial_database=["default"]}}, '
            f'{{type="onelake", name="onelake", url="{ws}/{lh}", api="delta", bearer_token="{token}"}}]'
        )
        os.environ["SAIL_CATALOG__DEFAULT_CATALOG"] = "sail"
        os.environ["AZURE_STORAGE_TOKEN"] = token
        os.environ.setdefault("RUST_LOG", "error")
        from pysail.spark import SparkConnectServer
        server = SparkConnectServer()
        server.start()
        url = f"sc://localhost:{server.listening_address[1]}"
    else:
        url = endpoint

    os.environ["SPARK_REMOTE"] = url
    spark = SparkSession.builder.remote(url).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    if endpoint == "sail":
        ws, lh = os.environ["ONELAKE_WAREHOUSE"].split("/")
        spark.conf.set("spark.sql.ansi.enabled", "false")      # Spark 3.5 semantics, as the jobs expect
        root = f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/{lh}/Tables"
        spark.conf.set("spark.sql.warehouse.dir", root)
        spark.sql("CREATE SCHEMA IF NOT EXISTS dbo")
        attached, skipped = 0, []
        q = lambda name: "`" + name.replace("`", "``") + "`"
        spark.catalog.setCurrentCatalog("onelake")
        try:
            listing = {db.name: [t.name for t in spark.catalog.listTables(db.name)]
                       for db in spark.catalog.listDatabases()}
        finally:
            spark.catalog.setCurrentCatalog("sail")
        print(f"sail: OneLake catalog schemas {[(s, len(t)) for s, t in listing.items()][:12]}")
        for schema, tables in listing.items():
            for table in tables:
                try:
                    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {q(schema)}")
                    spark.sql(f"CREATE TABLE IF NOT EXISTS {q(schema)}.{q(table)} USING delta "
                              f"LOCATION '{root}/{schema}/{table}'")
                    attached += 1
                except Exception as e:
                    skipped.append(f"{schema}.{table} ({type(e).__name__}: {' '.join(str(e).split())[:120]})")
        print(f"sail: attached {attached} OneLake Delta table(s)" + (f"; skipped {len(skipped)}: {skipped[:3]}" if skipped else ""))

    def close():
        spark.stop()
        if server:
            server.stop()

    return spark, close, dict(url=url, client=client, engine=spark.sql("SELECT version()").first()[0])
