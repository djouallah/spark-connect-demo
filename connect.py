"""One Spark Connect session per endpoint, from the laptop. Used by run.py and spark_connect.ipynb.

    spark, close, info = connect("sail")    # or "fabric", "sc://host:port"

- sail: a Sail server started in-process (pysail), Delta tables directly in OneLake `Tables/<schema>/<table>` via
  `abfss://`. Sail's catalog is in memory, so each session re-attaches those Delta folders by name at start.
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
        os.environ.pop("SAIL_CATALOG__LIST", None)
        os.environ.pop("SAIL_CATALOG__DEFAULT_CATALOG", None)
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
        warehouse = f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/{lh}/Tables"
        spark.conf.set("spark.sql.warehouse.dir", warehouse)
        attach_onelake_delta(spark, ws, lh, token, warehouse)

    def close():
        spark.stop()
        if server:
            server.stop()

    info = dict(url=url, client=client, engine=spark.sql("SELECT version()").first()[0])
    if endpoint == "sail":
        info["warehouse"] = warehouse
    return spark, close, info


def sail_schema(spark, warehouse, schema):
    """A Sail schema at Tables/<schema>, so tables created by name land at Tables/<schema>/<table>."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{schema}` LOCATION '{warehouse}/{schema}'")


def attach_onelake_delta(spark, ws, lh, token, warehouse):
    """Sail's catalog is in memory: re-attach every Tables/<schema>/<table> Delta folder by name."""
    import requests
    s = requests.Session()
    s.headers.update({"Authorization": f"Bearer {token}", "x-ms-version": "2023-11-03"})

    def dirs(sub):
        r = s.get(f"https://onelake.dfs.fabric.microsoft.com/{ws}",
                  params={"resource": "filesystem", "recursive": "false", "directory": f"{lh}/Tables/{sub}".rstrip("/")})
        r.raise_for_status()
        return [p["name"].rsplit("/", 1)[-1] for p in r.json().get("paths", []) if p.get("isDirectory") == "true"]

    sail_schema(spark, warehouse, "dbo")
    attached = 0
    for schema in dirs(""):
        children = dirs(schema)
        if "_delta_log" in children:          # a table at the Tables/ root, not a schema
            continue
        tables = [t for t in children if "_delta_log" in dirs(f"{schema}/{t}")]
        if not tables:
            continue
        sail_schema(spark, warehouse, schema)
        for t in tables:
            # Sail resolves table names case-sensitively (Spark does not): register the folder's name and its lower case.
            for name in dict.fromkeys((t, t.lower())):
                spark.sql(f"CREATE TABLE IF NOT EXISTS `{schema}`.`{name}` USING delta "
                          f"LOCATION '{warehouse}/{schema}/{t}'")
            attached += 1
    print(f"sail: attached {attached} Delta table(s) from OneLake Tables/")
