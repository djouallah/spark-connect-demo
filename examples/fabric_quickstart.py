"""Spark Connect to Microsoft Fabric: PySpark runs here, Spark runs in Fabric. Needs `az login` and
FABRIC_SPARK_LAKEHOUSE=<workspace-id>/<lakehouse-id>."""
import os

from fabric.spark.livy.connect import FabricSparkSession

workspace_id, lakehouse_id = os.environ["FABRIC_SPARK_LAKEHOUSE"].split("/")

with FabricSparkSession(workspace_id=workspace_id, lakehouse_id=lakehouse_id, authentication="azure-cli") as spark:
    print("Fabric Spark", spark.sql("SELECT version()").first()[0])

    orders = spark.createDataFrame(
        [(1, "AU", 10.0), (2, "NZ", 20.0), (3, "AU", 5.0)], "id int, country string, amount double")
    orders.write.format("delta").mode("overwrite").saveAsTable("dbo.quickstart_orders")

    spark.sql("""
        SELECT country, SUM(amount) AS total
        FROM dbo.quickstart_orders
        GROUP BY country ORDER BY country
    """).show()
