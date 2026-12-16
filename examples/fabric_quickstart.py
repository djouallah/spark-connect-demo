from fabric.spark.livy.connect import FabricSparkSession

spark = FabricSparkSession(workspace_id="<workspace-id>", lakehouse_id="<lakehouse-id>", authentication="azure-cli")

df = spark.createDataFrame([(1, "AU", 10.0), (2, "NZ", 20.0), (3, "AU", 5.0)], "id int, country string, amount double")
df.write.format("delta").mode("overwrite").saveAsTable("quickstart_orders")

spark.sql("SELECT country, SUM(amount) AS total FROM quickstart_orders GROUP BY country").show()

spark.stop()