from pyspark.sql import functions as F
from fabric.spark.livy.connect import FabricSparkSession

spark = FabricSparkSession(workspace_id="<workspace-id>", lakehouse_id="<lakehouse-id>", authentication="azure-cli")

spark.sql("CREATE SCHEMA IF NOT EXISTS quickstart")

# A Python loop drives Spark: load one month at a time into the same Delta table
for month in range(1, 4):
    orders = (spark.range(1000 * month)
              .withColumn("month", F.lit(month))
              .withColumn("country", F.when(F.col("id") % 3 == 0, "AU")
                                      .when(F.col("id") % 3 == 1, "NZ")
                                      .otherwise("US"))
              .withColumn("amount", (F.col("id") % 50) * 1.5))
    mode = "overwrite" if month == 1 else "append"
    orders.write.format("delta").mode(mode).saveAsTable("quickstart.orders")
    print(f"month {month}: {mode} {orders.count()} orders")

totals = (spark.table("quickstart.orders")
          .groupBy("country")
          .agg(F.count("*").alias("orders"), F.sum("amount").alias("total")))
totals.show()

# Results come back as Python objects: plain Python logic on them
rows = totals.collect()
average = sum(r.total for r in rows) / len(rows)
for r in sorted(rows, key=lambda r: r.total, reverse=True):
    label = "above" if r.total > average else "below"
    print(f"{r.country}: {r.total:,.1f} ({label} the {average:,.1f} average)")

spark.stop()