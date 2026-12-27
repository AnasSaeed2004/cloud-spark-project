# First version of this task. The application now uses ml_task_job.py
import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

BUCKET = "s3://cloud-spark-project-2027-4817"

df = spark.read.parquet(f"{BUCKET}/clean/online_retail/")

monthly = (df.withColumn("month", F.date_format("invoice_date", "yyyy-MM"))
    .groupBy("month")
    .agg(F.round(F.sum("revenue"), 2).alias("revenue"),
         F.countDistinct("invoice").alias("invoices"),
         F.countDistinct("customer_id").alias("customers"),
         F.sum("quantity").alias("units")))

w = Window.orderBy("month")
monthly = (monthly
    .withColumn("prev_revenue", F.lag("revenue").over(w))
    .withColumn("growth_pct", F.round((F.col("revenue") - F.col("prev_revenue")) / F.col("prev_revenue") * 100, 1))
    .withColumn("avg_invoice_value", F.round(F.col("revenue") / F.col("invoices"), 2))
    .drop("prev_revenue")
    .orderBy("month")).cache()

print("MONTHS:", monthly.count())
print("TOTAL REVENUE:", monthly.agg(F.round(F.sum("revenue"), 0)).first()[0])
monthly.show(30, truncate=False)

best = monthly.orderBy(F.desc("revenue")).first()
print("BEST MONTH:", best["month"], best["revenue"])

monthly.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{BUCKET}/output/timeseries/monthly")
