import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql import functions as F

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

BUCKET = "s3://cloud-spark-project-2027-4817"
COPIES = 20

df = spark.read.parquet(f"{BUCKET}/clean/online_retail/")
copies = spark.range(COPIES).select(F.col("id").cast("int").alias("copy"))

big = (df.crossJoin(F.broadcast(copies))
    .withColumn("invoice", F.concat(F.col("invoice"), F.lit("_"), F.col("copy").cast("string")))
    .withColumn("customer_id",
                F.when(F.col("customer_id").isNotNull(),
                       (F.col("customer_id") + F.col("copy") * 100000).cast("int")))
    .drop("copy"))

big.repartition(40).write.mode("overwrite").parquet(f"{BUCKET}/clean/online_retail_x20/")

# تحقق من الناتج بعد القراءة من S3
chk = spark.read.parquet(f"{BUCKET}/clean/online_retail_x20/")
print("ROWS:", chk.count())
print("INVOICES:", chk.select("invoice").distinct().count())
print("CUSTOMERS:", chk.filter("customer_id is not null").select("customer_id").distinct().count())
print("REVENUE:", chk.agg(F.round(F.sum("revenue"), 0)).first()[0])
