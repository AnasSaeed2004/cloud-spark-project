# First version of the measures, on a small test file. The application now uses analyze_job.py
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

BUCKET = "s3://cloud-spark-project-2027-4817"

df = (spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(f"{BUCKET}/raw/test.csv"))

# ---------- Operation 1: remove duplicates ----------
df = df.dropDuplicates(["product", "quantity", "price", "country"])

# ---------- Operation 2: handle missing values ----------
avg_qty = df.select(F.avg("quantity")).first()[0]
df = df.fillna({"quantity": int(round(avg_qty))})

# new column used by the measures
df = df.withColumn("total", F.col("quantity") * F.col("price"))

print("ROWS AFTER CLEANING:", df.count())
df.show()

# ---------- 5 measures ----------
measures = df.agg(
    F.count("*").alias("row_count"),
    F.avg("quantity").alias("avg_quantity"),
    F.max("price").alias("max_price"),
    F.min("price").alias("min_price"),
    F.sum("total").alias("total_revenue"),
)
measures.show()

by_country = (df.groupBy("country")
                .agg(F.count("*").alias("orders"),
                     F.sum("total").alias("revenue")))
by_country.show()

# ---------- save results to S3 ----------
(df.coalesce(1).write.mode("overwrite")
   .option("header", "true").csv(f"{BUCKET}/output/cleaned"))
(measures.coalesce(1).write.mode("overwrite")
   .option("header", "true").csv(f"{BUCKET}/output/measures"))
(by_country.coalesce(1).write.mode("overwrite")
   .option("header", "true").csv(f"{BUCKET}/output/by_country"))

job.commit()
