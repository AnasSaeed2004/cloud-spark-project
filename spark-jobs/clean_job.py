# Cleans the full Online Retail II dataset and saves it as Parquet
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, DoubleType)

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

BUCKET = "s3://cloud-spark-project-2027-4817"

# We write the column types ourselves, so Spark does not need to guess them
# ---------- explicit schema ----------
schema = StructType([
    StructField("Invoice", StringType()),
    StructField("StockCode", StringType()),
    StructField("Description", StringType()),
    StructField("Quantity", IntegerType()),
    StructField("InvoiceDate", StringType()),
    StructField("Price", DoubleType()),
    StructField("Customer ID", IntegerType()),
    StructField("Country", StringType()),
])

raw = (spark.read
       .option("header", "true")
       .option("sep", ";")
       .option("encoding", "ISO-8859-1")
       .schema(schema)
       .csv(f"{BUCKET}/raw/online_retail/"))
raw = raw.cache()
n_raw = raw.count()
print("RAW ROWS:", n_raw)
print("NULL QUANTITY:", raw.filter(F.col("Quantity").isNull()).count())
print("NULL PRICE:", raw.filter(F.col("Price").isNull()).count())

# ---------- operation 1: remove duplicates ----------
df1 = raw.dropDuplicates()
n1 = df1.count()
print("AFTER DROP DUPLICATES:", n1)

# Cancelled invoices start with C
# ---------- operation 2: remove invalid rows ----------
df2 = df1.filter(~F.col("Invoice").startswith("C"))
n2 = df2.count()
print("AFTER REMOVING CANCELLED:", n2)

df3 = df2.filter((F.col("Quantity") > 0) & (F.col("Price") > 0))
n3 = df3.count()
print("AFTER REMOVING NON-POSITIVE QTY/PRICE:", n3)

# ---------- operation 3: handle missing customer id ----------
df4 = df3.withColumn("is_guest", F.col("Customer ID").isNull())

# ---------- operation 4: convert date text to timestamp ----------
df5 = df4.withColumn("InvoiceDate",
                     F.to_timestamp("InvoiceDate", "d/M/yyyy H:mm"))
print("BAD DATES:", df5.filter(F.col("InvoiceDate").isNull()).count())

# ---------- operation 5: rename columns ----------
names = {
    "Invoice": "invoice", "StockCode": "stock_code",
    "Description": "description", "Quantity": "quantity",
    "InvoiceDate": "invoice_date", "Price": "price",
    "Customer ID": "customer_id", "Country": "country",
}
final = df5
for old, new in names.items():
    final = final.withColumnRenamed(old, new)

# ---------- new column ----------
final = final.withColumn("revenue", F.round(F.col("quantity") * F.col("price"), 2))

final.printSchema()
final.show(5, truncate=False)
final.agg(F.sum("revenue").alias("total_revenue"),
          F.countDistinct("customer_id").alias("customers")).show()
print("GUEST ROWS:", final.filter("is_guest").count())

# ---------- save ----------
final.write.mode("overwrite").parquet(f"{BUCKET}/clean/online_retail/")

# Number of rows after each cleaning step
steps = [("raw", n_raw), ("after_drop_duplicates", n1),
         ("after_remove_cancelled", n2), ("after_remove_nonpositive", n3)]
report = spark.createDataFrame(steps, ["step", "rows"])
report.show()
(report.coalesce(1).write.mode("overwrite")
       .option("header", "true").csv(f"{BUCKET}/output/cleaning_report"))

job.commit()
