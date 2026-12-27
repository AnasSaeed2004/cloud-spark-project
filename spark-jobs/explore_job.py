# First look at the dataset: columns, missing values, duplicates and cancelled invoices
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

PATH = "s3://cloud-spark-project-2027-4817/raw/online_retail/"

df = (spark.read
      .option("header", "true")
      .option("sep", ";")
      .option("encoding", "ISO-8859-1")
      .option("inferSchema", "true")
      .csv(PATH))
df = df.cache()

print("COLUMNS:", len(df.columns), df.columns)
df.printSchema()
print("ROWS (expected 1067371):", df.count())
df.show(5, truncate=False)

print("MISSING VALUES PER COLUMN:")
df.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
           for c in df.columns]).show(truncate=False)

print("DISTINCT VALUES PER COLUMN:")
df.select([F.countDistinct(c).alias(c)
           for c in df.columns]).show(truncate=False)

print("CANCELLED LINES:", df.filter(F.col("Invoice").startswith("C")).count())
print("NEGATIVE QUANTITY:", df.filter(F.col("Quantity") < 0).count())
print("DUPLICATE ROWS:", df.count() - df.dropDuplicates().count())

df.describe("Quantity", "Price").show()

job.commit()
