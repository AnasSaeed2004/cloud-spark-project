# Our first Glue job: reads a small file from S3 to test the connection
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

df = (spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("s3://cloud-spark-project-2027-4817/raw/test.csv"))

df.printSchema()
df.show()
print("ROWS:", df.count())
print("COLUMNS:", df.columns)

job.commit()
