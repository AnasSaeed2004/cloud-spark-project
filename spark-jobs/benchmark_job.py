import sys, time
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql import functions as F
from pyspark.ml.fpm import FPGrowth

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

BUCKET = "s3://cloud-spark-project-2027-4817"
run_id = sc.applicationId

# تسخين: يشغّل كل الـ executors قبل بدء القياس
sc.parallelize(range(1000), 100).map(lambda x: x * 2).count()
time.sleep(5)
executors = sc._jsc.sc().getExecutorMemoryStatus().size() - 1
print("EXECUTORS:", executors)

df = spark.read.parquet(f"{BUCKET}/clean/online_retail_x20/")

# المهمة A: تجميع ثقيل على مرحلتين
t0 = time.time()
a = df.groupBy("customer_id", "stock_code").agg(F.sum("revenue").alias("r"), F.sum("quantity").alias("q"))
b = a.groupBy("stock_code").agg(F.countDistinct("customer_id").alias("buyers"), F.sum("r").alias("rev"))
b.write.format("noop").mode("overwrite").save()
time_a = time.time() - t0
print("TIME A:", round(time_a, 2))

# المهمة B: FP-Growth
t0 = time.time()
baskets = df.groupBy("invoice").agg(F.collect_set("stock_code").alias("items"))
model = FPGrowth(itemsCol="items", minSupport=0.02, minConfidence=0.3).fit(baskets)
n_freq = model.freqItemsets.count()
n_rules = model.associationRules.count()
time_b = time.time() - t0
print("TIME B:", round(time_b, 2))
print("CHECK FREQ:", n_freq, "RULES:", n_rules)

row = [(run_id, executors, round(time_a, 2), round(time_b, 2))]
spark.createDataFrame(row, ["run_id", "executors", "time_a", "time_b"]) \
    .coalesce(1).write.mode("overwrite").option("header", "true") \
    .csv(f"{BUCKET}/output/benchmark/run_{run_id}")
