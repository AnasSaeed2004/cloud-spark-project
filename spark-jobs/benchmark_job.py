import sys, time
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType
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


# المهمة A: التحليل الأساسي (المقاييس + حذف المكرر + ملء الناقص)
def basic_analysis():
    rows = df.count()
    df.select([F.sum(F.col(c).isNull().cast("int")) for c in df.columns]).first()
    unique = df.dropDuplicates().count()
    nums = [f.name for f in df.schema.fields if isinstance(f.dataType, NumericType)]
    df.agg(*[g(c) for c in nums for g in (F.min, F.max, F.avg)]).first()
    return f"ROWS {rows} DUPLICATES {rows - unique}"


# المهمة B: المبيعات الشهرية
def monthly_sales():
    m = (df.withColumn("month", F.date_format("invoice_date", "yyyy-MM"))
         .groupBy("month")
         .agg(F.sum("revenue").alias("revenue"),
              F.countDistinct("invoice").alias("invoices"),
              F.countDistinct("customer_id").alias("customers"),
              F.sum("quantity").alias("units"))
         .collect())
    return f"MONTHS {len(m)} REVENUE {round(sum(r['revenue'] for r in m))}"


# المهمة C: FP-Growth
def fp_growth():
    baskets = df.groupBy("invoice").agg(F.collect_set("stock_code").alias("items"))
    model = FPGrowth(itemsCol="items", minSupport=0.02, minConfidence=0.3).fit(baskets)
    return f"FREQ {model.freqItemsets.count()} RULES {model.associationRules.count()}"


times = []
for name, task in [("A", basic_analysis), ("B", monthly_sales), ("C", fp_growth)]:
    t0 = time.time()
    check = task()
    t = round(time.time() - t0, 2)
    times.append(t)
    print(f"TIME {name}: {t}  CHECK {check}")

row = [(run_id, executors, *times)]
spark.createDataFrame(row, ["run_id", "executors", "time_a", "time_b", "time_c"]) \
    .coalesce(1).write.mode("overwrite").option("header", "true") \
    .csv(f"{BUCKET}/output/benchmark_v2/run_{run_id}")
print("DONE")
