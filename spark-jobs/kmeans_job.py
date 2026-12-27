# First version of this task. The application now uses ml_task_job.py
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

BUCKET = "s3://cloud-spark-project-2027-4817"

# ---------- load clean data, keep only known customers ----------
df = (spark.read.parquet(f"{BUCKET}/clean/online_retail/")
      .filter(~F.col("is_guest")))

# ---------- build RFM table: one row per customer ----------
ref_date = df.agg(F.max("invoice_date")).first()[0]
rfm = (df.groupBy("customer_id")
         .agg(F.datediff(F.lit(ref_date), F.max("invoice_date")).alias("recency"),
              F.countDistinct("invoice").alias("frequency"),
              F.round(F.sum("revenue"), 2).alias("monetary")))
print("CUSTOMERS:", rfm.count())
rfm.describe("recency", "frequency", "monetary").show()

# ---------- prepare features ----------
rfm_log = (rfm
           .withColumn("recency_log", F.log1p("recency"))
           .withColumn("frequency_log", F.log1p("frequency"))
           .withColumn("monetary_log", F.log1p("monetary")))

assembler = VectorAssembler(
    inputCols=["recency_log", "frequency_log", "monetary_log"],
    outputCol="features_raw")
assembled = assembler.transform(rfm_log)

scaler = StandardScaler(inputCol="features_raw", outputCol="features",
                        withMean=True, withStd=True)
data = scaler.fit(assembled).transform(assembled).cache()

# ---------- try k = 2..6 and measure silhouette ----------
evaluator = ClusteringEvaluator(featuresCol="features",
                                predictionCol="cluster",
                                metricName="silhouette")
scores = []
for k in range(2, 7):
    model = KMeans(k=k, seed=42, maxIter=50,
                   featuresCol="features", predictionCol="cluster").fit(data)
    score = float(evaluator.evaluate(model.transform(data)))
    print("K =", k, " SILHOUETTE =", round(score, 4))
    scores.append((k, score))

best_k = max(scores, key=lambda x: x[1])[0]
print("BEST K:", best_k)

# ---------- final model ----------
final_model = KMeans(k=best_k, seed=42, maxIter=50,
                     featuresCol="features", predictionCol="cluster").fit(data)
result = final_model.transform(data)

profile = (result.groupBy("cluster")
           .agg(F.count("*").alias("customers"),
                F.round(F.avg("recency"), 1).alias("avg_recency_days"),
                F.round(F.avg("frequency"), 1).alias("avg_invoices"),
                F.round(F.avg("monetary"), 1).alias("avg_spend"))
           .orderBy("cluster"))
profile.show()

# ---------- save results ----------
(result.select("customer_id", "recency", "frequency", "monetary", "cluster")
       .coalesce(1).write.mode("overwrite")
       .option("header", "true").csv(f"{BUCKET}/output/kmeans/customers"))
(profile.coalesce(1).write.mode("overwrite")
        .option("header", "true").csv(f"{BUCKET}/output/kmeans/profiles"))
sil = spark.createDataFrame(scores, ["k", "silhouette"])
(sil.coalesce(1).write.mode("overwrite")
    .option("header", "true").csv(f"{BUCKET}/output/kmeans/silhouette"))

job.commit()
