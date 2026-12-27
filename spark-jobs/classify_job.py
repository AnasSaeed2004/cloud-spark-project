# First version of this task. The application now uses ml_task_job.py
import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

BUCKET = "s3://cloud-spark-project-2027-4817"
CUTOFF = F.lit("2011-09-09").cast("timestamp")

df = spark.read.parquet(f"{BUCKET}/clean/online_retail/").filter(~F.col("is_guest"))

# 1) Purchases before the date give the features, and purchases after it give the label
before = df.filter(F.col("invoice_date") < CUTOFF)
after = df.filter(F.col("invoice_date") >= CUTOFF)

features = before.groupBy("customer_id").agg(
    F.datediff(CUTOFF, F.max("invoice_date")).alias("recency"),
    F.datediff(CUTOFF, F.min("invoice_date")).alias("tenure_days"),
    F.countDistinct("invoice").alias("frequency"),
    F.countDistinct("stock_code").alias("n_products"),
    F.sum("revenue").alias("monetary"),
    F.avg("quantity").alias("avg_quantity"),
    F.max(F.when(F.col("country") == "United Kingdom", 1).otherwise(0)).alias("is_uk"),
).withColumn("avg_invoice_value", F.col("monetary") / F.col("frequency"))

buyers_after = after.select("customer_id").distinct().withColumn("label", F.lit(1.0))
data = features.join(buyers_after, "customer_id", "left").fillna({"label": 0.0})
data = data.cache()

print("CUSTOMERS:", data.count())
print("POSITIVES:", data.filter(F.col("label") == 1).count())

# 2) Use log for the columns that have very large values
for c in ["frequency", "n_products", "monetary", "avg_invoice_value"]:
    data = data.withColumn(c, F.log1p(F.col(c)))

cols = ["recency", "tenure_days", "frequency", "n_products",
        "monetary", "avg_quantity", "is_uk", "avg_invoice_value"]
assembled = VectorAssembler(inputCols=cols, outputCol="raw").transform(data)
scaled = StandardScaler(inputCol="raw", outputCol="features",
                        withMean=True, withStd=True).fit(assembled).transform(assembled)

train, test = scaled.randomSplit([0.8, 0.2], seed=42)
print("TRAIN:", train.count(), "TEST:", test.count())

auc_eval = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
acc_eval = MulticlassClassificationEvaluator(labelCol="label", metricName="accuracy")
f1_eval = MulticlassClassificationEvaluator(labelCol="label", metricName="f1")

models = {
    "LogisticRegression": LogisticRegression(labelCol="label", featuresCol="features", maxIter=50),
    "RandomForest": RandomForestClassifier(labelCol="label", featuresCol="features",
                                           numTrees=100, maxDepth=6, seed=42),
}

rows = []
importances = []
for name, algo in models.items():
    model = algo.fit(train)
    pred = model.transform(test)
    auc = auc_eval.evaluate(pred)
    acc = acc_eval.evaluate(pred)
    f1 = f1_eval.evaluate(pred)
    print("RESULT:", name, "AUC=", round(auc, 4), "ACC=", round(acc, 4), "F1=", round(f1, 4))
    rows.append((name, float(auc), float(acc), float(f1)))
    if name == "RandomForest":
        importances = [(c, float(v)) for c, v in zip(cols, model.featureImportances.toArray())]

metrics = spark.createDataFrame(rows, ["model", "auc", "accuracy", "f1"])
imp = spark.createDataFrame(importances, ["feature", "importance"]).orderBy(F.desc("importance"))
imp.show(truncate=False)

metrics.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{BUCKET}/output/classification/metrics")
imp.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{BUCKET}/output/classification/importance")
