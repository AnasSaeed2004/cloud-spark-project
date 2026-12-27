# First version of this task. The application now uses ml_task_job.py
import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql import functions as F
from pyspark.ml.fpm import FPGrowth

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

BUCKET = "s3://cloud-spark-project-2027-4817"

df = spark.read.parquet(f"{BUCKET}/clean/online_retail/")

# Each invoice is one basket of products, without repeating a product
baskets = df.groupBy("invoice").agg(F.collect_set("stock_code").alias("items")).cache()
n_baskets = baskets.count()
print("BASKETS:", n_baskets)

# Get the name of each product, so the results are easy to read
names = {r["stock_code"]: (r["name"] or "").strip()
         for r in df.groupBy("stock_code").agg(F.max("description").alias("name")).collect()}
name_map = F.create_map(*[x for k, v in names.items() for x in (F.lit(k), F.lit(v))])

def to_text(col):
    return F.concat_ws(" + ", F.transform(col, lambda x: name_map[x]))

model = FPGrowth(itemsCol="items", minSupport=0.02, minConfidence=0.3).fit(baskets)

freq = model.freqItemsets.withColumn("size", F.size("items")).cache()
print("FREQUENT ITEMSETS:", freq.count())
print("SIZE 1:", freq.filter("size = 1").count(), "SIZE 2:", freq.filter("size = 2").count(),
      "SIZE 3+:", freq.filter("size >= 3").count())

itemsets_out = (freq.filter("size >= 2")
    .withColumn("support", F.round(F.col("freq") / F.lit(n_baskets), 4))
    .withColumn("products", to_text(F.col("items")))
    .select("products", "size", "freq", "support")
    .orderBy(F.desc("freq")))

rules = model.associationRules
print("RULES:", rules.count())

rules_out = (rules
    .withColumn("if_bought", to_text(F.col("antecedent")))
    .withColumn("then_buys", to_text(F.col("consequent")))
    .select("if_bought", "then_buys",
            F.round("support", 4).alias("support"),
            F.round("confidence", 3).alias("confidence"),
            F.round("lift", 2).alias("lift"))
    .orderBy(F.desc("lift")))

print("TOP RULES BY LIFT")
rules_out.show(15, truncate=False)
print("TOP ITEMSETS BY FREQUENCY")
itemsets_out.show(10, truncate=False)

itemsets_out.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{BUCKET}/output/fpgrowth/itemsets")
rules_out.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{BUCKET}/output/fpgrowth/rules")
