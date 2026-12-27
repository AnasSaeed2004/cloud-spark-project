import sys
from datetime import timedelta
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import (ClusteringEvaluator, BinaryClassificationEvaluator,
                                   MulticlassClassificationEvaluator)
from pyspark.ml.fpm import FPGrowth

args = getResolvedOptions(sys.argv, ["input_key", "output_prefix", "delimiter", "task"])
TASK = args["task"]
if TASK not in ("kmeans", "classify", "timeseries", "fpgrowth"):
    raise ValueError("UNKNOWN_TASK: " + TASK)

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
spark.conf.set("spark.sql.ansi.enabled", "false")

BUCKET = "s3://cloud-spark-project-2027-4817"
src = f"{BUCKET}/{args['input_key']}"
out = f"{BUCKET}/{args['output_prefix'].strip('/')}"

def save(df, name):
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{out}/{name}")

# ---------- قراءة وتنظيف (نفس خطوات clean-job) ----------
ext = args["input_key"].lower().rsplit(".", 1)[-1]
if ext == "json":
    # يدعم الشكلين: مصفوفة JSON أو سجل في كل سطر
    first = spark.read.text(src).filter(F.trim("value") != "").first()
    is_array = first is not None and first[0].lstrip("\ufeff ").startswith("[")
    raw = spark.read.option("multiLine", str(is_array).lower()).json(src)
elif ext == "parquet":
    raw = spark.read.parquet(src)
else:
    raw = spark.read.option("header", "true").option("sep", args["delimiter"]).csv(src)
raw = raw.toDF(*[c.replace("\ufeff", "").strip() for c in raw.columns])
required = ["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country"]
missing_cols = [c for c in required if c not in raw.columns]
if missing_cols:
    raise ValueError("SCHEMA_MISMATCH: missing columns " + ", ".join(missing_cols))

d = raw.select(
    F.col("Invoice").alias("invoice"),
    F.col("StockCode").alias("stock_code"),
    F.col("Description").alias("description"),
    F.col("Quantity").cast("double").cast("int").alias("quantity"),
    F.coalesce(F.to_timestamp("InvoiceDate", "yyyy-MM-dd HH:mm:ss"),
               F.to_timestamp("InvoiceDate", "yyyy-MM-dd HH:mm"),
               F.to_timestamp("InvoiceDate", "d/M/yyyy H:mm")).alias("invoice_date"),
    F.col("Price").cast("double").alias("price"),
    F.col("Customer ID").cast("double").cast("long").alias("customer_id"),
    F.col("Country").alias("country"))

d = d.dropDuplicates()
d = d.filter(~F.col("invoice").startswith("C"))
d = d.filter((F.col("quantity") > 0) & (F.col("price") > 0) & F.col("invoice_date").isNotNull())
d = (d.withColumn("is_guest", F.col("customer_id").isNull())
      .withColumn("revenue", F.round(F.col("quantity") * F.col("price"), 2))).cache()
n_rows = d.count()
print("CLEAN ROWS:", n_rows)
if n_rows == 0:
    raise ValueError("NO_VALID_ROWS: check the file format and date column")

# ---------- K-Means: تجميع الزبائن (RFM) ----------
def run_kmeans():
    cust = d.filter(~F.col("is_guest"))
    ref = cust.agg(F.max("invoice_date")).first()[0]
    rfm = cust.groupBy("customer_id").agg(
        F.datediff(F.lit(ref), F.max("invoice_date")).alias("recency"),
        F.countDistinct("invoice").alias("frequency"),
        F.round(F.sum("revenue"), 2).alias("monetary"))
    n = rfm.count()
    print("CUSTOMERS:", n)
    if n < 20:
        raise ValueError("NOT_ENOUGH_CUSTOMERS: need at least 20")
    for c in ["recency", "frequency", "monetary"]:
        rfm = rfm.withColumn(c + "_log", F.log1p(F.col(c)))
    asm = VectorAssembler(inputCols=["recency_log", "frequency_log", "monetary_log"],
                          outputCol="raw").transform(rfm)
    scaled = (StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
              .fit(asm).transform(asm)).cache()
    ev = ClusteringEvaluator(metricName="silhouette")
    scores = []
    for k in range(2, 7):
        m = KMeans(k=k, seed=42, maxIter=50, featuresCol="features").fit(scaled)
        s = float(ev.evaluate(m.transform(scaled)))
        scores.append((k, round(s, 4)))
        print(f"SILHOUETTE k={k}: {round(s, 4)}")
    best_k = max(scores, key=lambda x: x[1])[0]
    print("BEST K:", best_k)
    model = KMeans(k=best_k, seed=42, maxIter=50, featuresCol="features").fit(scaled)
    pred = model.transform(scaled)
    profile = (pred.groupBy(F.col("prediction").alias("cluster"))
        .agg(F.count("*").alias("customers"),
             F.round(F.avg("recency"), 1).alias("avg_recency_days"),
             F.round(F.avg("frequency"), 1).alias("avg_invoices"),
             F.round(F.avg("monetary"), 1).alias("avg_spend"))
        .orderBy("cluster"))
    profile.show(truncate=False)
    save(spark.createDataFrame(scores, "k int, silhouette double"), "silhouette")
    save(profile, "profiles")

# ---------- تصنيف: هل يشتري الزبون مرة ثانية؟ ----------
def run_classify():
    cust = d.filter(~F.col("is_guest"))
    max_dt = cust.agg(F.max("invoice_date")).first()[0]
    cutoff = (max_dt - timedelta(days=91)).replace(hour=0, minute=0, second=0, microsecond=0)
    CUT = F.lit(cutoff)
    print("CUTOFF:", cutoff)
    before = cust.filter(F.col("invoice_date") < CUT)
    after = cust.filter(F.col("invoice_date") >= CUT)
    feats = before.groupBy("customer_id").agg(
        F.datediff(CUT, F.max("invoice_date")).alias("recency"),
        F.datediff(CUT, F.min("invoice_date")).alias("tenure_days"),
        F.countDistinct("invoice").alias("frequency"),
        F.countDistinct("stock_code").alias("n_products"),
        F.sum("revenue").alias("monetary"),
        F.avg("quantity").alias("avg_quantity"),
        F.max(F.when(F.col("country") == "United Kingdom", 1).otherwise(0)).alias("is_uk"),
    ).withColumn("avg_invoice_value", F.col("monetary") / F.col("frequency"))
    buyers = after.select("customer_id").distinct().withColumn("label", F.lit(1.0))
    data = feats.join(buyers, "customer_id", "left").fillna({"label": 0.0}).cache()
    total = data.count()
    pos = data.filter(F.col("label") == 1).count()
    print("CUSTOMERS:", total, "POSITIVES:", pos)
    if total < 50 or pos == 0 or pos == total:
        raise ValueError("NOT_ENOUGH_DATA_FOR_CLASSIFICATION: need both classes and 50+ customers")
    for c in ["frequency", "n_products", "monetary", "avg_invoice_value"]:
        data = data.withColumn(c, F.log1p(F.col(c)))
    cols = ["recency", "tenure_days", "frequency", "n_products", "monetary",
            "avg_quantity", "is_uk", "avg_invoice_value"]
    asm = VectorAssembler(inputCols=cols, outputCol="raw").transform(data)
    scaled = (StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
              .fit(asm).transform(asm))
    train, test = scaled.randomSplit([0.8, 0.2], seed=42)
    auc_ev = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
    acc_ev = MulticlassClassificationEvaluator(labelCol="label", metricName="accuracy")
    f1_ev = MulticlassClassificationEvaluator(labelCol="label", metricName="f1")
    algos = {
        "LogisticRegression": LogisticRegression(labelCol="label", featuresCol="features", maxIter=50),
        "RandomForest": RandomForestClassifier(labelCol="label", featuresCol="features",
                                               numTrees=100, maxDepth=6, seed=42),
    }
    rows, imp = [], []
    for name, algo in algos.items():
        model = algo.fit(train)
        pred = model.transform(test)
        r = (name, round(float(auc_ev.evaluate(pred)), 4),
             round(float(acc_ev.evaluate(pred)), 4), round(float(f1_ev.evaluate(pred)), 4))
        print("RESULT:", r)
        rows.append(r)
        if name == "RandomForest":
            imp = [(c, round(float(v), 4)) for c, v in zip(cols, model.featureImportances.toArray())]
    save(spark.createDataFrame(rows, "model string, auc double, accuracy double, f1 double"), "metrics")
    save(spark.createDataFrame(imp, "feature string, importance double").orderBy(F.desc("importance")), "importance")

# ---------- تجميع زمني: المبيعات الشهرية ----------
def run_timeseries():
    monthly = (d.withColumn("month", F.date_format("invoice_date", "yyyy-MM"))
        .groupBy("month")
        .agg(F.round(F.sum("revenue"), 2).alias("revenue"),
             F.countDistinct("invoice").alias("invoices"),
             F.countDistinct("customer_id").alias("customers"),
             F.sum("quantity").alias("units")))
    w = Window.orderBy("month")
    monthly = (monthly
        .withColumn("prev_revenue", F.lag("revenue").over(w))
        .withColumn("growth_pct", F.round((F.col("revenue") - F.col("prev_revenue")) / F.col("prev_revenue") * 100, 1))
        .withColumn("avg_invoice_value", F.round(F.col("revenue") / F.col("invoices"), 2))
        .drop("prev_revenue").orderBy("month")).cache()
    print("MONTHS:", monthly.count())
    print("TOTAL REVENUE:", monthly.agg(F.round(F.sum("revenue"), 0)).first()[0])
    monthly.show(30, truncate=False)
    save(monthly, "monthly")

# ---------- FP-Growth: سلة المشتريات ----------
def run_fpgrowth():
    baskets = d.groupBy("invoice").agg(F.collect_set("stock_code").alias("items")).cache()
    n_b = baskets.count()
    print("BASKETS:", n_b)
    names = {}
    for r in d.groupBy("stock_code").agg(F.max("description").alias("name")).collect():
        nm = (r["name"] or "").replace(",", " ").replace('"', " ").strip()
        names[r["stock_code"]] = nm or r["stock_code"]
    name_map = F.create_map(*[x for k, v in names.items() for x in (F.lit(k), F.lit(v))])
    to_text = lambda col: F.concat_ws(" + ", F.transform(col, lambda x: name_map[x]))
    model = FPGrowth(itemsCol="items", minSupport=0.02, minConfidence=0.3).fit(baskets)
    freq = model.freqItemsets.withColumn("size", F.size("items")).cache()
    print("FREQUENT ITEMSETS:", freq.count(),
          "SIZE 1:", freq.filter("size = 1").count(), "SIZE 2:", freq.filter("size = 2").count())
    rules = model.associationRules
    print("RULES:", rules.count())
    rules_out = (rules.select(
            to_text(F.col("antecedent")).alias("if_bought"),
            to_text(F.col("consequent")).alias("then_buys"),
            F.round("support", 4).alias("support"),
            F.round("confidence", 3).alias("confidence"),
            F.round("lift", 2).alias("lift"))
        .orderBy(F.desc("lift")).limit(30))
    sets_out = (freq.filter("size >= 2")
        .select(to_text(F.col("items")).alias("products"), "size", "freq",
                F.round(F.col("freq") / F.lit(n_b), 4).alias("support"))
        .orderBy(F.desc("freq")).limit(30))
    rules_out.show(10, truncate=False)
    save(rules_out, "rules")
    save(sets_out, "itemsets")

{"kmeans": run_kmeans, "classify": run_classify,
 "timeseries": run_timeseries, "fpgrowth": run_fpgrowth}[TASK]()
print("DONE")
