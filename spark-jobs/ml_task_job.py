# Analytics job: runs one of the four tasks on a file with the Online Retail II columns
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

# Values sent by the server. "task" is the name of the chosen task
args = getResolvedOptions(sys.argv, ["input_key", "output_prefix", "delimiter", "task"])
TASK = args["task"]
if TASK not in ("kmeans", "classify", "timeseries", "fpgrowth"):
    raise ValueError("UNKNOWN_TASK: " + TASK)

# Start Spark
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
# With these settings, a wrong date becomes null and does not stop the job
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
spark.conf.set("spark.sql.ansi.enabled", "false")

BUCKET = "s3://cloud-spark-project-2027-4817"
# Input file and output folder in S3
src = f"{BUCKET}/{args['input_key']}"
out = f"{BUCKET}/{args['output_prefix'].strip('/')}"

# Save a table as one CSV file
def save(df, name):
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{out}/{name}")

# ---------- Read and clean (same steps as clean_job.py) ----------
ext = args["input_key"].lower().rsplit(".", 1)[-1]
if ext == "json":
    # Works with a JSON array, or with one record in each line
    first = spark.read.text(src).filter(F.trim("value") != "").first()
    is_array = first is not None and first[0].lstrip("\ufeff ").startswith("[")
    raw = spark.read.option("multiLine", str(is_array).lower()).json(src)
elif ext == "parquet":
    raw = spark.read.parquet(src)
else:
    raw = spark.read.option("header", "true").option("sep", args["delimiter"]).csv(src)
# Remove hidden characters and spaces from the column names
raw = raw.toDF(*[c.replace("\ufeff", "").strip() for c in raw.columns])
# Stop with a clear error if a needed column is missing
required = ["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country"]
missing_cols = [c for c in required if c not in raw.columns]
if missing_cols:
    raise ValueError("SCHEMA_MISMATCH: missing columns " + ", ".join(missing_cols))

# Choose the columns, rename them and fix their types. Dates can have three formats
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

# Remove duplicates, cancelled invoices (start with C) and wrong values
d = d.dropDuplicates()
d = d.filter(~F.col("invoice").startswith("C"))
d = d.filter((F.col("quantity") > 0) & (F.col("price") > 0) & F.col("invoice_date").isNotNull())
# Add two columns: is_guest (no customer ID) and revenue
d = (d.withColumn("is_guest", F.col("customer_id").isNull())
      .withColumn("revenue", F.round(F.col("quantity") * F.col("price"), 2))).cache()
n_rows = d.count()
print("CLEAN ROWS:", n_rows)
if n_rows == 0:
    raise ValueError("NO_VALID_ROWS: check the file format and date column")

# ---------- K-Means: divide the customers into groups ----------
def run_kmeans():
    cust = d.filter(~F.col("is_guest"))
    ref = cust.agg(F.max("invoice_date")).first()[0]
    # One row for each customer: last purchase, number of invoices and spending
    rfm = cust.groupBy("customer_id").agg(
        F.datediff(F.lit(ref), F.max("invoice_date")).alias("recency"),
        F.countDistinct("invoice").alias("frequency"),
        F.round(F.sum("revenue"), 2).alias("monetary"))
    n = rfm.count()
    print("CUSTOMERS:", n)
    if n < 20:
        raise ValueError("NOT_ENOUGH_CUSTOMERS: need at least 20")
    # Use log, because a few customers have very large values
    for c in ["recency", "frequency", "monetary"]:
        rfm = rfm.withColumn(c + "_log", F.log1p(F.col(c)))
    asm = VectorAssembler(inputCols=["recency_log", "frequency_log", "monetary_log"],
                          outputCol="raw").transform(rfm)
    # Put the three values on the same scale
    scaled = (StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
              .fit(asm).transform(asm)).cache()
    ev = ClusteringEvaluator(metricName="silhouette")
    scores = []
    # Try k from 2 to 6 and keep the one with the best silhouette score
    for k in range(2, 7):
        m = KMeans(k=k, seed=42, maxIter=50, featuresCol="features").fit(scaled)
        s = float(ev.evaluate(m.transform(scaled)))
        scores.append((k, round(s, 4)))
        print(f"SILHOUETTE k={k}: {round(s, 4)}")
    best_k = max(scores, key=lambda x: x[1])[0]
    print("BEST K:", best_k)
    # Train the final model with the best k
    model = KMeans(k=best_k, seed=42, maxIter=50, featuresCol="features").fit(scaled)
    pred = model.transform(scaled)
    # Average values of each group
    profile = (pred.groupBy(F.col("prediction").alias("cluster"))
        .agg(F.count("*").alias("customers"),
             F.round(F.avg("recency"), 1).alias("avg_recency_days"),
             F.round(F.avg("frequency"), 1).alias("avg_invoices"),
             F.round(F.avg("monetary"), 1).alias("avg_spend"))
        .orderBy("cluster"))
    profile.show(truncate=False)
    save(spark.createDataFrame(scores, "k int, silhouette double"), "silhouette")
    save(profile, "profiles")

# ---------- Classification: will the customer buy again? ----------
def run_classify():
    cust = d.filter(~F.col("is_guest"))
    max_dt = cust.agg(F.max("invoice_date")).first()[0]
    # The last 91 days are the future that we want to predict
    cutoff = (max_dt - timedelta(days=91)).replace(hour=0, minute=0, second=0, microsecond=0)
    CUT = F.lit(cutoff)
    print("CUTOFF:", cutoff)
    before = cust.filter(F.col("invoice_date") < CUT)
    after = cust.filter(F.col("invoice_date") >= CUT)
    # Build the features only from the purchases before the cutoff date
    feats = before.groupBy("customer_id").agg(
        F.datediff(CUT, F.max("invoice_date")).alias("recency"),
        F.datediff(CUT, F.min("invoice_date")).alias("tenure_days"),
        F.countDistinct("invoice").alias("frequency"),
        F.countDistinct("stock_code").alias("n_products"),
        F.sum("revenue").alias("monetary"),
        F.avg("quantity").alias("avg_quantity"),
        F.max(F.when(F.col("country") == "United Kingdom", 1).otherwise(0)).alias("is_uk"),
    ).withColumn("avg_invoice_value", F.col("monetary") / F.col("frequency"))
    # Label = 1 if the customer bought again after the cutoff date
    buyers = after.select("customer_id").distinct().withColumn("label", F.lit(1.0))
    data = feats.join(buyers, "customer_id", "left").fillna({"label": 0.0}).cache()
    total = data.count()
    pos = data.filter(F.col("label") == 1).count()
    print("CUSTOMERS:", total, "POSITIVES:", pos)
    if total < 50 or pos == 0 or pos == total:
        raise ValueError("NOT_ENOUGH_DATA_FOR_CLASSIFICATION: need both classes and 50+ customers")
    # Use log for the columns that have very large values
    for c in ["frequency", "n_products", "monetary", "avg_invoice_value"]:
        data = data.withColumn(c, F.log1p(F.col(c)))
    cols = ["recency", "tenure_days", "frequency", "n_products", "monetary",
            "avg_quantity", "is_uk", "avg_invoice_value"]
    asm = VectorAssembler(inputCols=cols, outputCol="raw").transform(data)
    scaled = (StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
              .fit(asm).transform(asm))
    # 80% of the customers for training and 20% for testing
    train, test = scaled.randomSplit([0.8, 0.2], seed=42)
    auc_ev = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
    acc_ev = MulticlassClassificationEvaluator(labelCol="label", metricName="accuracy")
    f1_ev = MulticlassClassificationEvaluator(labelCol="label", metricName="f1")
    # Compare two models on the same data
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
        # Random Forest shows which features are the most important
        if name == "RandomForest":
            imp = [(c, round(float(v), 4)) for c, v in zip(cols, model.featureImportances.toArray())]
    save(spark.createDataFrame(rows, "model string, auc double, accuracy double, f1 double"), "metrics")
    save(spark.createDataFrame(imp, "feature string, importance double").orderBy(F.desc("importance")), "importance")

# ---------- Time-based aggregation: monthly sales ----------
def run_timeseries():
    monthly = (d.withColumn("month", F.date_format("invoice_date", "yyyy-MM"))
        .groupBy("month")
        .agg(F.round(F.sum("revenue"), 2).alias("revenue"),
             F.countDistinct("invoice").alias("invoices"),
             F.countDistinct("customer_id").alias("customers"),
             F.sum("quantity").alias("units")))
    # Compare each month with the month before it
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

# ---------- FP-Growth: products that are bought together ----------
def run_fpgrowth():
    # Each invoice is one basket of products
    baskets = d.groupBy("invoice").agg(F.collect_set("stock_code").alias("items")).cache()
    n_b = baskets.count()
    print("BASKETS:", n_b)
    # Get the name of each product, so the rules are easy to read
    names = {}
    for r in d.groupBy("stock_code").agg(F.max("description").alias("name")).collect():
        nm = (r["name"] or "").replace(",", " ").replace('"', " ").strip()
        names[r["stock_code"]] = nm or r["stock_code"]
    name_map = F.create_map(*[x for k, v in names.items() for x in (F.lit(k), F.lit(v))])
    to_text = lambda col: F.concat_ws(" + ", F.transform(col, lambda x: name_map[x]))
    # Keep products in at least 2% of the baskets, and rules with 30% confidence or more
    model = FPGrowth(itemsCol="items", minSupport=0.02, minConfidence=0.3).fit(baskets)
    freq = model.freqItemsets.withColumn("size", F.size("items")).cache()
    print("FREQUENT ITEMSETS:", freq.count(),
          "SIZE 1:", freq.filter("size = 1").count(), "SIZE 2:", freq.filter("size = 2").count())
    rules = model.associationRules
    print("RULES:", rules.count())
    # Save the 30 rules with the highest lift
    rules_out = (rules.select(
            to_text(F.col("antecedent")).alias("if_bought"),
            to_text(F.col("consequent")).alias("then_buys"),
            F.round("support", 4).alias("support"),
            F.round("confidence", 3).alias("confidence"),
            F.round("lift", 2).alias("lift"))
        .orderBy(F.desc("lift")).limit(30))
    # Save the 30 most common groups of two products or more
    sets_out = (freq.filter("size >= 2")
        .select(to_text(F.col("items")).alias("products"), "size", "freq",
                F.round(F.col("freq") / F.lit(n_b), 4).alias("support"))
        .orderBy(F.desc("freq")).limit(30))
    rules_out.show(10, truncate=False)
    save(rules_out, "rules")
    save(sets_out, "itemsets")

# Run only the chosen task
{"kmeans": run_kmeans, "classify": run_classify,
 "timeseries": run_timeseries, "fpgrowth": run_fpgrowth}[TASK]()
print("DONE")
