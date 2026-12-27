# Basic analysis job: calculates measures and prepares any CSV, JSON or Parquet file
import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType

# Values sent by the server when it starts the job
args = getResolvedOptions(sys.argv, ["input_key", "output_prefix", "delimiter"])

# Preparation operations chosen by the user: dedup and fill (default: both)
prep = "dedup,fill"
if "--prep" in sys.argv:
    prep = getResolvedOptions(sys.argv, ["prep"])["prep"]
prep = prep.split(",")

# Start Spark
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

BUCKET = "s3://cloud-spark-project-2027-4817"
# Input file and output folder in S3
src = f"{BUCKET}/{args['input_key']}"
out = f"{BUCKET}/{args['output_prefix'].strip('/')}"
ext = args["input_key"].lower().rsplit(".", 1)[-1]

# Read the file based on its type
if ext == "csv":
    df = (spark.read.option("header", "true").option("inferSchema", "true")
          .option("sep", args["delimiter"]).csv(src))
elif ext == "json":
    # Works with a JSON array, or with one record in each line
    first = spark.read.text(src).filter(F.trim("value") != "").first()
    is_array = first is not None and first[0].lstrip("\ufeff ").startswith("[")
    df = spark.read.option("multiLine", str(is_array).lower()).json(src)
elif ext == "parquet":
    df = spark.read.parquet(src)
else:
    raise ValueError("unsupported file type: " + ext)
# Keep the data in memory, because we use it many times
df = df.cache()

# ---- Five measures ----
rows = df.count()
cols = len(df.columns)
# Count the missing values of all columns in one step
nulls = df.select([F.sum(F.col(f"`{c}`").isNull().cast("int")).alias(c) for c in df.columns]).first().asDict()
total_nulls = sum(int(v or 0) for v in nulls.values())
dups = rows - df.dropDuplicates().count()


# Total number of missing values in a table
def count_missing(d):
    r = d.select([F.sum(F.col(f"`{c}`").isNull().cast("int")).alias(c) for c in d.columns]).first()
    return sum(int(v or 0) for v in r)


num_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, NumericType)]

print("ROWS:", rows)
print("COLUMNS:", cols)
print("MISSING:", total_nulls)
print("DUPLICATES:", dups)
print("NUMERIC COLUMNS:", len(num_cols))

# Put the measures in tables to save them
measures = spark.createDataFrame(
    [("row_count", float(rows)), ("column_count", float(cols)), ("missing_values", float(total_nulls)),
     ("duplicate_rows", float(dups)), ("numeric_columns", float(len(num_cols)))],
    "measure string, value double")
missing = spark.createDataFrame([(c, int(nulls[c] or 0)) for c in df.columns], "column string, missing int")

# Min, max and average of the numeric columns
fl = lambda v: None if v is None else float(v)
means = {}
stats_rows = []
if num_cols:
    exprs = []
    for c in num_cols:
        k = f"`{c}`"
        exprs += [F.min(k).alias(c + "__min"), F.max(k).alias(c + "__max"), F.avg(k).alias(c + "__avg")]
    a = df.agg(*exprs).first().asDict()
    for c in num_cols:
        means[c] = a[c + "__avg"]
        stats_rows.append((c, fl(a[c + "__min"]), fl(a[c + "__max"]), fl(a[c + "__avg"])))
stats = spark.createDataFrame(stats_rows, "column string, min double, max double, avg double")

# ---- Preparation: remove duplicates, and fill missing numbers with the average ----
cleaned = df.dropDuplicates() if "dedup" in prep else df
fill = {}
for f in df.schema.fields:
    if f.name in means and means[f.name] is not None:
        # Integer columns need a whole number, so we round the average
        fill[f.name] = round(means[f.name]) if f.dataType.typeName() in ("integer", "long", "short", "byte") else float(means[f.name])
if "fill" in prep and fill:
    cleaned = cleaned.fillna(fill)
cleaned = cleaned.cache()

# Compare the data before and after the preparation
rows_after = cleaned.count()
summary = [
    ("rows", rows, rows_after),
    ("missing_values", total_nulls, count_missing(cleaned)),
    ("duplicate_rows", dups, rows_after - cleaned.dropDuplicates().count()),
]
print("PREP:", ",".join(prep))
for name, before, after in summary:
    print(f"{name}: {before} -> {after}")
prepared = spark.createDataFrame(summary, "metric string, before long, after long")

# Save the results. coalesce(1) gives one CSV file for each table
measures.coalesce(1).write.mode("overwrite").option("header", "true").csv(out + "/measures")
missing.coalesce(1).write.mode("overwrite").option("header", "true").csv(out + "/missing_by_column")
stats.coalesce(1).write.mode("overwrite").option("header", "true").csv(out + "/numeric_stats")
prepared.coalesce(1).write.mode("overwrite").option("header", "true").csv(out + "/prepared_summary")
cleaned.write.mode("overwrite").parquet(out + "/cleaned")
print("DONE")
