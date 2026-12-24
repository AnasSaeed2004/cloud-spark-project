// إعدادات المشروع في مكان واحد
const path = require("path");
require("dotenv").config({ path: path.join(__dirname, "..", ".env") });

const REGION = process.env.AWS_REGION;
const BUCKET = process.env.S3_BUCKET;
const TABLE = "spark-jobs-history";
const PORT = process.env.PORT || 3000;
const MAX_UPLOAD_BYTES = 60 * 1024 * 1024;

// المهام المتاحة: اسم الـ Job في Glue + مجلدات النتائج لكل مهمة
const TASKS = {
  basic: {
    job: "analyze-job",
    parts: [
      "measures",
      "prepared_summary",
      "missing_by_column",
      "numeric_stats",
    ],
  },
  kmeans: { job: "ml-task-job", parts: ["silhouette", "profiles"] },
  classify: { job: "ml-task-job", parts: ["metrics", "importance"] },
  timeseries: { job: "ml-task-job", parts: ["monthly"] },
  fpgrowth: { job: "ml-task-job", parts: ["rules", "itemsets"] },
};

// عمليات التحضير المتاحة مع التحليل الأساسي
const PREP_OPS = ["dedup", "fill"];

module.exports = {
  REGION,
  BUCKET,
  TABLE,
  PORT,
  MAX_UPLOAD_BYTES,
  TASKS,
  PREP_OPS,
};
