// All project settings in one place
const path = require("path");
// Load the AWS keys from .env (on Render they are environment variables)
require("dotenv").config({ path: path.join(__dirname, "..", ".env") });

const REGION = process.env.AWS_REGION;
const BUCKET = process.env.S3_BUCKET;
// DynamoDB table of the job history
const TABLE = "spark-jobs-history";
const PORT = process.env.PORT || 3000;
// Upload limit: 60 MB, because the free server has only 512 MB of memory
const MAX_UPLOAD_BYTES = 60 * 1024 * 1024;

// Available tasks: the Glue job of each task and the names of its result folders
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

// Preparation operations for the basic analysis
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
