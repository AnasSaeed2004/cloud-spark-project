require("dotenv").config();
const express = require("express");
const {
  S3Client,
  ListObjectsV2Command,
  GetObjectCommand,
  PutObjectCommand,
} = require("@aws-sdk/client-s3");
const {
  GlueClient,
  StartJobRunCommand,
  GetJobRunCommand,
} = require("@aws-sdk/client-glue");
const { DynamoDBClient } = require("@aws-sdk/client-dynamodb");
const {
  DynamoDBDocumentClient,
  PutCommand,
  GetCommand,
  UpdateCommand,
  ScanCommand,
} = require("@aws-sdk/lib-dynamodb");
const crypto = require("crypto");
const { getSignedUrl } = require("@aws-sdk/s3-request-presigner");
const multer = require("multer");

const glue = new GlueClient({ region: process.env.AWS_REGION });
const ddb = DynamoDBDocumentClient.from(
  new DynamoDBClient({ region: process.env.AWS_REGION }),
);
const TABLE = "spark-jobs-history";

// المهام المتاحة: اسم الـ Job في Glue + مجلدات النتائج لكل مهمة
const TASKS = {
  basic: {
    job: "analyze-job",
    parts: ["measures", "missing_by_column", "numeric_stats"],
  },
  kmeans: { job: "ml-task-job", parts: ["silhouette", "profiles"] },
  classify: { job: "ml-task-job", parts: ["metrics", "importance"] },
  timeseries: { job: "ml-task-job", parts: ["monthly"] },
  fpgrowth: { job: "ml-task-job", parts: ["rules", "itemsets"] },
};

const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 60 * 1024 * 1024 },
});

const app = express();
if (!process.env.APP_PASSWORD) {
  console.error("APP_PASSWORD is missing");
  process.exit(1);
}
app.use((req, res, next) => {
  const encoded = (req.headers.authorization || "").replace(/^Basic /, "");
  const [user, ...rest] = Buffer.from(encoded, "base64").toString().split(":");
  if (user === "admin" && rest.join(":") === process.env.APP_PASSWORD)
    return next();
  res.set("WWW-Authenticate", 'Basic realm="Spark App"');
  res.status(401).send("Login required");
});
app.use(express.json());
app.use(express.static("public"));

const s3 = new S3Client({ region: process.env.AWS_REGION });

// فحص الاتصال بـ S3
app.get("/api/health", async (req, res) => {
  try {
    const out = await s3.send(
      new ListObjectsV2Command({
        Bucket: process.env.S3_BUCKET,
        Prefix: "raw/",
        MaxKeys: 5,
      }),
    );
    res.json({ ok: true, files: (out.Contents || []).map((o) => o.Key) });
  } catch (e) {
    res.status(500).json({ ok: false, error: e.name });
  }
});

// رفع ملف إلى S3 + معلومات عن الملف
app.post("/api/upload", upload.single("file"), async (req, res) => {
  try {
    const f = req.file;
    if (!f) return res.status(400).json({ ok: false, error: "no file" });
    const ext = f.originalname.split(".").pop().toLowerCase();
    if (!["csv", "json", "parquet"].includes(ext)) {
      return res.status(400).json({ ok: false, error: "unsupported type" });
    }
    const safe = f.originalname.replace(/[^A-Za-z0-9._-]/g, "_");
    const key = `uploads/${Date.now()}_${safe}`;
    await s3.send(
      new PutObjectCommand({
        Bucket: process.env.S3_BUCKET,
        Key: key,
        Body: f.buffer,
      }),
    );

    const info = {
      name: f.originalname,
      type: ext,
      sizeBytes: f.size,
      s3Key: key,
    };
    if (ext === "csv") {
      const lines = f.buffer
        .toString("utf8")
        .split(/\r?\n/)
        .filter((l) => l.length);
      const header = lines[0] || "";
      const delim = header.includes(";") && !header.includes(",") ? ";" : ",";
      info.columns = header.split(delim);
      info.delimiter = delim;
      info.lines = lines.length - 1;
      info.preview = lines.slice(1, 6);
    }
    if (ext === "json") {
      const text = f.buffer.toString("utf8").trim();
      let records;
      try {
        records = text.startsWith("[")
          ? JSON.parse(text)
          : text
              .split(/\r?\n/)
              .filter((l) => l.trim())
              .map((l) => JSON.parse(l));
      } catch (err) {
        return res.status(400).json({ ok: false, error: "invalid json" });
      }
      const cols = new Set();
      records
        .slice(0, 100)
        .forEach((r) => Object.keys(r).forEach((k) => cols.add(k)));
      info.columns = [...cols];
      info.lines = records.length;
      info.preview = records.slice(0, 5).map((r) => JSON.stringify(r));
    }
    if (ext === "parquet") {
      try {
        const { parquetMetadata, parquetReadObjects } = require("hyparquet");
        const ab = f.buffer.buffer.slice(
          f.buffer.byteOffset,
          f.buffer.byteOffset + f.buffer.byteLength,
        );
        const md = parquetMetadata(ab);
        info.columns = md.schema
          .filter((s) => !s.num_children && !s.name.startsWith("__"))
          .map((s) => s.name);
        info.lines = Number(md.num_rows);
        const rows = await parquetReadObjects({
          file: ab,
          rowStart: 0,
          rowEnd: 5,
        });
        info.preview = rows.map((r) =>
          JSON.stringify(r, (k, v) => (typeof v === "bigint" ? Number(v) : v)),
        );
      } catch (err) {
        info.note = "تعذّر قراءة معلومات Parquet";
      }
    }
    res.json({ ok: true, info });
  } catch (e) {
    res.status(500).json({ ok: false, error: e.name });
  }
});

// تشغيل Job جديد على ملف مرفوع
app.post("/api/jobs", async (req, res) => {
  try {
    const { s3Key, delimiter = ",", fileName = "", task = "basic" } = req.body;
    if (!s3Key || !s3Key.startsWith("uploads/"))
      return res.status(400).json({ ok: false, error: "bad s3Key" });
    if (![",", ";", "\t", "|"].includes(delimiter))
      return res.status(400).json({ ok: false, error: "bad delimiter" });
    const def = TASKS[task];
    if (!def) return res.status(400).json({ ok: false, error: "bad task" });

    const jobId = crypto.randomUUID();
    const outputPrefix = `output/runs/${jobId}`;
    const args = {
      "--input_key": s3Key,
      "--output_prefix": outputPrefix,
      "--delimiter": delimiter,
    };
    if (def.job === "ml-task-job") args["--task"] = task;

    const run = await glue.send(
      new StartJobRunCommand({ JobName: def.job, Arguments: args }),
    );
    const item = {
      jobId,
      glueRunId: run.JobRunId,
      jobName: def.job,
      task,
      fileName,
      s3Key,
      outputPrefix,
      status: "QUEUED",
      submittedAt: new Date().toISOString(),
    };
    await ddb.send(new PutCommand({ TableName: TABLE, Item: item }));
    res.json({ ok: true, job: item });
  } catch (e) {
    res.status(500).json({ ok: false, error: e.name });
  }
});

const STATUS_MAP = {
  STARTING: "RUNNING",
  RUNNING: "RUNNING",
  STOPPING: "RUNNING",
  WAITING: "QUEUED",
  SUCCEEDED: "COMPLETED",
  FAILED: "FAILED",
  ERROR: "FAILED",
  TIMEOUT: "FAILED",
  STOPPED: "FAILED",
};

// مزامنة حالة Job من Glue وتحديث السجل (إلا إذا كانت نهائية)
async function syncJob(item) {
  if (item.status === "COMPLETED" || item.status === "FAILED") return item;
  const r = await glue.send(
    new GetJobRunCommand({
      JobName: item.jobName || "analyze-job", // السجلات القديمة بدون jobName
      RunId: item.glueRunId,
    }),
  );
  const jr = r.JobRun;
  item.status = STATUS_MAP[jr.JobRunState] || "RUNNING";
  item.glueState = jr.JobRunState;
  item.executionSeconds = jr.ExecutionTime ?? null;
  item.errorMessage = jr.ErrorMessage || null;
  item.completedAt = jr.CompletedOn ? jr.CompletedOn.toISOString() : null;
  await ddb.send(
    new UpdateCommand({
      TableName: TABLE,
      Key: { jobId: item.jobId },
      UpdateExpression:
        "SET #s=:s, glueState=:g, executionSeconds=:e, errorMessage=:m, completedAt=:c",
      ExpressionAttributeNames: { "#s": "status" },
      ExpressionAttributeValues: {
        ":s": item.status,
        ":g": item.glueState,
        ":e": item.executionSeconds,
        ":m": item.errorMessage,
        ":c": item.completedAt,
      },
    }),
  );
  return item;
}

// حالة Job
app.get("/api/jobs/:id", async (req, res) => {
  try {
    const got = await ddb.send(
      new GetCommand({ TableName: TABLE, Key: { jobId: req.params.id } }),
    );
    if (!got.Item)
      return res.status(404).json({ ok: false, error: "not found" });
    const item = await syncJob(got.Item);
    res.json({ ok: true, job: item });
  } catch (e) {
    res.status(500).json({ ok: false, error: e.name });
  }
});

// سجل كل التشغيلات (مع مزامنة الحالات غير النهائية)
app.get("/api/jobs", async (req, res) => {
  try {
    const out = await ddb.send(new ScanCommand({ TableName: TABLE }));
    const items = await Promise.all(
      (out.Items || []).map((it) => syncJob(it).catch(() => it)),
    );
    items.sort((a, b) =>
      (b.submittedAt || "").localeCompare(a.submittedAt || ""),
    );
    res.json({ ok: true, jobs: items });
  } catch (e) {
    res.status(500).json({ ok: false, error: e.name });
  }
});

// قارئ CSV بسيط يدعم الحقول بين علامات اقتباس
function parseCsv(text) {
  const rows = [];
  let row = [];
  let field = "";
  let inQ = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (inQ) {
      if (c === '"' && text[i + 1] === '"') {
        field += '"';
        i++;
      } else if (c === '"') {
        inQ = false;
      } else {
        field += c;
      }
    } else if (c === '"') {
      inQ = true;
    } else if (c === ",") {
      row.push(field);
      field = "";
    } else if (c === "\n" || c === "\r") {
      if (c === "\r" && text[i + 1] === "\n") i++;
      row.push(field);
      field = "";
      if (row.some((v) => v.length)) rows.push(row);
      row = [];
    } else {
      field += c;
    }
  }
  row.push(field);
  if (row.some((v) => v.length)) rows.push(row);
  return rows;
}

// قراءة أول ملف CSV داخل مجلد نتائج Spark وتحويله لجدول
async function readCsvFolder(prefix) {
  const list = await s3.send(
    new ListObjectsV2Command({ Bucket: process.env.S3_BUCKET, Prefix: prefix }),
  );
  const key = (list.Contents || [])
    .map((o) => o.Key)
    .find((k) => k.endsWith(".csv"));
  if (!key) return [];
  const obj = await s3.send(
    new GetObjectCommand({ Bucket: process.env.S3_BUCKET, Key: key }),
  );
  const text = await obj.Body.transformToString();
  const rows = parseCsv(text);
  if (rows.length === 0) return [];
  const headers = rows[0];
  return rows
    .slice(1)
    .map((v) => Object.fromEntries(headers.map((h, i) => [h, v[i]])));
}

// نتائج Job مكتمل (عامة لكل المهام)
app.get("/api/jobs/:id/results", async (req, res) => {
  try {
    const got = await ddb.send(
      new GetCommand({ TableName: TABLE, Key: { jobId: req.params.id } }),
    );
    const item = got.Item;
    if (!item) return res.status(404).json({ ok: false, error: "not found" });
    if (item.status !== "COMPLETED")
      return res.status(409).json({ ok: false, error: "not completed" });

    const task = item.task || "basic";
    const def = TASKS[task];
    const base = item.outputPrefix;
    const entries = await Promise.all(
      def.parts.map(async (p) => [p, await readCsvFolder(`${base}/${p}/`)]),
    );
    const tables = Object.fromEntries(entries);

    const out = { ok: true, task, parts: def.parts, tables };
    // للتوافق مع الواجهة الحالية (المهمة الأساسية)
    if (task === "basic") {
      out.measures = tables.measures;
      out.missing = tables.missing_by_column;
      out.numericStats = tables.numeric_stats;
    }
    res.json(out);
  } catch (e) {
    res.status(500).json({ ok: false, error: e.name });
  }
});

// رابط تنزيل مؤقت (5 دقائق) لنتيجة محددة
app.get("/api/jobs/:id/download/:part", async (req, res) => {
  try {
    const part = req.params.part;
    const got = await ddb.send(
      new GetCommand({ TableName: TABLE, Key: { jobId: req.params.id } }),
    );
    const item = got.Item;
    if (!item || item.status !== "COMPLETED")
      return res.status(404).json({ ok: false, error: "not available" });

    const def = TASKS[item.task || "basic"];
    if (!def.parts.includes(part))
      return res.status(400).json({ ok: false, error: "bad part" });

    const list = await s3.send(
      new ListObjectsV2Command({
        Bucket: process.env.S3_BUCKET,
        Prefix: `${item.outputPrefix}/${part}/`,
      }),
    );
    const key = (list.Contents || [])
      .map((o) => o.Key)
      .find((k) => k.endsWith(".csv"));
    if (!key) return res.status(404).json({ ok: false, error: "no file" });

    const url = await getSignedUrl(
      s3,
      new GetObjectCommand({
        Bucket: process.env.S3_BUCKET,
        Key: key,
        ResponseContentDisposition: `attachment; filename="${part}.csv"`,
      }),
      { expiresIn: 300 },
    );
    res.json({ ok: true, url });
  } catch (e) {
    res.status(500).json({ ok: false, error: e.name });
  }
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log("Server on port " + PORT));
