const express = require("express");
const crypto = require("crypto");
const { GetObjectCommand } = require("@aws-sdk/client-s3");
const { getSignedUrl } = require("@aws-sdk/s3-request-presigner");
const { StartJobRunCommand } = require("@aws-sdk/client-glue");
const {
  PutCommand,
  GetCommand,
  ScanCommand,
} = require("@aws-sdk/lib-dynamodb");
const { s3, glue, ddb } = require("../aws");
const { BUCKET, TABLE, TASKS, PREP_OPS } = require("../config");
const { syncJob } = require("../services/jobSync");
const { readCsvFolder, findCsvKey } = require("../services/results");

const router = express.Router();

// تشغيل Job جديد على ملف مرفوع
router.post("/", async (req, res) => {
  try {
    const {
      s3Key,
      delimiter = ",",
      fileName = "",
      task = "basic",
      prep = PREP_OPS,
    } = req.body;
    if (!s3Key || !s3Key.startsWith("uploads/"))
      return res.status(400).json({ ok: false, error: "bad s3Key" });
    if (![",", ";", "\t", "|"].includes(delimiter))
      return res.status(400).json({ ok: false, error: "bad delimiter" });
    const def = TASKS[task];
    if (!def) return res.status(400).json({ ok: false, error: "bad task" });
    if (!Array.isArray(prep) || !prep.every((p) => PREP_OPS.includes(p)))
      return res.status(400).json({ ok: false, error: "bad prep" });

    const jobId = crypto.randomUUID();
    const outputPrefix = `output/runs/${jobId}`;
    const args = {
      "--input_key": s3Key,
      "--output_prefix": outputPrefix,
      "--delimiter": delimiter,
    };
    if (def.job === "ml-task-job") args["--task"] = task;
    else args["--prep"] = prep.join(",") || "none";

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
      ...(task === "basic" && { prep }),
      status: "QUEUED",
      submittedAt: new Date().toISOString(),
    };
    await ddb.send(new PutCommand({ TableName: TABLE, Item: item }));
    res.json({ ok: true, job: item });
  } catch (e) {
    res.status(500).json({ ok: false, error: e.name });
  }
});

// حالة Job
router.get("/:id", async (req, res) => {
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
router.get("/", async (req, res) => {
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

// نتائج Job مكتمل (عامة لكل المهام)
router.get("/:id/results", async (req, res) => {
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

    const out = { ok: true, task, parts: def.parts, tables, prep: item.prep };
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
router.get("/:id/download/:part", async (req, res) => {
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

    const key = await findCsvKey(`${item.outputPrefix}/${part}/`);
    if (!key) return res.status(404).json({ ok: false, error: "no file" });

    const url = await getSignedUrl(
      s3,
      new GetObjectCommand({
        Bucket: BUCKET,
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

module.exports = router;
