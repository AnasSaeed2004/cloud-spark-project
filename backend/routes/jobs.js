// Job routes: start a job, follow its status, and get its results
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

// POST /api/jobs: start a new job on an uploaded file
router.post("/", async (req, res) => {
  try {
    const {
      s3Key,
      delimiter = ",",
      fileName = "",
      task = "basic",
      prep = PREP_OPS,
    } = req.body;
    // Check the inputs before starting the job
    if (!s3Key || !s3Key.startsWith("uploads/"))
      return res.status(400).json({ ok: false, error: "bad s3Key" });
    if (![",", ";", "\t", "|"].includes(delimiter))
      return res.status(400).json({ ok: false, error: "bad delimiter" });
    const def = TASKS[task];
    if (!def) return res.status(400).json({ ok: false, error: "bad task" });
    if (!Array.isArray(prep) || !prep.every((p) => PREP_OPS.includes(p)))
      return res.status(400).json({ ok: false, error: "bad prep" });

    // Each job has its own ID and its own results folder
    const jobId = crypto.randomUUID();
    const outputPrefix = `output/runs/${jobId}`;
    const args = {
      "--input_key": s3Key,
      "--output_prefix": outputPrefix,
      "--delimiter": delimiter,
    };
    // The analytics job needs the task name, and the basic job needs the preparation
    if (def.job === "ml-task-job") args["--task"] = task;
    else args["--prep"] = prep.join(",") || "none";

    // Start the Glue job. The run ID is used later to check the status
    const run = await glue.send(
      new StartJobRunCommand({ JobName: def.job, Arguments: args }),
    );
    // Save the job in the history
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

// GET /api/jobs/:id: status of one job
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

// GET /api/jobs: all jobs, newest first
router.get("/", async (req, res) => {
  try {
    const out = await ddb.send(new ScanCommand({ TableName: TABLE }));
    // Update the jobs that are not finished yet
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

// GET /api/jobs/:id/results: result tables of a completed job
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
    // Read all the result folders of this task at the same time
    const entries = await Promise.all(
      def.parts.map(async (p) => [p, await readCsvFolder(`${base}/${p}/`)]),
    );
    const tables = Object.fromEntries(entries);

    const out = { ok: true, task, parts: def.parts, tables, prep: item.prep };
    // Extra names from the first version of the web page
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

// GET /api/jobs/:id/download/:part: temporary download link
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

    // The bucket is private, so we create a link that expires after 5 minutes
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
