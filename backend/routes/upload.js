// Upload route: saves the file in S3 and returns its information
const express = require("express");
const multer = require("multer");
const { PutObjectCommand } = require("@aws-sdk/client-s3");
const { s3 } = require("../aws");
const { BUCKET, MAX_UPLOAD_BYTES } = require("../config");
const { getFileInfo } = require("../services/fileInfo");

const router = express.Router();
// Keep the file in memory and reject files above the limit
const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: MAX_UPLOAD_BYTES },
});

// POST /api/upload
router.post("/", upload.single("file"), async (req, res) => {
  try {
    const f = req.file;
    if (!f) return res.status(400).json({ ok: false, error: "no file" });
    // Accept only the three supported types
    const ext = f.originalname.split(".").pop().toLowerCase();
    if (!["csv", "json", "parquet"].includes(ext)) {
      return res.status(400).json({ ok: false, error: "unsupported type" });
    }
    // Clean the name and add the time, so files with the same name are not replaced
    const safe = f.originalname.replace(/[^A-Za-z0-9._-]/g, "_");
    const key = `uploads/${Date.now()}_${safe}`;
    await s3.send(
      new PutObjectCommand({
        Bucket: BUCKET,
        Key: key,
        Body: f.buffer,
      }),
    );

    // Read the columns, number of records and preview
    let details;
    try {
      details = await getFileInfo(ext, f.buffer);
    } catch (err) {
      return res.status(400).json({ ok: false, error: err.message });
    }
    const info = {
      name: f.originalname,
      type: ext,
      sizeBytes: f.size,
      s3Key: key,
      ...details,
    };
    res.json({ ok: true, info });
  } catch (e) {
    res.status(500).json({ ok: false, error: e.name });
  }
});

// Upload errors, for example a file larger than the limit
router.use((err, req, res, next) => {
  if (err.code === "LIMIT_FILE_SIZE") {
    const mb = MAX_UPLOAD_BYTES / (1024 * 1024);
    return res
      .status(413)
      .json({ ok: false, error: `الملف أكبر من ${mb} MB` });
  }
  res.status(400).json({ ok: false, error: "تعذّر استلام الملف" });
});

module.exports = router;
