// Starting point of the server: connects the routes and shows the web page
const { PORT, BUCKET } = require("./config");
const path = require("path");
const express = require("express");
const { ListObjectsV2Command } = require("@aws-sdk/client-s3");
const { s3 } = require("./aws");

const app = express();
// Read JSON requests and serve the files of the web page
app.use(express.json());
app.use(express.static(path.join(__dirname, "..", "frontend")));

// Health check: tests the connection with S3
app.get("/api/health", async (req, res) => {
  try {
    const out = await s3.send(
      new ListObjectsV2Command({
        Bucket: BUCKET,
        Prefix: "raw/",
        MaxKeys: 5,
      }),
    );
    res.json({ ok: true, files: (out.Contents || []).map((o) => o.Key) });
  } catch (e) {
    res.status(500).json({ ok: false, error: e.name });
  }
});

// API routes: one file for uploads and one for jobs
app.use("/api/upload", require("./routes/upload"));
app.use("/api/jobs", require("./routes/jobs"));

app.listen(PORT, () => console.log("Server on port " + PORT));
