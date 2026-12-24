// قراءة نتائج Spark من S3
const {
  ListObjectsV2Command,
  GetObjectCommand,
} = require("@aws-sdk/client-s3");
const { s3 } = require("../aws");
const { BUCKET } = require("../config");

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

// Spark يكتب النتيجة كمجلد فيه ملف part-....csv
async function findCsvKey(prefix) {
  const list = await s3.send(
    new ListObjectsV2Command({ Bucket: BUCKET, Prefix: prefix }),
  );
  return (list.Contents || [])
    .map((o) => o.Key)
    .find((k) => k.endsWith(".csv"));
}

// قراءة أول ملف CSV داخل مجلد نتائج Spark وتحويله لجدول
async function readCsvFolder(prefix) {
  const key = await findCsvKey(prefix);
  if (!key) return [];
  const obj = await s3.send(new GetObjectCommand({ Bucket: BUCKET, Key: key }));
  const text = await obj.Body.transformToString();
  const rows = parseCsv(text);
  if (rows.length === 0) return [];
  const headers = rows[0];
  return rows
    .slice(1)
    .map((v) => Object.fromEntries(headers.map((h, i) => [h, v[i]])));
}

module.exports = { readCsvFolder, findCsvKey };
