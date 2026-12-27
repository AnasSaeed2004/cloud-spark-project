// Reads the Spark results from S3
const {
  ListObjectsV2Command,
  GetObjectCommand,
} = require("@aws-sdk/client-s3");
const { s3 } = require("../aws");
const { BUCKET } = require("../config");

// Simple CSV reader. It supports fields inside quotes
function parseCsv(text) {
  const rows = [];
  let row = [];
  let field = "";
  // true while we are inside quotes
  let inQ = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (inQ) {
      // Two quotes together mean one real quote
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
  // The last line may not end with a new line
  row.push(field);
  if (row.some((v) => v.length)) rows.push(row);
  return rows;
}

// Spark writes each result as a folder, so we look for the CSV file inside it
async function findCsvKey(prefix) {
  const list = await s3.send(
    new ListObjectsV2Command({ Bucket: BUCKET, Prefix: prefix }),
  );
  return (list.Contents || [])
    .map((o) => o.Key)
    .find((k) => k.endsWith(".csv"));
}

// Read a results folder and change it to a list of objects (one for each row)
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
