// استخراج معلومات الملف المرفوع: الأعمدة وعدد السجلات ومعاينة
const { parquetMetadata, parquetReadObjects } = require("hyparquet");

function csvInfo(buffer) {
  const lines = buffer
    .toString("utf8")
    .split(/\r?\n/)
    .filter((l) => l.length);
  const header = lines[0] || "";
  const delimiter = header.includes(";") && !header.includes(",") ? ";" : ",";
  return {
    columns: header.split(delimiter),
    delimiter,
    lines: lines.length - 1,
    preview: lines.slice(1, 6),
  };
}

// يدعم الشكلين: مصفوفة JSON أو سجل في كل سطر
function jsonInfo(buffer) {
  const text = buffer.toString("utf8").trim();
  let records;
  try {
    records = text.startsWith("[")
      ? JSON.parse(text)
      : text
          .split(/\r?\n/)
          .filter((l) => l.trim())
          .map((l) => JSON.parse(l));
  } catch (err) {
    throw new Error("invalid json");
  }
  const cols = new Set();
  records
    .slice(0, 100)
    .forEach((r) => Object.keys(r).forEach((k) => cols.add(k)));
  return {
    columns: [...cols],
    lines: records.length,
    preview: records.slice(0, 5).map((r) => JSON.stringify(r)),
  };
}

async function parquetInfo(buffer) {
  try {
    const file = buffer.buffer.slice(
      buffer.byteOffset,
      buffer.byteOffset + buffer.byteLength,
    );
    // الأعمدة والعدد من الـ metadata، بدون قراءة البيانات نفسها
    const md = parquetMetadata(file);
    const info = {
      columns: md.schema
        .filter((s) => !s.num_children && !s.name.startsWith("__"))
        .map((s) => s.name),
      lines: Number(md.num_rows),
      preview: [],
    };
    try {
      const { compressors } = await import("hyparquet-compressors");
      const rows = await parquetReadObjects({
        file,
        compressors,
        rowStart: 0,
        rowEnd: 5,
      });
      info.preview = rows.map((r) =>
        JSON.stringify(r, (k, v) => (typeof v === "bigint" ? Number(v) : v)),
      );
    } catch (err) {
      info.preview = ["المعاينة غير متاحة لهذا الملف"];
    }
    return info;
  } catch (err) {
    return { note: "تعذّر قراءة معلومات Parquet" };
  }
}

async function getFileInfo(ext, buffer) {
  if (ext === "csv") return csvInfo(buffer);
  if (ext === "json") return jsonInfo(buffer);
  return parquetInfo(buffer);
}

module.exports = { getFileInfo };
