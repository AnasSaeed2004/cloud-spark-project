const $ = (id) => document.getElementById(id);
const esc = (s) =>
  String(s ?? "").replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ],
  );

// أسماء المهام وأجزاء النتائج بالعربي
const TASK_LABELS = {
  basic: "تحليل أساسي",
  kmeans: "K-Means",
  classify: "تصنيف",
  timeseries: "سلسلة زمنية",
  fpgrowth: "FP-Growth",
};
const PART_LABELS = {
  measures: "المقاييس",
  prepared_summary: "ملخص البيانات قبل التحضير وبعده",
  missing_by_column: "القيم المفقودة لكل عمود",
  numeric_stats: "إحصاءات الأعمدة الرقمية",
  silhouette: "جودة التجميع (Silhouette) لكل k",
  profiles: "ملامح المجموعات",
  metrics: "مقاييس النماذج",
  importance: "أهمية الميزات",
  monthly: "الإيراد الشهري",
  rules: "قواعد الارتباط (أعلى 30 حسب lift)",
  itemsets: "المجموعات المتكررة (أعلى 30)",
};

const PREP_LABELS = {
  dedup: "حذف الأسطر المكررة",
  fill: "ملء القيم الرقمية الناقصة بالمتوسط",
};

// تقصير الأرقام الطويلة: 8.0 -> 8 ، 10.337667 -> 10.3377
function fmt(v) {
  const s = String(v ?? "");
  if (!/^-?\d+(\.\d+)?$/.test(s)) return s;
  const n = Number(s);
  return Number.isInteger(n) ? String(n) : String(+n.toFixed(4));
}

function table(rows) {
  if (!rows || !rows.length) return "<p class='muted'>لا توجد بيانات</p>";
  const h = Object.keys(rows[0]);
  return (
    "<div class='table-wrap'><table class='data'><thead><tr>" +
    h.map((x) => `<th>${esc(x)}</th>`).join("") +
    "</tr></thead><tbody>" +
    rows
      .map(
        (r) =>
          "<tr>" +
          h.map((x) => `<td>${esc(fmt(r[x]))}</td>`).join("") +
          "</tr>",
      )
      .join("") +
    "</tbody></table></div>"
  );
}

const badge = (s) =>
  `<span class="badge ${esc(s)}">${s === "RUNNING" || s === "QUEUED" ? '<span class="spinner"></span>' : ""}${esc(s)}</span>`;

const fmtSize = (n) =>
  n < 1024
    ? n + " B"
    : n < 1048576
      ? (n / 1024).toFixed(1) + " KB"
      : (n / 1048576).toFixed(1) + " MB";

// وقت محلي مختصر: 2026-12-24 13:17:05
function fmtTime(iso) {
  if (!iso) return "";
  const d = new Date(iso);
  const p = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

const shorten = (s, n) => (s.length > n ? s.slice(0, n) + "..." : s);

// رسالة خطأ مفهومة
function friendlyError(msg) {
  const m = String(msg || "");
  if (m.includes("SCHEMA_MISMATCH"))
    return "الملف لا يناسب هذه المهمة: أعمدته لا تطابق بيانات Online Retail (Invoice, StockCode, Description, Quantity, InvoiceDate, Price, Customer ID, Country). جرّب «تحليل أساسي» أو ارفع الملف المناسب.";
  return m;
}

const MAX_UPLOAD_MB = 60; // نفس الحد الموجود في السيرفر
let current = null; // الملف المرفوع حالياً
let pollTimer = null;

// ---- اختيار الملف ----
$("file").onchange = () => {
  const f = $("file").files[0];
  $("fileLabel").textContent = f
    ? f.name
    : "اختر ملفاً (CSV أو JSON أو Parquet)";
  $("fileLabel").parentElement.classList.toggle("has-file", !!f);
};

// ---- رفع ----
$("btnUpload").onclick = async () => {
  const f = $("file").files[0];
  if (!f) {
    $("info").innerHTML = "<p class='err'>اختر ملفاً أولاً.</p>";
    return;
  }
  if (f.size > MAX_UPLOAD_MB * 1024 * 1024) {
    $("info").innerHTML =
      `<p class="err">الملف أكبر من ${MAX_UPLOAD_MB} MB. اختر ملفاً أصغر.</p>`;
    return;
  }
  $("btnUpload").disabled = true;
  $("info").innerHTML =
    "<p class='muted'>جاري الرفع إلى التخزين السحابي...</p>";
  const fd = new FormData();
  fd.append("file", f);
  try {
    const r = await (
      await fetch("/api/upload", { method: "POST", body: fd })
    ).json();
    if (!r.ok) {
      $("info").innerHTML = `<p class="err">فشل الرفع: ${esc(r.error)}</p>`;
      return;
    }
    const i = r.info;
    current = {
      s3Key: i.s3Key,
      delimiter: i.delimiter || ",",
      fileName: i.name,
    };
    let html = `<div class="kv-grid">
      <div class="kv"><small>الاسم</small><b>${esc(i.name)}</b></div>
      <div class="kv"><small>النوع</small><b>${esc(i.type)}</b></div>
      <div class="kv"><small>الحجم</small><b>${esc(fmtSize(i.sizeBytes))}</b></div>`;
    if (i.columns) {
      html += `<div class="kv"><small>عدد الأعمدة</small><b>${i.columns.length}</b></div>
        <div class="kv"><small>عدد الأسطر</small><b>${esc(i.lines)}</b></div>`;
    }
    html += "</div>";
    if (i.columns) {
      html += `<p class="muted">الأعمدة:</p><div class="cols">${i.columns.map(esc).join(" , ")}</div>`;
      html += `<p class="muted">معاينة:</p><pre>${i.preview.map(esc).join("\n")}</pre>`;
    }
    $("info").innerHTML = html;
    $("btnRun").disabled = false;
  } catch (e) {
    $("info").innerHTML = "<p class='err'>تعذّر الاتصال بالسيرفر</p>";
  } finally {
    $("btnUpload").disabled = false;
  }
};

// ---- عمليات التحضير (تظهر مع التحليل الأساسي فقط) ----
const togglePrep = () => ($("prepBox").hidden = $("task").value !== "basic");
$("task").onchange = togglePrep;
togglePrep();
const selectedPrep = () =>
  [...document.querySelectorAll("input[name=prep]:checked")].map(
    (c) => c.value,
  );

// ---- تشغيل ----
$("btnRun").onclick = async () => {
  if (!current) return;
  $("btnRun").disabled = true;
  $("results").innerHTML = "لا توجد نتائج بعد.";
  $("runMsg").textContent = "";
  try {
    const r = await (
      await fetch("/api/jobs", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          ...current,
          task: $("task").value,
          prep: selectedPrep(),
        }),
      })
    ).json();
    if (!r.ok) {
      $("runMsg").innerHTML =
        `<span class="err">فشل التشغيل: ${esc(r.error)}</span>`;
      $("btnRun").disabled = false;
      return;
    }
    $("status").innerHTML = badge(r.job.status);
    $("runMsg").textContent = "رقم المهمة: " + r.job.jobId;
    loadHistory();
    poll(r.job.jobId);
  } catch (e) {
    $("runMsg").innerHTML = "<span class='err'>تعذّر الاتصال بالسيرفر</span>";
    $("btnRun").disabled = false;
  }
};

function poll(jobId) {
  clearTimeout(pollTimer);
  pollTimer = setTimeout(async () => {
    try {
      const r = await (await fetch("/api/jobs/" + jobId)).json();
      if (!r.ok) {
        $("runMsg").innerHTML = `<span class="err">${esc(r.error)}</span>`;
        $("btnRun").disabled = false;
        return;
      }
      $("status").innerHTML = badge(r.job.status);
      if (r.job.status === "COMPLETED") {
        $("runMsg").textContent = `اكتملت خلال ${r.job.executionSeconds} ثانية`;
        $("btnRun").disabled = false;
        showResults(jobId);
        loadHistory();
      } else if (r.job.status === "FAILED") {
        $("runMsg").innerHTML =
          `<span class="err">فشلت المهمة: ${esc(friendlyError(r.job.errorMessage))}</span>`;
        $("btnRun").disabled = false;
        loadHistory();
      } else {
        poll(jobId);
      }
    } catch (e) {
      poll(jobId);
    }
  }, 5000);
}

// ---- نتائج (عامة لكل المهام) ----
async function showResults(jobId) {
  $("results").innerHTML = "<p class='muted'>جاري تحميل النتائج...</p>";
  const r = await (await fetch(`/api/jobs/${jobId}/results`)).json();
  if (!r.ok) {
    $("results").innerHTML = `<span class="err">${esc(r.error)}</span>`;
    return;
  }
  let html = `<p class="muted">المهمة: <b>${esc(TASK_LABELS[r.task] || r.task)}</b></p>`;
  if (r.prep)
    html += `<p class="muted">عمليات التحضير: <b>${esc(r.prep.map((p) => PREP_LABELS[p]).join(" + ") || "بدون")}</b></p>`;
  // التشغيلات القديمة ليس فيها كل الأجزاء
  const parts = r.parts.filter(
    (p) => p !== "prepared_summary" || r.tables[p].length,
  );
  html += `<div class="dl-row"><span class="muted">تنزيل (CSV):</span>`;
  for (const p of parts) {
    html += `<button class="btn btn-light btn-small dl" data-id="${esc(jobId)}" data-part="${esc(p)}">${esc(PART_LABELS[p] || p)}</button>`;
  }
  html += `</div>`;
  for (const p of parts) {
    html += `<h3>${esc(PART_LABELS[p] || p)}</h3>` + table(r.tables[p]);
  }
  $("results").innerHTML = html;
  document.querySelectorAll(".dl").forEach(
    (b) =>
      (b.onclick = async () => {
        const d = await (
          await fetch(`/api/jobs/${b.dataset.id}/download/${b.dataset.part}`)
        ).json();
        if (d.ok) location.href = d.url;
        else alert("تعذّر التنزيل: " + d.error);
      }),
  );
}

// ---- سجل ----
async function loadHistory() {
  try {
    const r = await (await fetch("/api/jobs")).json();
    if (!r.ok) {
      $("history").innerHTML = `<span class="err">${esc(r.error)}</span>`;
      return;
    }
    if (!r.jobs.length) {
      $("history").innerHTML = "<p class='muted'>لا توجد تشغيلات بعد.</p>";
      return;
    }
    $("history").innerHTML =
      "<div class='table-wrap'><table><thead><tr><th>الملف</th><th>المهمة</th><th>الحالة</th><th>وقت البدء</th><th>وقت الانتهاء</th><th>المدة (ث)</th><th></th></tr></thead><tbody>" +
      r.jobs
        .map(
          (j) => `<tr>
        <td class="ltr">${esc(j.fileName)}</td>
        <td>${esc(TASK_LABELS[j.task || "basic"] || j.task)}</td>
        <td>${badge(j.status)}${
          j.status === "FAILED" && j.errorMessage
            ? `<div class="job-err" title="${esc(j.errorMessage)}">${esc(shorten(friendlyError(j.errorMessage), 120))}</div>`
            : ""
        }</td>
        <td class="ltr">${esc(fmtTime(j.submittedAt))}</td>
        <td class="ltr">${esc(fmtTime(j.completedAt))}</td>
        <td>${esc(j.executionSeconds ?? "")}</td>
        <td>${
          j.status === "COMPLETED"
            ? `<button class="btn btn-light btn-small view" data-id="${esc(j.jobId)}">عرض النتائج</button>`
            : ""
        }</td>
      </tr>`,
        )
        .join("") +
      "</tbody></table></div>";
    document
      .querySelectorAll(".view")
      .forEach((b) => (b.onclick = () => showResults(b.dataset.id)));
  } catch (e) {
    $("history").innerHTML = "<span class='err'>تعذّر تحميل السجل</span>";
  }
}
$("btnHistory").onclick = loadHistory;
loadHistory();
