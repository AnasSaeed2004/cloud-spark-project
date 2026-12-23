const $ = (id) => document.getElementById(id);
const esc = (s) =>
  String(s ?? "").replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ],
  );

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
        body: JSON.stringify(current),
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
          `<span class="err">فشلت المهمة: ${esc(r.job.errorMessage || "")}</span>`;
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

// ---- نتائج ----
async function showResults(jobId) {
  $("results").innerHTML = "<p class='muted'>جاري تحميل النتائج...</p>";
  const r = await (await fetch(`/api/jobs/${jobId}/results`)).json();
  if (!r.ok) {
    $("results").innerHTML = `<span class="err">${esc(r.error)}</span>`;
    return;
  }
  $("results").innerHTML =
    `<div class="dl-row"><span class="muted">تنزيل (CSV):</span>
       <button class="btn btn-light btn-small dl" data-id="${esc(jobId)}" data-part="measures">المقاييس</button>
       <button class="btn btn-light btn-small dl" data-id="${esc(jobId)}" data-part="missing_by_column">المفقودة</button>
       <button class="btn btn-light btn-small dl" data-id="${esc(jobId)}" data-part="numeric_stats">الإحصاءات</button>
     </div>` +
    "<h3>المقاييس</h3>" +
    table(r.measures) +
    "<h3>القيم المفقودة لكل عمود</h3>" +
    table(r.missing) +
    "<h3>إحصاءات الأعمدة الرقمية</h3>" +
    table(r.numericStats);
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
      "<div class='table-wrap'><table><thead><tr><th>الملف</th><th>الحالة</th><th>وقت البدء</th><th>المدة (ث)</th><th></th></tr></thead><tbody>" +
      r.jobs
        .map(
          (j) => `<tr>
        <td class="ltr">${esc(j.fileName)}</td>
        <td>${badge(j.status)}</td>
        <td class="ltr">${esc((j.submittedAt || "").replace("T", " ").slice(0, 19))}</td>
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
