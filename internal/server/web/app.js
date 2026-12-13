// Conveyor dashboard: plain JavaScript, no build step. Polls the REST API.
"use strict";

const $ = (sel) => document.querySelector(sel);
const state = { view: "overview", jobState: "", queue: "", jobs: [], nextBefore: null, openJob: null };

// ------------------------------------------------------------------ helpers

const esc = (v) =>
  String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);

const fmt = (n) => Number(n || 0).toLocaleString();

function ago(iso) {
  if (!iso) return "—";
  const s = (Date.now() - new Date(iso).getTime()) / 1000;
  const abs = Math.abs(s);
  const unit = abs < 60 ? [abs, "s"] : abs < 3600 ? [abs / 60, "m"] : abs < 86400 ? [abs / 3600, "h"] : [abs / 86400, "d"];
  const txt = `${Math.floor(unit[0])}${unit[1]}`;
  return s >= 0 ? `${txt} ago` : `in ${txt}`;
}

function duration(sec) {
  if (!sec) return "0s";
  if (sec < 1) return `${Math.round(sec * 1000)}ms`;
  if (sec < 60) return `${sec.toFixed(1)}s`;
  if (sec < 3600) return `${Math.floor(sec / 60)}m ${Math.round(sec % 60)}s`;
  return `${(sec / 3600).toFixed(1)}h`;
}

function toast(msg) {
  const t = $("#toast");
  t.textContent = msg;
  t.classList.add("show");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => t.classList.remove("show"), 2500);
}

async function api(path, opts = {}) {
  const headers = { "Content-Type": "application/json" };
  const token = localStorage.getItem("conveyor-token");
  if (token) headers.Authorization = `Bearer ${token}`;
  const res = await fetch(path, { ...opts, headers });
  if (res.status === 401) {
    const t = prompt("This Conveyor server requires an API token for changes:");
    if (t) {
      localStorage.setItem("conveyor-token", t);
      return api(path, opts);
    }
  }
  if (res.status === 204) return null;
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.error || res.statusText);
  return body;
}

const badge = (s) => `<span class="badge ${esc(s)}">${esc(s)}</span>`;

function setStatus(ok) {
  const el = $("#status");
  el.classList.toggle("live", ok);
  el.classList.toggle("down", !ok);
  $("#status-text").textContent = ok ? "live" : "disconnected";
}

// ----------------------------------------------------------------- overview

async function loadOverview() {
  const [stats, queues, workers] = await Promise.all([api("/api/v1/stats"), api("/api/v1/queues"), api("/api/v1/workers")]);
  const t = stats.totals;
  const cards = [
    ["Ready", t.pending],
    ["Scheduled", t.scheduled],
    ["Running", t.running],
    ["Succeeded", t.succeeded, "ok"],
    ["Dead", t.dead, t.dead > 0 ? "bad" : ""],
    ["Workers", workers.workers.length],
    ["Max latency", null, "", duration(t.latency_seconds)],
  ];
  $("#cards").innerHTML = cards
    .map(([label, v, cls, text]) => `<div class="card ${cls || ""}"><div class="label">${label}</div><div class="value">${text ?? fmt(v)}</div></div>`)
    .join("");

  drawChart(stats.throughput);

  $("#queues").innerHTML = queues.queues.length
    ? queues.queues
        .map(
          (q) => `<tr>
        <td><strong>${esc(q.name)}</strong> ${q.paused ? badge("paused") : ""}</td>
        <td class="num">${fmt(q.pending)}</td><td class="num">${fmt(q.scheduled)}</td><td class="num">${fmt(q.running)}</td>
        <td class="num">${fmt(q.succeeded)}</td><td class="num">${fmt(q.dead)}</td><td class="num">${duration(q.latency_seconds)}</td>
        <td class="num">
          <button class="btn small ghost" data-act="${q.paused ? "resume" : "pause"}" data-queue="${esc(q.name)}">${q.paused ? "Resume" : "Pause"}</button>
          ${q.dead > 0 ? `<button class="btn small danger" data-act="retry-dead" data-queue="${esc(q.name)}">Retry dead</button>` : ""}
        </td></tr>`,
        )
        .join("")
    : `<tr><td colspan="8" class="empty">No queues yet. Enqueue a job to get started.</td></tr>`;

  const sel = $("#queue-filter");
  const current = sel.value;
  sel.innerHTML = `<option value="">All queues</option>` + queues.queues.map((q) => `<option>${esc(q.name)}</option>`).join("");
  sel.value = current;
}

function drawChart(points) {
  const el = $("#chart");
  const W = el.clientWidth - 36 || 800;
  const H = 200;
  const pad = { l: 40, b: 22, t: 8 };
  const maxV = Math.max(5, ...points.map((p) => p.succeeded + p.failed));
  const scale = (v) => ((H - pad.b - pad.t) * v) / maxV;
  const bw = (W - pad.l) / points.length;
  const ns = "http://www.w3.org/2000/svg";
  let svg = `<svg xmlns="${ns}" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" role="img" aria-label="Jobs finished per minute">`;
  for (let i = 0; i <= 4; i++) {
    const v = Math.round((maxV * i) / 4);
    const y = H - pad.b - scale(v);
    svg += `<line class="grid" x1="${pad.l}" x2="${W}" y1="${y}" y2="${y}"/><text class="axis" x="${pad.l - 6}" y="${y + 4}" text-anchor="end">${fmt(v)}</text>`;
  }
  points.forEach((p, i) => {
    const x = pad.l + i * bw + 1;
    const w = Math.max(1, bw - 2);
    const hs = scale(p.succeeded);
    const hf = scale(p.failed);
    const y = H - pad.b;
    svg += `<rect class="ok" x="${x}" y="${y - hs}" width="${w}" height="${hs}"><title>${new Date(p.minute).toLocaleTimeString()} · ${p.succeeded} succeeded, ${p.failed} failed</title></rect>`;
    if (hf) svg += `<rect class="bad" x="${x}" y="${y - hs - hf}" width="${w}" height="${hf}"/>`;
    if (i % 10 === 0) svg += `<text class="axis" x="${x}" y="${H - 6}">${new Date(p.minute).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })}</text>`;
  });
  el.innerHTML = svg + "</svg>";
}

// --------------------------------------------------------------------- jobs

async function loadJobs(append = false) {
  const params = new URLSearchParams({ limit: "50" });
  if (state.jobState) params.set("state", state.jobState);
  if (state.queue) params.set("queue", state.queue);
  if (append && state.nextBefore) params.set("before_id", state.nextBefore);
  const res = await api(`/api/v1/jobs?${params}`);
  state.jobs = append ? state.jobs.concat(res.jobs) : res.jobs;
  state.nextBefore = res.next_before_id || null;
  $("#more").disabled = res.jobs.length < 50;
  $("#jobs").innerHTML = state.jobs.length
    ? state.jobs
        .map(
          (j) => `<tr data-id="${j.id}">
        <td class="mono">#${j.id}</td><td class="mono">${esc(j.type)}</td><td>${esc(j.queue)}</td><td>${badge(j.state)}</td>
        <td class="num">${j.attempts}/${j.max_attempts}</td><td>${ago(j.run_at)}</td>
        <td class="err">${esc(j.last_error || "")}</td></tr>`,
        )
        .join("")
    : `<tr><td colspan="7" class="empty">No jobs match this filter.</td></tr>`;
}

async function openJob(id) {
  state.openJob = id;
  const { job, attempts } = await api(`/api/v1/jobs/${id}`);
  $("#drawer-title").textContent = `Job #${job.id}`;
  const json = (v) => esc(JSON.stringify(v, null, 2));
  $("#drawer-body").innerHTML = `
    <dl class="kv">
      <dt>State</dt><dd>${badge(job.state)}</dd>
      <dt>Type</dt><dd class="mono">${esc(job.type)}</dd>
      <dt>Queue</dt><dd>${esc(job.queue)} · priority ${job.priority}</dd>
      <dt>Attempts</dt><dd>${job.attempts} of ${job.max_attempts}</dd>
      <dt>Run at</dt><dd>${new Date(job.run_at).toLocaleString()} (${ago(job.run_at)})</dd>
      <dt>Created</dt><dd>${new Date(job.created_at).toLocaleString()}</dd>
      ${job.finished_at ? `<dt>Finished</dt><dd>${new Date(job.finished_at).toLocaleString()}</dd>` : ""}
      ${job.locked_by ? `<dt>Worker</dt><dd class="mono">${esc(job.locked_by)}</dd>` : ""}
      <dt>Timeout</dt><dd>${job.timeout_seconds}s</dd>
      ${job.unique_key ? `<dt>Unique key</dt><dd class="mono">${esc(job.unique_key)}</dd>` : ""}
    </dl>
    <div class="drawer-actions">
      ${["dead", "cancelled"].includes(job.state) ? `<button class="btn" data-job-act="retry">Retry</button>` : ""}
      ${job.state === "pending" ? `<button class="btn danger" data-job-act="cancel">Cancel</button>` : ""}
    </div>
    <h3>Payload</h3><pre class="json">${json(job.payload)}</pre>
    ${job.result ? `<h3>Result</h3><pre class="json">${json(job.result)}</pre>` : ""}
    ${job.last_error ? `<h3>Last error</h3><pre class="error">${esc(job.last_error)}</pre>` : ""}
    <h3>Attempts</h3>
    ${
      attempts.length
        ? `<ul class="timeline">${attempts
            .map(
              (a) => `<li class="${esc(a.outcome)}">
          <div><strong>#${a.attempt}</strong> ${badge(a.outcome)} <span class="mono muted">${esc(a.worker_id)}</span></div>
          <div class="when">${new Date(a.finished_at).toLocaleString()}${a.started_at ? ` · took ${duration((new Date(a.finished_at) - new Date(a.started_at)) / 1000)}` : ""}</div>
          ${a.error ? `<div class="msg">${esc(a.error.split("\n")[0])}</div>` : ""}
        </li>`,
            )
            .join("")}</ul>`
        : `<p class="muted">Not attempted yet.</p>`
    }`;
  $("#drawer").classList.add("open");
  $("#scrim").classList.add("open");
}

function closeDrawer() {
  state.openJob = null;
  if (location.hash.startsWith("#job/")) history.replaceState(null, "", "#jobs");
  $("#drawer").classList.remove("open");
  $("#scrim").classList.remove("open");
}

// ------------------------------------------------------- workers, schedules

async function loadWorkers() {
  const { workers } = await api("/api/v1/workers");
  $("#workers").innerHTML = workers.length
    ? workers
        .map(
          (w) => `<tr><td class="mono">${esc(w.id)}</td><td>${esc(w.hostname)}</td><td>${w.queues.map(esc).join(", ")}</td>
        <td class="num">${w.in_flight}/${w.concurrency}</td><td class="num">${fmt(w.processed)}</td>
        <td>${ago(w.started_at)}</td><td>${ago(w.last_seen_at)}</td></tr>`,
        )
        .join("")
    : `<tr><td colspan="7" class="empty">No workers online. Start one with <code>conveyor worker</code>.</td></tr>`;
}

async function loadSchedules() {
  const { schedules } = await api("/api/v1/schedules");
  $("#schedules").innerHTML = schedules.length
    ? schedules
        .map(
          (s) => `<tr><td><strong>${esc(s.name)}</strong> ${s.enabled ? "" : badge("disabled")}</td><td class="mono">${esc(s.cron)}</td>
        <td class="mono">${esc(s.type)}</td><td>${esc(s.queue)}</td><td>${ago(s.last_run_at)}</td><td>${ago(s.next_run_at)}</td>
        <td class="num"><button class="btn small danger" data-del-schedule="${esc(s.name)}">Delete</button></td></tr>`,
        )
        .join("")
    : `<tr><td colspan="7" class="empty">No schedules.</td></tr>`;
}

// ------------------------------------------------------------------ refresh

const loaders = { overview: loadOverview, jobs: () => loadJobs(false), workers: loadWorkers, schedules: loadSchedules };

async function refresh() {
  try {
    await loaders[state.view]();
    if (state.openJob) await openJob(state.openJob);
    setStatus(true);
  } catch (e) {
    console.error(e);
    setStatus(false);
  }
}

// ------------------------------------------------------------------- events

function showView(v) {
  if (!loaders[v]) v = "overview";
  state.view = v;
  document.querySelectorAll("#nav button").forEach((b) => b.classList.toggle("active", b.dataset.view === v));
  document.querySelectorAll(".view").forEach((s) => s.classList.toggle("active", s.id === `view-${v}`));
}

// Routes: #overview, #jobs, #workers, #schedules, #job/<id> (shareable links).
function route() {
  const [view, id] = location.hash.slice(1).split("/");
  if (view === "job" && id) {
    showView("jobs");
    refresh().then(() => openJob(id));
    return;
  }
  showView(view || "overview");
  refresh();
}
window.addEventListener("hashchange", route);

$("#nav").addEventListener("click", (e) => {
  const v = e.target.dataset.view;
  if (v) location.hash = v;
});

$("#state-filter").addEventListener("click", (e) => {
  if (e.target.dataset.state === undefined) return;
  state.jobState = e.target.dataset.state;
  document.querySelectorAll("#state-filter button").forEach((b) => b.classList.toggle("active", b === e.target));
  loadJobs();
});

$("#queue-filter").addEventListener("change", (e) => {
  state.queue = e.target.value;
  loadJobs();
});

$("#more").addEventListener("click", () => loadJobs(true));
$("#jobs").addEventListener("click", (e) => {
  const tr = e.target.closest("tr[data-id]");
  if (tr) location.hash = `job/${tr.dataset.id}`;
});
$("#drawer-close").addEventListener("click", closeDrawer);
$("#scrim").addEventListener("click", closeDrawer);
document.addEventListener("keydown", (e) => e.key === "Escape" && closeDrawer());

$("#drawer-body").addEventListener("click", async (e) => {
  const act = e.target.dataset.jobAct;
  if (!act) return;
  try {
    await api(`/api/v1/jobs/${state.openJob}/${act}`, { method: "POST" });
    toast(act === "retry" ? "Job re-queued" : "Job cancelled");
    refresh();
  } catch (err) {
    toast(err.message);
  }
});

$("#queues").addEventListener("click", async (e) => {
  const { act, queue } = e.target.dataset;
  if (!act) return;
  try {
    const res = await api(`/api/v1/queues/${encodeURIComponent(queue)}/${act}`, { method: "POST" });
    toast(act === "retry-dead" ? `${res.requeued} job(s) re-queued` : `Queue ${queue} ${act}d`);
    refresh();
  } catch (err) {
    toast(err.message);
  }
});

$("#schedules").addEventListener("click", async (e) => {
  const name = e.target.dataset.delSchedule;
  if (!name || !confirm(`Delete schedule "${name}"?`)) return;
  try {
    await api(`/api/v1/schedules/${encodeURIComponent(name)}`, { method: "DELETE" });
    toast("Schedule deleted");
    refresh();
  } catch (err) {
    toast(err.message);
  }
});

$("#enqueue-btn").addEventListener("click", () => {
  $("#enqueue-error").textContent = "";
  $("#enqueue-dialog").showModal();
});

$("#enqueue-form").addEventListener("submit", async (e) => {
  if (e.submitter?.value !== "ok") return;
  e.preventDefault();
  const f = new FormData(e.target);
  let payload;
  try {
    payload = JSON.parse(f.get("payload") || "{}");
  } catch {
    $("#enqueue-error").textContent = "Payload is not valid JSON.";
    return;
  }
  try {
    const job = await api("/api/v1/jobs", {
      method: "POST",
      body: JSON.stringify({
        type: f.get("type"),
        queue: f.get("queue") || "default",
        payload,
        priority: Number(f.get("priority")),
        delay_seconds: Number(f.get("delay_seconds")),
        max_attempts: Number(f.get("max_attempts")),
      }),
    });
    $("#enqueue-dialog").close();
    toast(`Enqueued job #${job.id}`);
    refresh();
  } catch (err) {
    $("#enqueue-error").textContent = err.message;
  }
});

route();
setInterval(refresh, 2000);
window.addEventListener("resize", () => state.view === "overview" && refresh());
