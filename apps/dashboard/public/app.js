/* global document, sessionStorage, fetch, URLSearchParams, clearTimeout, location, setTimeout, window */
const view = document.querySelector("#view");
const notice = document.querySelector("#notice");
const routeTitle = document.querySelector("#routeTitle");
const routeEyebrow = document.querySelector("#routeEyebrow");
const connectionState = document.querySelector("#connectionState");
const tokenDialog = document.querySelector("#tokenDialog");
const tokenInput = document.querySelector("#tokenInput");
const tokenForm = document.querySelector("#tokenForm");
let token = sessionStorage.getItem("durableEngineToken") ?? "";
let refreshTimer;

const escapeHtml = (value) => String(value ?? "")
  .replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")
  .replaceAll('"', "&quot;").replaceAll("'", "&#039;");
const formatNumber = (value) => new Intl.NumberFormat().format(Number(value ?? 0));
const formatDate = (value) => value ? new Intl.DateTimeFormat(undefined, {
  month: "short", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit"
}).format(new Date(value)) : "—";
const formatDuration = (milliseconds) => {
  if (milliseconds === null || milliseconds === undefined || !Number.isFinite(Number(milliseconds))) return "—";
  const value = Number(milliseconds);
  return value < 1_000 ? `${Math.round(value)} ms` : `${(value / 1_000).toFixed(2)} s`;
};
const shortId = (id) => id ? `${id.slice(0, 8)}…${id.slice(-4)}` : "—";
const statusBadge = (status) => `<span class="status ${escapeHtml(String(status).toLowerCase())}">${escapeHtml(status)}</span>`;
const executionDuration = (execution) => {
  const end = execution.completedAt ? new Date(execution.completedAt).getTime() : Date.now();
  return formatDuration(end - new Date(execution.createdAt).getTime());
};

function showNotice(message, tone = "info") {
  notice.textContent = message;
  notice.className = `notice ${tone}`;
  notice.hidden = false;
}

function clearNotice() {
  notice.hidden = true;
}

function openTokenDialog() {
  tokenInput.value = token;
  tokenDialog.showModal();
  tokenInput.focus();
}

async function api(path) {
  if (!token) throw new Error("Connect the internal API token to view operations data.");
  const response = await fetch(path, { headers: { authorization: `Bearer ${token}` } });
  if (response.status === 401) {
    sessionStorage.removeItem("durableEngineToken");
    token = "";
    connectionState.innerHTML = "<i></i>LOCKED";
    openTokenDialog();
    throw new Error("The internal API token was rejected.");
  }
  const body = await response.json();
  if (!response.ok) throw new Error(body.message ?? `Request failed with ${response.status}`);
  connectionState.innerHTML = "<i></i>LIVE";
  return body;
}

function setRouteMeta(section, title) {
  routeEyebrow.textContent = `CONTROL ROOM / ${section.toUpperCase()}`;
  routeTitle.textContent = title;
  document.querySelectorAll(".nav a").forEach((link) => {
    link.classList.toggle("active", link.dataset.route === section);
  });
}

function renderLoading() {
  view.innerHTML = `<div class="loading"><i></i><span>Reading durable state</span></div>`;
}

function executionTable(executions, emptyMessage = "No executions found.") {
  if (executions.length === 0) return `<div class="empty-state">${escapeHtml(emptyMessage)}</div>`;
  return `<div class="table-wrap"><table>
    <thead><tr><th>Execution</th><th>Workflow</th><th>Status</th><th>Started</th><th>Duration</th></tr></thead>
    <tbody>${executions.map((execution) => `<tr>
      <td><a class="id-link" href="#/executions/${encodeURIComponent(execution.id)}" title="${escapeHtml(execution.id)}">${escapeHtml(shortId(execution.id))}</a></td>
      <td><strong>${escapeHtml(execution.definitionName)}</strong><small>version ${escapeHtml(execution.definitionVersion)}</small></td>
      <td>${statusBadge(execution.status)}</td>
      <td>${escapeHtml(formatDate(execution.createdAt))}</td>
      <td>${escapeHtml(executionDuration(execution))}</td>
    </tr>`).join("")}</tbody>
  </table></div>`;
}

async function renderOverview() {
  setRouteMeta("overview", "Workflow operations");
  const [metrics, executionData] = await Promise.all([
    api("/internal/metrics"),
    api("/internal/dashboard/executions?limit=8")
  ]);
  const duration = metrics.durations.execution;
  view.innerHTML = `
    <section class="metric-grid" aria-label="Workflow status summary">
      <article class="metric primary"><span>Active executions</span><strong>${formatNumber(metrics.workflows.active)}</strong><small>${formatNumber(metrics.steps.running)} steps running</small></article>
      <article class="metric"><span>Waiting</span><strong>${formatNumber(metrics.workflows.waiting)}</strong><small>${formatNumber(metrics.steps.waiting)} timers or events</small></article>
      <article class="metric"><span>Completed</span><strong>${formatNumber(metrics.workflows.completed)}</strong><small>p95 ${escapeHtml(formatDuration(duration.p95Ms))}</small></article>
      <article class="metric danger"><span>Failed</span><strong>${formatNumber(metrics.workflows.failed)}</strong><small>${formatNumber(metrics.attempts.expiredLeases)} expired leases</small></article>
    </section>
    <section class="overview-grid">
      <article class="panel activity-panel">
        <div class="panel-heading"><div><p class="eyebrow">LATEST ACTIVITY</p><h2>Recent executions</h2></div><a class="text-link" href="#/executions">View all</a></div>
        ${executionTable(executionData.executions)}
      </article>
      <aside class="panel signal-panel">
        <div class="panel-heading"><div><p class="eyebrow">ENGINE SIGNALS</p><h2>Attempt health</h2></div></div>
        <dl class="signal-list">
          <div><dt>Total attempts</dt><dd>${formatNumber(metrics.attempts.total)}</dd></div>
          <div><dt>Retries</dt><dd>${formatNumber(metrics.attempts.retries)}</dd></div>
          <div><dt>Failures</dt><dd>${formatNumber(metrics.attempts.failures)}</dd></div>
          <div><dt>Abandoned</dt><dd>${formatNumber(metrics.attempts.abandoned)}</dd></div>
          <div><dt>Queue p95</dt><dd>${escapeHtml(formatDuration(metrics.durations.queue.p95Ms))}</dd></div>
        </dl>
      </aside>
    </section>`;
}

async function renderWorkflows() {
  setRouteMeta("workflows", "Registered workflows");
  const { workflows } = await api("/internal/dashboard/workflows?limit=200");
  view.innerHTML = workflows.length === 0 ? `<div class="empty-state">No workflow definitions registered.</div>` : `
    <section class="workflow-grid">${workflows.map((workflow) => `
      <article class="workflow-card">
        <div class="workflow-card-top"><span class="mono">v${escapeHtml(workflow.version)}</span><span>${formatNumber(workflow.stepCount)} steps</span></div>
        <h2>${escapeHtml(workflow.name)}</h2>
        <p>${formatNumber(workflow.executionCount)} executions · ${formatNumber(workflow.activeExecutionCount)} active</p>
        <div class="workflow-stats"><span><b>${formatNumber(workflow.failedExecutionCount)}</b> failed</span><span><b>${escapeHtml(formatDate(workflow.lastExecutionAt))}</b> last run</span></div>
        <a class="card-link" href="#/executions?workflow=${encodeURIComponent(workflow.name)}">Inspect executions →</a>
      </article>`).join("")}</section>`;
}

async function renderExecutions(status, workflowName) {
  const failed = status === "FAILED";
  setRouteMeta(failed ? "failed" : "executions", failed ? "Failed workflows" : "Execution ledger");
  const query = new URLSearchParams({ limit: "200" });
  if (status) query.set("status", status);
  if (workflowName) query.set("workflowName", workflowName);
  const { executions } = await api(`/internal/dashboard/executions?${query}`);
  view.innerHTML = `<section class="panel">
    <div class="panel-heading"><div><p class="eyebrow">${failed ? "REQUIRES ATTENTION" : "DURABLE EXECUTION LOG"}</p><h2>${workflowName ? escapeHtml(workflowName) : failed ? "Recent failures" : "Latest executions"}</h2></div><span class="muted">Showing ${formatNumber(executions.length)} records</span></div>
    ${executionTable(executions, failed ? "No failed workflows." : "No executions found.")}
  </section>`;
}

async function renderExecutors() {
  setRouteMeta("executors", "Executor activity");
  const { executors } = await api("/internal/dashboard/executors?limit=200");
  view.innerHTML = `<section class="panel">
    <div class="panel-heading"><div><p class="eyebrow">LEASE OWNERSHIP</p><h2>Recent workers</h2></div><span class="muted">Historical attempt owners, not a heartbeat registry</span></div>
    ${executors.length === 0 ? `<div class="empty-state">No executor attempts recorded.</div>` : `<div class="executor-list">${executors.map((executor) => `
      <article class="executor-row">
        <span class="executor-icon">${executor.runningAttempts > 0 ? "ON" : "ID"}</span>
        <div><strong>${escapeHtml(executor.workerId)}</strong><small>Last claim ${escapeHtml(formatDate(executor.lastClaimedAt))}</small></div>
        <dl><div><dt>Attempts</dt><dd>${formatNumber(executor.totalAttempts)}</dd></div><div><dt>Running</dt><dd>${formatNumber(executor.runningAttempts)}</dd></div><div><dt>Failed</dt><dd>${formatNumber(executor.failedAttempts)}</dd></div><div><dt>Abandoned</dt><dd>${formatNumber(executor.abandonedAttempts)}</dd></div><div><dt>Avg runtime</dt><dd>${escapeHtml(formatDuration(executor.averageAttemptDurationMs))}</dd></div></dl>
      </article>`).join("")}</div>`}
  </section>`;
}

async function renderExecutionDetail(executionId) {
  setRouteMeta("executions", `Execution ${shortId(executionId)}`);
  const { execution, steps, history } = await api(`/internal/dashboard/executions/${encodeURIComponent(executionId)}`);
  const historyEvents = history.events;
  view.innerHTML = `
    <section class="detail-summary panel">
      <div><p class="eyebrow">${escapeHtml(execution.definitionName)} / VERSION ${escapeHtml(execution.definitionVersion)}</p><h2 class="full-id">${escapeHtml(execution.id)}</h2></div>
      <div class="summary-facts"><span>${statusBadge(execution.status)}</span><span><small>Started</small>${escapeHtml(formatDate(execution.createdAt))}</span><span><small>Duration</small>${escapeHtml(executionDuration(execution))}</span></div>
    </section>
    <section class="detail-grid">
      <article class="panel">
        <div class="panel-heading"><div><p class="eyebrow">STEP STATE</p><h2>Execution path</h2></div></div>
        <ol class="step-list">${steps.map((step, index) => {
          const end = step.completedAt ? new Date(step.completedAt).getTime() : Date.now();
          const duration = step.startedAt ? formatDuration(end - new Date(step.startedAt).getTime()) : "—";
          return `<li class="step-item ${escapeHtml(step.status.toLowerCase())}">
            <span class="step-index">${String(index + 1).padStart(2, "0")}</span>
            <div><strong>${escapeHtml(step.stepName)}</strong><small>${step.dependencies?.length ? `Depends on ${step.dependencies.map(escapeHtml).join(", ")} · ` : "Root · "}Attempt ${formatNumber(step.attempt)} of ${formatNumber(step.maxAttempts)}</small>${step.error ? `<pre>${escapeHtml(JSON.stringify(step.error, null, 2))}</pre>` : ""}</div>
            <div class="step-meta">${statusBadge(step.status)}<span>${escapeHtml(duration)}</span></div>
          </li>`;
        }).join("")}</ol>
      </article>
      <article class="panel history-panel">
        <div class="panel-heading"><div><p class="eyebrow">APPEND-ONLY HISTORY</p><h2>Event timeline</h2></div>${history.nextCursor ? `<span class="muted">First 200 events</span>` : ""}</div>
        <ol class="history-list">${historyEvents.map((event) => `<li><i></i><div><strong>${escapeHtml(event.eventType.replaceAll("_", " "))}</strong><small>${escapeHtml(formatDate(event.createdAt))}</small><code>${escapeHtml(event.stepExecutionId ? shortId(event.stepExecutionId) : "workflow")}</code></div></li>`).join("")}</ol>
      </article>
    </section>`;
}

async function renderRoute() {
  clearTimeout(refreshTimer);
  clearNotice();
  renderLoading();
  const raw = location.hash.replace(/^#\/?/, "") || "overview";
  const [path, queryString = ""] = raw.split("?");
  const segments = path.split("/");
  try {
    if (segments[0] === "workflows") await renderWorkflows();
    else if (segments[0] === "failed") await renderExecutions("FAILED");
    else if (segments[0] === "executors") await renderExecutors();
    else if (segments[0] === "executions" && segments[1]) await renderExecutionDetail(decodeURIComponent(segments[1]));
    else if (segments[0] === "executions") {
      const query = new URLSearchParams(queryString);
      await renderExecutions(undefined, query.get("workflow") ?? undefined);
    } else await renderOverview();
    if (segments[0] === "overview" || raw === "overview") {
      refreshTimer = setTimeout(() => {
        if (!document.hidden) void renderRoute();
      }, 10_000);
    }
  } catch (error) {
    view.innerHTML = `<div class="empty-state error-state"><strong>Unable to load dashboard</strong><p>${escapeHtml(error.message)}</p></div>`;
    showNotice(error.message, "error");
  }
}

document.querySelector("#tokenButton").addEventListener("click", openTokenDialog);
document.querySelector("#refreshButton").addEventListener("click", () => void renderRoute());
tokenForm.addEventListener("submit", (event) => {
  const submitted = event.submitter?.value;
  if (submitted !== "connect") return;
  event.preventDefault();
  if (!tokenInput.reportValidity()) return;
  token = tokenInput.value;
  sessionStorage.setItem("durableEngineToken", token);
  tokenDialog.close();
  void renderRoute();
});
window.addEventListener("hashchange", () => void renderRoute());
document.addEventListener("visibilitychange", () => {
  if (!document.hidden && location.hash.includes("overview")) void renderRoute();
});

if (!location.hash) location.hash = "#/overview";
if (!token) openTokenDialog();
void renderRoute();
