const runButton = document.querySelector('#run-pipeline');
const pipelineStatus = document.querySelector('#pipeline-status');
const statusIndicator = document.querySelector('#status-indicator');
const lastRun = document.querySelector('#last-run');
const recordCount = document.querySelector('#record-count');
const toast = document.querySelector('#toast');
const stages = Array.from(document.querySelectorAll('.stage-card'));
const localFileControl = document.querySelector('#local-file-control');
const localFile = document.querySelector('#local-file');
let toastTimer;

function showToast(message, isError = false) {
  toast.textContent = message;
  toast.classList.add('visible');
  toast.classList.toggle('error', isError);
  window.clearTimeout(toastTimer);
  toastTimer = window.setTimeout(() => toast.classList.remove('visible'), 3200);
}

function displayTime(value) {
  if (!value) return 'No runs yet';
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString();
}

function renderRecords(records) {
  const rows = document.querySelector('#output-rows');
  rows.replaceChildren();
  if (!records.length) {
    const row = rows.insertRow();
    const cell = row.insertCell();
    cell.colSpan = 5;
    cell.className = 'empty-state';
    cell.textContent = 'No records in the latest batch.';
  }
  records.forEach((record) => {
    const row = rows.insertRow();
    [record.record_id, record.dataset, displayTime(record.processed_at), record.quality].forEach((value, index) => {
      const cell = row.insertCell();
      cell.textContent = value || '—';
      if (index === 0) cell.className = 'record-id';
      if (index === 3) cell.className = 'quality-pill';
    });
    const resultCell = row.insertCell();
    const result = document.createElement('span');
    result.className = `result-pill${record.result === 'Rejected' || record.result === 'Delivery failed' ? ' failed' : ''}`;
    const dot = document.createElement('i');
    dot.setAttribute('aria-hidden', 'true');
    result.append(dot, document.createTextNode(record.result || 'Unknown'));
    resultCell.append(result);
    if (record.error) row.title = record.error;
  });
  document.querySelector('#output-summary').textContent = records.length
    ? `Showing ${records.length} result${records.length === 1 ? '' : 's'} from the latest batch`
    : 'No records in the latest batch';
}

function renderActivities(activities) {
  const list = document.querySelector('#activity-list');
  list.replaceChildren();
  if (!activities.length) {
    const empty = document.createElement('p');
    empty.className = 'empty-state';
    empty.textContent = 'No pipeline activity yet.';
    list.append(empty);
    return;
  }
  activities.forEach((activity) => {
    const item = document.createElement('article');
    item.className = 'activity-item';
    const icon = document.createElement('span');
    icon.className = `activity-icon ${activity.kind === 'error' ? 'failure' : 'success'}`;
    icon.setAttribute('aria-hidden', 'true');
    icon.textContent = activity.kind === 'error' ? '!' : '✓';
    const details = document.createElement('div');
    const title = document.createElement('strong');
    title.textContent = activity.title;
    const description = document.createElement('p');
    description.textContent = activity.description;
    const timestamp = document.createElement('small');
    timestamp.textContent = displayTime(activity.timestamp);
    details.append(title, description, timestamp);
    item.append(icon, details);
    list.append(item);
  });
}

function renderSecurity(state) {
  if (state.mode === 'local' || state.mode === 'misconfigured') {
    document.querySelector('#security-count').textContent = 'N/A';
    document.querySelector('#security-summary').textContent = state.mode === 'local' ? 'Local file mode' : 'Configuration error';
    return;
  }
  const checks = [
    ['event_streams', 'security-es', 'security-es-icon'],
    ['cloudant', 'security-cloudant', 'security-cloudant-icon'],
    ['credentials', 'security-credentials', 'security-credentials-icon']
  ];
  let verified = 0;
  checks.forEach(([key, textId, iconId]) => {
    const value = state.security[key];
    document.querySelector(`#${textId}`).textContent = value;
    const verifiedNow = ['TLS verified', 'TLS/auth verified', 'Accepted'].includes(value);
    if (verifiedNow) verified += 1;
    const icon = document.querySelector(`#${iconId}`);
    icon.textContent = verifiedNow ? '✓' : '·';
    icon.classList.toggle('verified', verifiedNow);
  });
  document.querySelector('#security-controls').textContent = state.security.account_controls;
  document.querySelector('#security-count').innerHTML = `${verified} <span class="muted-value">/ 3</span>`;
  document.querySelector('#security-summary').textContent = verified === 3 ? 'Connector checks passed' : 'Not fully verified';
}

function renderState(state) {
  const localMode = state.mode === 'local';
  document.querySelector('#environment-label').textContent = state.mode_label;
  document.querySelector('#mode-badge').lastChild.textContent = ` ${state.mode_label}`;
  document.querySelector('#footer-mode').textContent = state.mode_label;
  localFileControl.hidden = !localMode;
  pipelineStatus.textContent = state.status;
  lastRun.textContent = displayTime(state.last_run_at);
  recordCount.textContent = state.delivered.toLocaleString();
  document.querySelector('#rejected-count').textContent = `${state.rejected.toLocaleString()} rejected`;
  const quality = state.quality_percent;
  document.querySelector('#quality-value').innerHTML = quality === null
    ? '—<span class="unit">%</span>'
    : `${quality}<span class="unit">%</span>`;
  document.querySelector('#quality-label').textContent = quality === null
    ? 'No batch'
    : (state.rejected ? 'Review rejects' : 'Validated');
  document.querySelector('#quality-track').style.width = quality === null ? '0%' : `${quality}%`;
  const isFailure = state.status === 'Failed' || state.status === 'Configuration error';
  statusIndicator.classList.toggle('failed', isFailure);
  statusIndicator.classList.toggle('pending', state.status === 'Running' || state.status === 'Not run');
  stages.forEach((stage, index) => {
    const names = ['ingest', 'validate', 'transform', 'deliver'];
    const stageStatus = stage.querySelector('.stage-status');
    stageStatus.textContent = state.stages[names[index]] || 'Not run';
    stage.classList.toggle('complete', /Connected|Passed|Completed|Written to Cloudant|Local file read/.test(stageStatus.textContent));
    stage.classList.toggle('failed', /Failed|Rejected|error/.test(stageStatus.textContent));
  });
  renderSecurity(state);
  renderRecords(state.records);
  renderActivities(state.activities);
  const footer = state.configuration_error || state.failures.map((failure) => failure.message).join(' · ');
  document.querySelector('#footer-status').textContent = footer ||
    (localMode ? 'Local runs use only the selected file and in-memory output.' : 'Connector status reflects backend checks; account controls are not verified here.');
  runButton.disabled = state.status === 'Running' || (localMode && !localFile.files.length);
}

async function loadFileRecords(file) {
  if (file.size > 10 * 1024 * 1024) throw new Error('Local input must be 10 MiB or smaller.');
  const text = await file.text();
  if (!text.trim()) throw new Error('The selected file is empty.');
  const ndjson = /\.(ndjson|jsonl)$/i.test(file.name);
  if (ndjson) {
    return text.split(/\r?\n/).filter((line) => line.trim()).map((line, index) => {
      try {
        return JSON.parse(line);
      } catch {
        throw new Error(`Invalid JSON on line ${index + 1}.`);
      }
    });
  }
  const parsed = JSON.parse(text);
  return Array.isArray(parsed) ? parsed : [parsed];
}

async function refreshStatus() {
  try {
    const response = await fetch('/api/status', { cache: 'no-store' });
    if (!response.ok) throw new Error(`Status request failed (${response.status}).`);
    renderState(await response.json());
  } catch (error) {
    pipelineStatus.textContent = 'Backend unavailable';
    runButton.disabled = true;
    showToast(error.message, true);
  }
}

runButton.addEventListener('click', async () => {
  if (runButton.disabled) return;
  runButton.disabled = true;
  pipelineStatus.textContent = 'Running';
  statusIndicator.classList.add('pending');
  let requestBody;
  try {
    if (!localFileControl.hidden) requestBody = JSON.stringify(await loadFileRecords(localFile.files[0]));
    const response = await fetch('/api/run', {
      method: 'POST',
      headers: requestBody ? { 'Content-Type': 'application/json' } : {},
      body: requestBody
    });
    const state = await response.json();
    if (state.status) renderState(state);
    if (!response.ok) throw new Error(state.failures?.[0]?.message || state.error || `Pipeline failed (${response.status}).`);
    showToast(state.status === 'No records received'
      ? 'No new records were available from Event Streams.'
      : `Pipeline finished: ${state.delivered} delivered, ${state.rejected} rejected.`);
  } catch (error) {
    await refreshStatus();
    showToast(error.message || 'Pipeline request failed.', true);
  } finally {
    await refreshStatus();
  }
});

localFile.addEventListener('change', () => {
  runButton.disabled = !localFile.files.length;
});

document.querySelector('#export-button').addEventListener('click', async () => {
  try {
    const response = await fetch('/api/output', { cache: 'no-store' });
    if (!response.ok) throw new Error(`Output request failed (${response.status}).`);
    const data = await response.json();
    if (!data.documents.length) {
      showToast('There is no delivered output to export.', true);
      return;
    }
    const blob = new Blob([JSON.stringify(data.documents, null, 2)], { type: 'application/json' });
    const downloadUrl = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = downloadUrl;
    link.download = 'pbel-processed-output.json';
    link.click();
    URL.revokeObjectURL(downloadUrl);
  } catch (error) {
    showToast(error.message, true);
  }
});

document.querySelector('#details-button').addEventListener('click', () => {
  const mode = document.querySelector('#mode-badge').textContent.trim();
  showToast(`Backend mode: ${mode}. Connector status comes from the API.`);
});

document.querySelector('#activity-button').addEventListener('click', () => {
  const count = document.querySelectorAll('#activity-list .activity-item').length;
  showToast(`${count} backend activity entr${count === 1 ? 'y' : 'ies'} shown.`);
});

refreshStatus();
