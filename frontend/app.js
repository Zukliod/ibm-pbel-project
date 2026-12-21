const runButton = document.querySelector('#run-pipeline');
const pipelineStatus = document.querySelector('#pipeline-status');
const statusIndicator = document.querySelector('#status-indicator');
const lastRun = document.querySelector('#last-run');
const recordCount = document.querySelector('#record-count');
const toast = document.querySelector('#toast');

const stages = Array.from(document.querySelectorAll('.stage-card'));
let toastTimer;

function showToast(message) {
  toast.textContent = message;
  toast.classList.add('visible');
  window.clearTimeout(toastTimer);
  toastTimer = window.setTimeout(() => toast.classList.remove('visible'), 3200);
}

function addActivity(title, description) {
  const item = document.createElement('article');
  item.className = 'activity-item';
  item.innerHTML = '<span class="activity-icon success" aria-hidden="true">✓</span>' +
    '<div><strong></strong><p></p><small></small></div>';
  item.querySelector('strong').textContent = title;
  item.querySelector('p').textContent = description;
  item.querySelector('small').textContent = `Today, ${new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' })}`;
  document.querySelector('#activity-list').prepend(item);
}

runButton.addEventListener('click', () => {
  if (runButton.disabled) return;

  runButton.disabled = true;
  pipelineStatus.textContent = 'Running';
  statusIndicator.style.background = '#e9bd72';
  statusIndicator.style.boxShadow = '0 0 7px rgba(233, 189, 114, .65)';
  stages.forEach((stage) => stage.classList.remove('running', 'complete'));
  showToast('Starting simulated pipeline run…');

  stages.forEach((stage, index) => {
    window.setTimeout(() => {
      stage.classList.add('running');
      stage.querySelector('.stage-status').innerHTML = '<span class="check">●</span> Processing';
    }, index * 650);

    window.setTimeout(() => {
      stage.classList.remove('running');
      stage.classList.add('complete');
      stage.querySelector('.stage-status').innerHTML = '<span class="check">✓</span> Complete';

      if (index === stages.length - 1) {
        pipelineStatus.textContent = 'Complete';
        statusIndicator.style.background = '#58e0b5';
        statusIndicator.style.boxShadow = '0 0 7px rgba(88, 224, 181, .65)';
        lastRun.textContent = `Today, ${new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}`;
        recordCount.textContent = '1,326';
        addActivity('Pipeline run completed', '42 demo records processed · all checks passed');
        runButton.disabled = false;
        showToast('Simulation complete — 42 sample records processed.');
      }
    }, index * 650 + 520);
  });
});

document.querySelector('#export-button').addEventListener('click', () => {
  const sample = [
    { recordId: 'PB-00842', dataset: 'customer_events', processedAt: '09:42:18', quality: '99.2%', result: 'Validated' },
    { recordId: 'PB-00841', dataset: 'transaction_feed', processedAt: '09:42:16', quality: '98.7%', result: 'Validated' },
    { recordId: 'PB-00840', dataset: 'customer_events', processedAt: '09:42:13', quality: '97.9%', result: 'Validated' },
    { recordId: 'PB-00839', dataset: 'risk_signals', processedAt: '09:42:09', quality: '99.8%', result: 'Validated' }
  ];
  const blob = new Blob([JSON.stringify(sample, null, 2)], { type: 'application/json' });
  const downloadUrl = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = downloadUrl;
  link.download = 'pbel-sample-output.json';
  link.click();
  URL.revokeObjectURL(downloadUrl);
  showToast('Downloaded the illustrative sample output.');
});

document.querySelector('#details-button').addEventListener('click', () => {
  showToast('Demo map only. Connect real IBM Cloud services to show live details.');
});

document.querySelector('#activity-button').addEventListener('click', () => {
  showToast('This activity log contains simulated workstation events.');
});
