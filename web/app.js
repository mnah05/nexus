// Nexus KV & Raft Cluster Client Engine v2
(async function() {
  'use strict';

  // State
  let targetBaseUrl = window.location.origin;
  // Only the local Makefile demo advertises cross-port controls.
  let demoPorts = [];
  try {
    const response = await fetchWithTimeout('/admin/demo', {}, 1200);
    if (response.ok) demoPorts = await response.json();
  } catch {}
  const demo = demoPorts.length > 0;
  const clusterPorts = demo ? demoPorts : ['current'];
  const grid = document.querySelector('.node-cards-grid');
  const template = document.getElementById('nodeTemplate');
  const subtitle = document.querySelector('#sec-cluster .sec-sub');
  if (!demo) {
    grid.style.gridTemplateColumns = 'minmax(0, 1fr)';
    document.getElementById('testFollowerWriteBtn').removeAttribute('title');
    document.getElementById('testFollowerWriteBtn').classList.add('hidden');
  }
  for (const port of clusterPorts) {
    const card = template.content.firstElementChild.cloneNode(true);
    card.id += port;
    card.querySelectorAll('[id]').forEach(el => el.id += port);
    card.dataset.port = port;
    card.querySelector('.port-tag').textContent = demo ? ':' + port : '';
    if (demo) {
      card.querySelectorAll('button').forEach(btn => btn.dataset.port = port);
      const btn = document.createElement('button');
      btn.className = 'segment-btn';
      btn.dataset.node = port;
      btn.textContent = port;
      document.getElementById('customTargetBtn').before(btn);
    } else {
      card.querySelector('.node-actions').remove();
    }
    grid.appendChild(card);
  }
  let currentKeysMap = {};
  let lastLeaderPort = null;

  // DOM Elements
  const segmentBtns = document.querySelectorAll('.segment-btn');
  const customTargetBtn = document.getElementById('customTargetBtn');
  const customInputWrapper = document.getElementById('customInputWrapper');
  const customInput = document.getElementById('customTargetInput');
  const applyCustomTargetBtn = document.getElementById('applyCustomTargetBtn');

  const livePill = document.getElementById('livePill');
  const latencyLabel = document.getElementById('latencyLabel');
  const refreshBtn = document.getElementById('refreshBtn');
  const terminalLog = document.getElementById('terminalLog');
  const clearConsoleBtn = document.getElementById('clearConsoleBtn');
  const quorumStatusBadge = document.getElementById('quorumStatusBadge');
  const toastRegion = document.getElementById('toastRegion');

  // Stats
  const statKeys = document.getElementById('statKeys');
  const statAppliedIdx = document.getElementById('statAppliedIdx');
  const statSets = document.getElementById('statSets');
  const statGets = document.getElementById('statGets');
  const keyCountBadge = document.getElementById('keyCountBadge');

  // Tabs
  const tabBtns = document.querySelectorAll('.tab-btn');
  const tabPanes = document.querySelectorAll('.tab-pane');
  const quickNewKeyBtn = document.getElementById('quickNewKeyBtn');

  // Forms
  const setForm = document.getElementById('setForm');
  const setKeyInput = document.getElementById('setKey');
  const setValInput = document.getElementById('setVal');
  const valTypeBadge = document.getElementById('valTypeBadge');
  const testFollowerWriteBtn = document.getElementById('testFollowerWriteBtn');

  const getKeyInput = document.getElementById('getKeyInput');
  const getBtn = document.getElementById('getBtn');
  const getResultBox = document.getElementById('getResultBox');
  const getStatusCode = document.getElementById('getStatusCode');
  const getTimeTaken = document.getElementById('getTimeTaken');
  const getResultContent = document.getElementById('getResultContent');

  const triggerSnapshotBtn = document.getElementById('triggerSnapshotBtn');
  const snapshotIntervalInput = document.getElementById('snapshotIntervalInput');
  const saveIntervalBtn = document.getElementById('saveIntervalBtn');

  const searchKeyInput = document.getElementById('searchKeyInput');
  const dataTableBody = document.getElementById('dataTableBody');

  const MAX_LOG_LINES = 200;

  // Helper: Append log line to terminal
  function logEvent(badgeType, message) {
    const line = document.createElement('div');
    line.className = `term-line ${badgeType}`;
    const badgeText = badgeType.toUpperCase();
    line.innerHTML = `<span class="badge ${badgeType}">${escapeHtml(badgeText)}</span> ${escapeHtml(message)}`;
    terminalLog.appendChild(line);
    while (terminalLog.children.length > MAX_LOG_LINES) {
      terminalLog.firstElementChild.remove();
    }
    terminalLog.scrollTop = terminalLog.scrollHeight;
  }

  function escapeHtml(str) {
    return String(str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function notify(type, title, message, duration = 5000) {
    const toast = document.createElement('div');
    toast.className = `toast ${type}`;
    toast.innerHTML = `
      <span class="toast-mark"></span>
      <div><div class="toast-title">${escapeHtml(title)}</div><div class="toast-message">${escapeHtml(message)}</div></div>
      <button class="toast-close" type="button" aria-label="Dismiss">x</button>
    `;
    let timerId = null;
    const close = () => {
      if (timerId !== null) {
        window.clearTimeout(timerId);
        timerId = null;
      }
      toast.remove();
    };
    toast.querySelector('.toast-close').addEventListener('click', close);
    toastRegion.appendChild(toast);
    timerId = window.setTimeout(close, duration);
  }

  function askConfirmation(title, message, confirmLabel = 'Continue', danger = false) {
    return new Promise(resolve => {
      const backdrop = document.createElement('div');
      backdrop.className = 'confirm-backdrop';
      backdrop.innerHTML = `
        <div class="confirm-dialog" role="dialog" aria-modal="true" aria-labelledby="confirm-title">
          <h3 id="confirm-title">${escapeHtml(title)}</h3>
          <p>${escapeHtml(message)}</p>
          <div class="confirm-actions">
            <button class="confirm-cancel" type="button">Cancel</button>
            <button class="confirm-accept${danger ? ' danger' : ''}" type="button">${escapeHtml(confirmLabel)}</button>
          </div>
        </div>
      `;
      function onKeydown(event) {
        if (event.key === 'Escape') finish(false);
      }
      const finish = result => {
        document.removeEventListener('keydown', onKeydown);
        backdrop.remove();
        resolve(result);
      };
      backdrop.querySelector('.confirm-cancel').addEventListener('click', () => finish(false));
      backdrop.querySelector('.confirm-accept').addEventListener('click', () => finish(true));
      backdrop.addEventListener('click', event => {
        if (event.target === backdrop) finish(false);
      });
      document.addEventListener('keydown', onKeydown);
      document.body.appendChild(backdrop);
      backdrop.querySelector('.confirm-accept').focus();
    });
  }

  async function requestNodeAction(port, action) {
    try {
      const response = await fetchWithTimeout(`http://localhost:${port}/admin/${action}`, {
        method: 'POST'
      }, 1800);
      const data = await response.json();
      if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
      return data;
    } catch (directError) {
      if (action !== 'restart') throw directError;

      // A stopped node cannot receive its own restart request. Ask a surviving
      // local node to relaunch it when running via make cluster-start.
      await new Promise(resolve => window.setTimeout(resolve, 900));
      try {
        const health = await fetchWithTimeout(`http://localhost:${port}/healthz`, {}, 700);
        if (health.ok) return { message: 'node restart accepted' };
      } catch {}

      let lastError = directError;
      for (const controlPort of clusterPorts) {
        if (controlPort === port) continue;
        try {
          const response = await fetchWithTimeout(`http://localhost:${controlPort}/admin/restart-peer`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ port })
          }, 1800);
          const data = await response.json();
          if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
          return data;
        } catch (error) {
          lastError = error;
        }
      }
      throw lastError;
    }
  }

  function detectActivePort() {
    try {
      const u = new URL(targetBaseUrl);
      return u.port || (u.protocol === 'https:' ? '443' : '80');
    } catch {
      return '';
    }
  }

  // Set active target node
  function setTargetNode(url) {
    targetBaseUrl = url.replace(/\/+$/, '');
    const activePort = detectActivePort();
    
    segmentBtns.forEach(btn => {
      if (btn.dataset.node === activePort) {
        btn.classList.add('active');
      } else if (btn.dataset.node === 'custom' && !clusterPorts.includes(activePort)) {
        btn.classList.add('active');
      } else {
        btn.classList.remove('active');
      }
    });

    clusterPorts.forEach(port => {
      const card = document.getElementById(`cardNode${port}`);
      if (card) {
        if (port === activePort) {
          card.classList.add('targeted');
        } else {
          card.classList.remove('targeted');
        }
      }
    });

    logEvent('system', `Target changed to: ${targetBaseUrl}`);
    refreshAll();
  }

  // Segmented control click handlers
  segmentBtns.forEach(btn => {
    btn.addEventListener('click', () => {
      const nodeType = btn.dataset.node;
      if (nodeType === 'custom') {
        customInputWrapper.classList.toggle('hidden');
        if (!customInputWrapper.classList.contains('hidden')) {
          customInput.focus();
        }
      } else {
        customInputWrapper.classList.add('hidden');
        setTargetNode(`http://localhost:${nodeType}`);
      }
    });
  });

  applyCustomTargetBtn.addEventListener('click', () => {
    let val = customInput.value.trim();
    if (val) {
      if (!val.startsWith('http://') && !val.startsWith('https://')) {
        val = 'http://' + val;
      }
      setTargetNode(val);
      customInputWrapper.classList.add('hidden');
    }
  });

  // Clicking directly on node card selects it!
  clusterPorts.forEach(port => {
    const card = document.getElementById(`cardNode${port}`);
    if (demo && card) {
      card.addEventListener('click', () => {
        setTargetNode(`http://localhost:${port}`);
      });
    }
  });

  // Local scenario controls for taking a node out of the cluster and bringing it back.
  document.querySelectorAll('.node-control-btn').forEach(button => {
    button.addEventListener('click', async (event) => {
      event.stopPropagation();

      const port = button.dataset.port;
      const action = button.dataset.nodeAction;
      const label = action === 'restart' ? 'restart' : 'stop';
      if (!await askConfirmation(`${label} node :${port}?`, 'This is a cluster scenario test.', label, action === 'shutdown')) return;

      button.disabled = true;
      logEvent('system', `Requesting ${label} for node :${port}...`);
      try {
        await requestNodeAction(port, action);
        logEvent('success', `Node :${port} ${action === 'restart' ? 'is restarting' : 'is shutting down'}.`);
        notify('success', `Node :${port} ${action}`, action === 'restart' ? 'The node is restarting.' : 'The node is leaving the cluster.');
        setTimeout(refreshAll, 500);
      } catch (err) {
        logEvent('error', `Node :${port} ${label} failed: ${err.message}`);
        notify('error', `Node :${port} ${label} failed`, err.message);
        } finally {
        button.disabled = false;
      }
    });
  });

  // Tab Switching
  tabBtns.forEach(btn => {
    btn.addEventListener('click', () => {
      tabBtns.forEach(b => b.classList.remove('active'));
      tabPanes.forEach(p => p.classList.remove('active'));

      btn.classList.add('active');
      const targetPane = document.getElementById(btn.dataset.tab);
      if (targetPane) targetPane.classList.add('active');
    });
  });

  quickNewKeyBtn.addEventListener('click', () => {
    const setTabBtn = document.querySelector('[data-tab="tabSet"]');
    if (setTabBtn) setTabBtn.click();
    setKeyInput.focus();
  });

  // Value type detector
  const textEncoder = new TextEncoder();
  setValInput.addEventListener('input', () => {
    const rawVal = setValInput.value;
    const val = rawVal.trim();
    if (!rawVal) {
      valTypeBadge.textContent = 'Auto (String / JSON)';
      return;
    }
    if ((val.startsWith('{') && val.endsWith('}')) || (val.startsWith('[') && val.endsWith(']'))) {
      try {
        JSON.parse(val);
        valTypeBadge.textContent = 'JSON Object';
        return;
      } catch {}
    }
    valTypeBadge.textContent = `String (${textEncoder.encode(rawVal).length} bytes)`;
  });

  clearConsoleBtn.addEventListener('click', () => {
    terminalLog.innerHTML = '';
  });

  // Keyboard shortcut: pressing / focuses search input
  window.addEventListener('keydown', (e) => {
    if (e.key === '/' && document.activeElement.tagName !== 'INPUT' && document.activeElement.tagName !== 'TEXTAREA') {
      e.preventDefault();
      searchKeyInput.focus();
    }
  });

  // Fetch with timeout helper
  async function fetchWithTimeout(url, options = {}, timeoutMs = 2500) {
    const controller = new AbortController();
    const id = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const response = await fetch(url, { ...options, signal: controller.signal });
      clearTimeout(id);
      return response;
    } catch (err) {
      clearTimeout(id);
      throw err;
    }
  }

  // Poll cluster nodes status
  async function pollClusterNodes() {
    let onlineCount = 0;
    let writable = false;
    for (const port of clusterPorts) {
      const start = performance.now();
      const nodeUrl = demo ? `http://localhost:${port}` : targetBaseUrl;
      const card = document.getElementById(`cardNode${port}`);
      const badge = document.getElementById(`badge${port}`);
      const termEl = document.getElementById(`term${port}`);
      const leaderEl = document.getElementById(`leader${port}`);
      const pingEl = document.getElementById(`ping${port}`);
      const logCommitEl = document.getElementById(`logCommit${port}`);
      const appliedPairEl = document.getElementById(`appliedPair${port}`);
      const snapIdxEl = document.getElementById(`snapIdx${port}`);

      try {
        const res = await fetchWithTimeout(`${nodeUrl}/raft/status`, {}, 1500);
        const duration = Math.round(performance.now() - start);

        if (res.ok) {
          onlineCount++;
          const data = await res.json();
          const role = data.role || 'Follower';
          writable ||= data.writable;
          const memberList = Array.isArray(data.members) && data.members.length > 0
            ? data.members.map(m => `${m.id} (${m.http_addr})`).sort()
            : [data.id, ...(data.peers || [])].sort();
          card.querySelector('.name').textContent = data.id;
          subtitle.textContent = (demo ? 'Local demo controls · ' : '') +
            'Quorum ' + (Math.floor(memberList.length / 2) + 1) + '/' + memberList.length + ' · ' + memberList.join(', ');

          card.className = `mesh-card ${role.toLowerCase()}`;
          if (port === detectActivePort()) {
            card.classList.add('targeted');
          }

          badge.textContent = role;
          badge.className = `role-pill ${role.toLowerCase()}`;
          termEl.textContent = data.term != null ? data.term : '-';

          leaderEl.textContent = data.leader || 'None';
          pingEl.textContent = `${duration}ms`;
          if (logCommitEl) logCommitEl.textContent = `${data.last_log_index ?? 0} / ${data.commit_index ?? 0}`;
          if (appliedPairEl) appliedPairEl.textContent = `${data.raft_applied_index ?? 0} / ${data.kv_applied_index ?? 0}`;
          if (snapIdxEl) snapIdxEl.textContent = `${data.last_snapshot_index ?? 0}`;

          // If role changed to Leader, notify
          if (role === 'Leader' && lastLeaderPort !== port) {
            if (lastLeaderPort !== null) {
              logEvent('warn', `ELECTION: Node ${data.id} was elected NEW LEADER for Term ${data.term}!`);
            }
            lastLeaderPort = port;
          }
        } else {
          markNodeOffline(card, badge, termEl, leaderEl, pingEl, logCommitEl, appliedPairEl, snapIdxEl);
        }
      } catch {
        markNodeOffline(card, badge, termEl, leaderEl, pingEl, logCommitEl, appliedPairEl, snapIdxEl);
      }
    }

    quorumStatusBadge.textContent = demo ? onlineCount + '/' + clusterPorts.length + ' online' :
      (writable ? 'writable' : onlineCount ? 'read only' : 'offline');
    if (writable) {
      quorumStatusBadge.style.color = '#40d763';
      quorumStatusBadge.style.borderColor = 'rgba(64, 215, 99, 0.45)';
    } else {
      quorumStatusBadge.style.color = '#ff7082';
      quorumStatusBadge.style.borderColor = 'rgba(255, 112, 130, 0.45)';
    }
  }

  function markNodeOffline(card, badge, termEl, leaderEl, pingEl, logCommitEl, appliedPairEl, snapIdxEl) {
    card.className = 'mesh-card offline';
    if (card.dataset.port === detectActivePort()) {
      card.classList.add('targeted');
    }
    badge.textContent = 'Offline';
    badge.className = 'role-pill offline';
    termEl.textContent = '-';
    leaderEl.textContent = '-';
    pingEl.textContent = 'Timeout';
    if (logCommitEl) logCommitEl.textContent = '-';
    if (appliedPairEl) appliedPairEl.textContent = '-';
    if (snapIdxEl) snapIdxEl.textContent = '-';
  }

  // Poll metrics from current target
  async function pollMetrics() {
    try {
      const res = await fetchWithTimeout(`${targetBaseUrl}/metrics`, {}, 1500);
      if (res.ok) {
        const m = await res.json();
        latencyLabel.textContent = `live :${detectActivePort()}`;
        latencyLabel.style.color = '#40d763';
        livePill.classList.remove('offline');

        statKeys.textContent = m.kv?.keys_total != null ? m.kv?.keys_total : '0';
        statAppliedIdx.textContent = m.raft?.kv_applied_index != null ? m.raft.kv_applied_index : (m.kv?.applied_index ?? '0');
        if (statRaftAppliedHint) {
          statRaftAppliedHint.textContent = `raft: ${m.raft?.raft_applied_index ?? 0}`;
        }
        statSets.textContent = (m.operations_total?.set || 0) + (m.operations_total?.del || 0);
        statGets.textContent = (m.operations_total?.get || 0) + (m.operations_total?.list || 0);
        keyCountBadge.textContent = `${m.kv?.keys_total || 0} keys`;
      }
    } catch {
      latencyLabel.textContent = `down :${detectActivePort()}`;
      latencyLabel.style.color = '#ff7082';
      livePill.classList.add('offline');
    }
  }

  // Poll key list from current target
  async function pollStoreList() {
    try {
      const res = await fetchWithTimeout(`${targetBaseUrl}/list`, {}, 2000);
      if (res.ok) {
        currentKeysMap = await res.json();
        renderTable(currentKeysMap);
      }
    } catch {}
  }

  // Render Table
  function renderTable(dataMap) {
    const filter = (searchKeyInput.value || '').toLowerCase();
    const entries = Object.entries(dataMap || {});
    
    const filtered = entries.filter(([k, v]) => {
      if (!filter) return true;
      return k.toLowerCase().includes(filter) || String(v).toLowerCase().includes(filter);
    });

    if (filtered.length === 0) {
      dataTableBody.innerHTML = `
        <tr class="empty-state-row">
          <td colspan="3">
            <div class="empty-state">
              <div class="empty-icon">
                <svg width="28" height="28" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8">
                  <circle cx="11" cy="11" r="8"/><line x1="21" y1="21" x2="16.65" y2="16.65"/>
                </svg>
              </div>
              <p class="empty-title">${entries.length === 0 ? 'Store is currently empty' : 'No matching keys found'}</p>
              <span class="empty-sub">${entries.length === 0 ? 'Use the mutation form on the left to set a key!' : 'Try a different filter term'}</span>
            </div>
          </td>
        </tr>
      `;
      return;
    }

    // Sort keys alphabetically
    filtered.sort((a, b) => a[0].localeCompare(b[0]));

    let html = '';
    for (const [k, v] of filtered) {
      const safeKey = escapeHtml(k);
      const safeVal = escapeHtml(typeof v === 'object' ? JSON.stringify(v) : String(v));
      html += `
        <tr>
          <td><span class="key-token">${safeKey}</span></td>
          <td><span class="val-token" title="${safeVal}">${safeVal}</span></td>
          <td style="text-align: right;">
            <button class="btn-row-del" data-key="${safeKey}">Delete</button>
          </td>
        </tr>
      `;
    }
    dataTableBody.innerHTML = html;
  }

  dataTableBody.addEventListener('click', async (event) => {
    const btn = event.target.closest('.btn-row-del');
    if (!btn || !dataTableBody.contains(btn)) return;
    const key = btn.dataset.key;
    if (await askConfirmation(`Delete key "${key}"?`, 'This operation cannot be undone.', 'Delete', true)) {
      await executeDelete(key);
    }
  });

  searchKeyInput.addEventListener('input', () => {
    renderTable(currentKeysMap);
  });

  // Execute SET
  setForm.addEventListener('submit', async (e) => {
    e.preventDefault();
    const key = setKeyInput.value;
    const val = setValInput.value;
    if (key.trim() === '') return;

    logEvent('system', `Dispatching write key="${key}" to ${targetBaseUrl}...`);
    try {
      const start = performance.now();
      const res = await fetch(`${targetBaseUrl}/set`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ key, val })
      });
      const dur = Math.round(performance.now() - start);
      const data = await res.json();

      if (res.ok) {
        logEvent('success', `WRITE COMMITTED: key="${key}" -> raft_idx=${data.idx} (${dur}ms). Applied locally.`);
        setKeyInput.value = '';
        setValInput.value = '';
        valTypeBadge.textContent = 'Auto (String / JSON)';
        refreshAll();
      } else {
        if (res.status === 403 && data.error === 'not leader') {
          logEvent('warn', `WRITE REJECTED: Target node is Follower! Active Leader is: ${data.leader}`);
          notify('warning', 'Write rejected by follower', `Current leader: ${data.leader}`);
        } else {
          logEvent('error', `Write Error (${res.status}): ${data.error || JSON.stringify(data)}`);
        }
      }
    } catch (err) {
      logEvent('error', `Network failure during write: ${err.message}`);
    }
  });

  // Follower Write Simulation
  testFollowerWriteBtn.addEventListener('click', async () => {
    logEvent('system', 'Scanning cluster for an active Follower replica...');
    let followerPort = null;
    for (const port of clusterPorts) {
      try {
        const res = await fetch(`http://localhost:${port}/raft/status`);
        if (res.ok) {
          const s = await res.json();
          if (s.role === 'Follower') {
            followerPort = port;
            break;
          }
        }
      } catch {}
    }

    if (!followerPort) {
      notify('warning', 'No follower available', 'There are no active follower replicas right now.');
      return;
    }

    logEvent('warn', `Simulating client write to Follower (: ${followerPort})...`);
    try {
      const res = await fetch(`http://localhost:${followerPort}/set`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ key: 'demo_follower_write', val: 'blocked' })
      });
      const data = await res.json();
      if (res.status === 403) {
        logEvent('warn', `Follower (: ${followerPort}) rejected write with HTTP 403! Leader address returned: ${data.leader}`);
        notify('success', 'Follower protection verified', `Node :${followerPort} rejected the write with HTTP 403. Leader: ${data.leader || 'unknown'}.`, 7000);
      }
    } catch (err) {
      logEvent('error', `Demonstration failed: ${err.message}`);
    }
  });

  // Execute GET
  getBtn.addEventListener('click', async () => {
    const key = getKeyInput.value;
    if (key.trim() === '') return;

    logEvent('system', `GET lookup key="${key}" from ${targetBaseUrl}...`);
    const start = performance.now();
    try {
      const res = await fetch(`${targetBaseUrl}/get?key=${encodeURIComponent(key)}`);
      const dur = Math.round(performance.now() - start);
      const text = await res.text();

      getResultBox.classList.remove('hidden');
      getTimeTaken.textContent = `${dur}ms`;

      if (res.ok) {
        getStatusCode.textContent = '200 OK';
        getStatusCode.className = 'badge-status';
        try {
          const obj = JSON.parse(text);
          getResultContent.textContent = JSON.stringify(obj, null, 2);
        } catch {
          getResultContent.textContent = text;
        }
        logEvent('success', `GET "${key}" resolved in ${dur}ms`);
      } else {
        getStatusCode.textContent = `${res.status} ${res.statusText || 'Error'}`;
        getStatusCode.className = 'badge-status error';
        getResultContent.textContent = text;
        logEvent('warn', `GET "${key}" returned ${res.status}`);
      }
    } catch (err) {
      getResultBox.classList.remove('hidden');
      getStatusCode.textContent = 'Error';
      getStatusCode.className = 'badge-status error';
      getResultContent.textContent = err.message;
      logEvent('error', `GET failed: ${err.message}`);
    }
  });

  getKeyInput.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') getBtn.click();
  });

  // Execute DELETE
  async function executeDelete(key) {
    logEvent('system', `Dispatching delete for "${key}" to ${targetBaseUrl}...`);
    try {
      const res = await fetch(`${targetBaseUrl}/del`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ key })
      });
      const data = await res.json();
      if (res.ok) {
        logEvent('success', `DELETE COMMITTED: key="${key}" -> raft_idx=${data.idx}. Replicated to followers.`);
        refreshAll();
      } else {
        logEvent('error', `Delete Error (${res.status}): ${data.error}`);
        notify('error', 'Delete failed', data.error || 'The delete request was rejected.');
      }
    } catch (err) {
      logEvent('error', `Delete request failed: ${err.message}`);
    }
  }

  // Trigger Snapshot
  triggerSnapshotBtn.addEventListener('click', async () => {
    logEvent('system', `Triggering bbolt backup snapshot on ${targetBaseUrl}...`);
    try {
      const res = await fetch(`${targetBaseUrl}/snapshot`, { method: 'POST' });
      const data = await res.json();
      if (res.ok) {
        logEvent('success', 'SNAPSHOT COMPLETED: Consistent bbolt backup written.');
        notify('success', 'Snapshot complete', 'Consistent bbolt backup written.');
        refreshAll();
      } else {
        logEvent('error', `Snapshot error: ${data.error}`);
        notify('error', 'Snapshot failed', data.error || 'The snapshot request was rejected.');
      }
    } catch (err) {
      logEvent('error', `Snapshot request failed: ${err.message}`);
    }
  });

  // Save Interval
  saveIntervalBtn.addEventListener('click', async () => {
    const secs = parseInt(snapshotIntervalInput.value, 10);
    if (isNaN(secs) || secs < 0) return;

    logEvent('system', `Updating automated snapshot interval to ${secs}s...`);
    try {
      const res = await fetch(`${targetBaseUrl}/config/snapshot`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ interval_secs: secs })
      });
      const data = await res.json();
      if (res.ok) {
        logEvent('success', `Snapshot interval updated to ${secs} seconds.`);
      } else {
        logEvent('error', `Interval update failed: ${data.error}`);
      }
    } catch (err) {
      logEvent('error', `Interval update failed: ${err.message}`);
    }
  });

  // Refresh All
  let refreshInFlight = false;
  async function refreshAll() {
    if (refreshInFlight) return;
    refreshInFlight = true;
    try {
      await Promise.all([
        pollClusterNodes(),
        pollMetrics(),
        pollStoreList()
      ]);
    } finally {
      refreshInFlight = false;
    }
  }

  refreshBtn.addEventListener('click', () => {
    refreshAll();
    logEvent('system', 'Manual refresh triggered.');
  });

  // Sidebar navigation
  const navItems = document.querySelectorAll('.nav-item');
  navItems.forEach(item => {
    item.addEventListener('click', () => {
      navItems.forEach(i => i.classList.remove('active'));
      item.classList.add('active');
    });
  });

  // Startup
  setTargetNode(targetBaseUrl);
  setInterval(refreshAll, 1500);

})();
