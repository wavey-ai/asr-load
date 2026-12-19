(() => {
  const config = window.FEATURE_CONFIG || {};
  const manifestAttr =
    (document.getElementById('app-root') || document.body).dataset?.manifest;
  const manifestUrl = (() => {
    const raw = config.manifestUrl || manifestAttr || 'feature-tests/manifest.json';
    try {
      return new URL(raw, window.location.origin).toString();
    } catch (_) {
      return raw;
    }
  })();

  const template = `
    <div class="shell">
      <header class="hero">
        <div>
          <div class="eyebrow">Feature Tests</div>
          <h1>STT API Dashboard</h1>
          <p class="lede">Automated CI feature test results across environments</p>
          <p class="last-updated" id="last-updated"></p>
        </div>
        <div class="actions">
          <div class="refresh-controls">
            <button id="refresh-btn" class="pill" type="button">Refresh</button>
            <label class="auto-refresh-toggle">
              <input type="checkbox" id="auto-refresh" />
              Auto
            </label>
          </div>
          <label class="show-duration-toggle">
            <input type="checkbox" id="show-duration" />
            Times
          </label>
        </div>
      </header>
      <div id="status" class="banner hidden"></div>

      <section id="run-history" class="run-history-section hidden">
        <div class="section-label">
          <div class="eyebrow">Run History</div>
          <span class="run-history-count" id="run-count"></span>
        </div>
        <div id="run-history-list" class="run-history-list"></div>
      </section>

      <div id="env-tabs" class="env-tabs"></div>
      <div id="summary-bar" class="summary-bar hidden"></div>
      <section id="matrix-view" class="card hidden">
        <div class="card-header">
          <div>
            <div class="eyebrow">Test Matrix</div>
            <h3 id="matrix-title">All Tests</h3>
          </div>
        </div>
        <div class="matrix-container">
          <table class="matrix" id="matrix-table">
            <thead id="matrix-head"></thead>
            <tbody id="matrix-body"></tbody>
          </table>
        </div>
      </section>
      <section id="details-panel" class="details-panel hidden"></section>
    </div>
  `;

  const appRoot = document.getElementById('app-root') || document.body;
  appRoot.innerHTML = template;

  const state = {
    manifest: [],
    reports: new Map(),    // Cache: timestamp -> report
    currentRun: null,
    currentEnv: null,
    currentReport: null,
    selectedTest: null,
    autoRefresh: false,
    refreshInterval: null,
    showDuration: false,
    selectedRunIdx: 0,
  };

  const MAX_HISTORY_RUNS = 20;

  const statusBar = appRoot.querySelector('#status');
  const runHistory = appRoot.querySelector('#run-history');
  const runHistoryList = appRoot.querySelector('#run-history-list');
  const runCountEl = appRoot.querySelector('#run-count');
  const envTabs = appRoot.querySelector('#env-tabs');
  const summaryBar = appRoot.querySelector('#summary-bar');
  const matrixView = appRoot.querySelector('#matrix-view');
  const matrixTitle = appRoot.querySelector('#matrix-title');
  const matrixHead = appRoot.querySelector('#matrix-head');
  const matrixBody = appRoot.querySelector('#matrix-body');
  const detailsPanel = appRoot.querySelector('#details-panel');
  const refreshBtn = appRoot.querySelector('#refresh-btn');
  const autoRefreshCheck = appRoot.querySelector('#auto-refresh');
  const showDurationCheck = appRoot.querySelector('#show-duration');
  const lastUpdated = appRoot.querySelector('#last-updated');

  document.title = 'STT API Feature Tests';

  // ── Utility functions ──────────────────────────────────────────────

  function setStatus(text, tone = 'info') {
    if (!statusBar) return;
    if (!text) {
      statusBar.className = 'banner hidden';
      statusBar.textContent = '';
      return;
    }
    statusBar.className = tone === 'warn' ? 'banner warn' : 'banner';
    statusBar.textContent = text;
  }

  function escapeHtml(str) {
    return (str ?? '').toString()
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function toAbsoluteUrl(path) {
    try {
      return new URL(path, window.location.origin).toString();
    } catch (_) {
      return path;
    }
  }

  async function fetchJson(url) {
    const resp = await fetch(url, { cache: 'no-store' });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    return await resp.json();
  }

  function formatTimestamp(ts) {
    if (!ts) return 'unknown';
    const match = ts.match(/(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})(\d{2})/);
    if (match) {
      const [, y, m, d, h, min, s] = match;
      return `${y}-${m}-${d} ${h}:${min}:${s}`;
    }
    // Try ISO-ish format: 20260207T234546Z
    const match2 = ts.match(/(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})/);
    if (match2) {
      const [, y, m, d, h, min, s] = match2;
      return `${y}-${m}-${d} ${h}:${min}:${s} UTC`;
    }
    return ts;
  }

  function relativeTime(ts) {
    if (!ts) return '';
    const match = ts.match(/(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})(\d{2})/);
    if (!match) return '';
    const [, y, m, d, h, min, s] = match;
    const date = new Date(`${y}-${m}-${d}T${h}:${min}:${s}Z`);
    const now = new Date();
    const diffMs = now - date;
    const diffMin = Math.floor(diffMs / 60000);
    if (diffMin < 1) return 'just now';
    if (diffMin < 60) return `${diffMin}m ago`;
    const diffHr = Math.floor(diffMin / 60);
    if (diffHr < 24) return `${diffHr}h ago`;
    const diffDay = Math.floor(diffHr / 24);
    return `${diffDay}d ago`;
  }

  function getStatusClass(status) {
    const s = (status || '').toUpperCase();
    if (s === 'PASS') return 'pass';
    if (s === 'FAIL') return 'fail';
    if (s === 'WARN') return 'warn';
    return 'skip';
  }

  function formatDuration(ms) {
    if (ms == null) return '';
    if (ms < 1000) return `${ms}ms`;
    const sec = (ms / 1000).toFixed(1);
    return `${sec}s`;
  }

  // ── Run History ────────────────────────────────────────────────────

  function computeRunSummary(report) {
    if (!report || !report.results) return { passed: 0, failed: 0, warnings: 0, total: 0 };
    const stressTestNames = ['WS Timestamp Transcription', 'Load Test Concurrent', 'WS Concurrent Transcription'];
    const featureTests = report.results.filter(t => !stressTestNames.includes(t.name));

    let passed = 0, failed = 0, warnings = 0;
    featureTests.forEach(t => {
      const s = (t.status || '').toUpperCase();
      if (s === 'PASS') passed++;
      else if (s === 'FAIL') failed++;
      else if (s === 'WARN') { warnings++; passed++; }
      else {
        const parsed = parseTestName(t.name || '');
        const isCbWs = parsed.feature === 'Callback' && parsed.mode === 'WS';
        if (!isCbWs) failed++;
      }
    });
    return { passed, failed, warnings, total: passed + failed };
  }

  function buildMiniMatrix(report) {
    if (!report || !report.results) return '';
    const features = ['Basic', 'Timestamps', 'Diarize', 'Keywords'];
    const columns = ['HTTP EN', 'WS EN', 'HTTP ES', 'WS ES'];
    const testMap = new Map();
    report.results.forEach(t => testMap.set(t.name, t));

    let dots = '';
    features.forEach(feature => {
      columns.forEach(col => {
        // Try non-SDK name first, then SDK-prefixed name
        const test = testMap.get(`${col} ${feature}`) || testMap.get(`SDK ${col} ${feature}`);
        const status = test?.status || 'skip';
        const cls = getStatusClass(status);
        dots += `<span class="mini-dot ${cls}" title="${col} ${feature}: ${status}"></span>`;
      });
    });
    return dots;
  }

  function renderRunHistory() {
    if (!state.manifest.length) {
      runHistory.classList.add('hidden');
      return;
    }

    runHistory.classList.remove('hidden');
    const runs = state.manifest.slice(0, MAX_HISTORY_RUNS);
    runCountEl.textContent = `${runs.length} of ${state.manifest.length} runs`;

    runHistoryList.innerHTML = runs.map((entry, idx) => {
      const isSelected = idx === state.selectedRunIdx;
      const report = state.reports.get(entry.timestamp);
      const summary = report ? computeRunSummary(report) : null;
      const miniMatrix = report ? buildMiniMatrix(report) : '';

      // CI metadata (enriched by our workflow)
      const ci = report?.ci_metadata;
      const branch = entry.branch || ci?.branch || '';
      const commit = entry.commit || ci?.commit_short || '';
      const trigger = entry.trigger || ci?.trigger || '';
      const envName = entry.ci_environment || (entry.environments || []).join(', ') || '';

      // Health indicator
      let healthClass = 'unknown';
      let healthIcon = '○';
      if (summary) {
        if (summary.failed === 0 && summary.total > 0) {
          healthClass = 'healthy';
          healthIcon = '●';
        } else if (summary.failed > 0) {
          healthClass = 'unhealthy';
          healthIcon = '●';
        } else {
          healthClass = 'empty';
          healthIcon = '○';
        }
      }

      // Pass rate bar
      const passRate = summary && summary.total > 0
        ? Math.round((summary.passed / summary.total) * 100)
        : 0;

      // Trigger badge
      let triggerBadge = '';
      if (trigger === 'workflow_run' || trigger === 'push') {
        triggerBadge = '<span class="badge badge-ci">CI</span>';
      } else if (trigger === 'schedule') {
        triggerBadge = '<span class="badge badge-schedule">⏰</span>';
      } else if (trigger === 'workflow_dispatch') {
        triggerBadge = '<span class="badge badge-manual">Manual</span>';
      }

      return `
        <div class="run-card ${isSelected ? 'selected' : ''}" data-idx="${idx}">
          <div class="run-card-left">
            <span class="run-health ${healthClass}">${healthIcon}</span>
            <div class="run-card-info">
              <div class="run-card-top">
                <span class="run-timestamp">${escapeHtml(formatTimestamp(entry.timestamp))}</span>
                <span class="run-relative">${escapeHtml(relativeTime(entry.timestamp))}</span>
                ${triggerBadge}
                ${branch ? `<span class="badge badge-branch">${escapeHtml(branch)}</span>` : ''}
                ${commit ? `<span class="badge badge-commit">${escapeHtml(commit)}</span>` : ''}
              </div>
              <div class="run-card-bottom">
                ${summary
                  ? `<span class="run-pass-count">${summary.passed}/${summary.total} passed</span>
                     ${summary.warnings > 0 ? `<span class="run-warn-count">${summary.warnings} warn</span>` : ''}
                     <div class="run-pass-bar">
                       <div class="run-pass-fill ${healthClass}" style="width: ${passRate}%"></div>
                     </div>`
                  : '<span class="run-loading">Loading...</span>'}
              </div>
            </div>
          </div>
          <div class="run-card-right">
            <div class="mini-matrix-grid">
              ${miniMatrix || '<span class="run-loading">…</span>'}
            </div>
          </div>
        </div>
      `;
    }).join('');

    // Click handlers
    runHistoryList.querySelectorAll('.run-card').forEach(card => {
      card.addEventListener('click', async () => {
        const idx = parseInt(card.dataset.idx, 10);
        state.selectedRunIdx = idx;
        state.currentRun = state.manifest[idx];
        await loadReport(state.currentRun);
        renderRunHistory();
      });
    });
  }

  // ── Environment tabs ───────────────────────────────────────────────

  function renderEnvTabs(environments) {
    if (!environments || !environments.length) {
      envTabs.innerHTML = '';
      return;
    }
    envTabs.innerHTML = environments
      .map(env => {
        const isActive = env === state.currentEnv ? 'active' : '';
        return `<button class="env-tab ${isActive}" data-env="${escapeHtml(env)}">${escapeHtml(env.toUpperCase())}</button>`;
      })
      .join('');

    envTabs.querySelectorAll('.env-tab').forEach(tab => {
      tab.addEventListener('click', () => {
        state.currentEnv = tab.dataset.env;
        renderEnvTabs(state.currentReport?.environments || []);
        renderMatrix();
        renderSummary();
        clearDetails();
      });
    });
  }

  // ── Summary bar ────────────────────────────────────────────────────

  function getTestsForEnv(report, env) {
    if (!report || !report.results) return [];
    return report.results.filter(t => t.environment === env);
  }

  function renderSummary() {
    const tests = getTestsForEnv(state.currentReport, state.currentEnv);
    if (!tests.length) {
      summaryBar.classList.add('hidden');
      return;
    }

    const stressTestNames = ['WS Timestamp Transcription', 'Load Test Concurrent', 'WS Concurrent Transcription'];
    const featureTests = tests.filter(t => !stressTestNames.includes(t.name));

    let passed = 0, failed = 0, warnings = 0, skipped = 0;
    featureTests.forEach(t => {
      const status = t.status?.toUpperCase() || 'SKIP';
      if (status === 'PASS') passed++;
      else if (status === 'FAIL') failed++;
      else if (status === 'WARN') { warnings++; passed++; }
      else {
        const parsed = parseTestName(t.name || '');
        const isCallbackWebSocket = parsed.feature === 'Callback' &&
          (parsed.mode === 'WS' && (parsed.lang === 'EN' || parsed.lang === 'ES'));
        if (isCallbackWebSocket) skipped++;
        else failed++;
      }
    });

    const total = passed + failed;
    const percent = total > 0 ? Math.round((passed / total) * 100) : 0;

    // CI metadata banner
    const ci = state.currentReport?.ci_metadata;
    let ciBanner = '';
    if (ci) {
      const parts = [];
      if (ci.branch) parts.push(`<span class="badge badge-branch">${escapeHtml(ci.branch)}</span>`);
      if (ci.commit_short) parts.push(`<span class="badge badge-commit">${escapeHtml(ci.commit_short)}</span>`);
      if (ci.trigger) {
        const label = ci.trigger === 'workflow_run' ? 'Post-Deploy' : ci.trigger === 'schedule' ? 'Scheduled' : ci.trigger;
        parts.push(`<span class="ci-trigger">${escapeHtml(label)}</span>`);
      }
      if (ci.workflow_url) {
        parts.push(`<a href="${escapeHtml(ci.workflow_url)}" target="_blank" rel="noopener" class="ci-link">View Workflow →</a>`);
      }
      ciBanner = `<div class="ci-meta">${parts.join('')}</div>`;
    }

    summaryBar.classList.remove('hidden');
    summaryBar.innerHTML = `
      <div class="summary-top">
        <div class="stat pass"><span class="stat-icon">&#10003;</span> ${passed} Passed</div>
        <div class="stat fail"><span class="stat-icon">&#10007;</span> ${failed} Failed</div>
        <div class="stat warn"><span class="stat-icon">&#9888;</span> ${warnings} Warnings</div>
        <div class="stat na"><span class="stat-icon">&mdash;</span> ${skipped} N/A</div>
        <div class="stat-percent">${percent}%</div>
      </div>
      ${ciBanner}
    `;
  }

  // ── Test name parsing ──────────────────────────────────────────────

  function parseTestName(name) {
    if (name.startsWith('SDK ')) {
      const parts = name.split(' ');
      if (parts.length >= 4) {
        return { mode: parts[1], lang: parts[2], feature: parts.slice(3).join(' '), isSDK: true };
      } else if (parts.length >= 3) {
        return { mode: parts[1], lang: '', feature: parts.slice(2).join(' '), isSDK: true };
      }
    }
    const parts = name.split(' ');
    if (parts.length >= 3) {
      return { mode: parts[0], lang: parts[1], feature: parts.slice(2).join(' '), isSDK: false };
    }
    return { mode: '', lang: '', feature: name, isSDK: false };
  }

  // ── Matrix rendering ───────────────────────────────────────────────

  function renderMatrix() {
    const tests = getTestsForEnv(state.currentReport, state.currentEnv);
    if (!tests.length) {
      matrixView.classList.add('hidden');
      return;
    }

    matrixView.classList.remove('hidden');
    matrixTitle.textContent = `${state.currentEnv?.toUpperCase() || 'All'} Environment`;

    const features = ['Basic', 'Timestamps', 'Diarize', 'Keywords', 'Callback', 'Redact'];
    const columns = ['HTTP EN', 'WS EN', 'HTTP ES', 'WS ES'];
    const sdkFeatures = ['Basic', 'Timestamps', 'Diarize', 'Full', 'Interim'];

    const wstsTest = tests.find(t => t.name === 'WS Timestamp Transcription') ||
                     tests.find(t => t.name === 'Load Test Concurrent');
    const wsConcurrentTest = tests.find(t => t.name === 'WS Concurrent Transcription');

    const testMap = new Map();
    const sdkTests = [];
    tests.forEach(t => {
      testMap.set(t.name, t);
      if (parseTestName(t.name).isSDK) sdkTests.push(t);
    });

    matrixHead.innerHTML = `
      <tr>
        <th>Feature</th>
        ${columns.map(col => `<th>${escapeHtml(col)}</th>`).join('')}
      </tr>
    `;

    const showDuration = state.showDuration;
    let matrixRows = features.map(feature => {
      const cells = columns.map(col => {
        const testName = `${col} ${feature}`;
        const test = testMap.get(testName);
        const status = test?.status || 'skip';
        const statusClass = getStatusClass(status);
        const isSkip = statusClass === 'skip';
        const isCallbackWebSocket = feature === 'Callback' && (col === 'WS EN' || col === 'WS ES');
        const shouldShowNA = isSkip && isCallbackWebSocket;
        const shouldShowFail = isSkip && !isCallbackWebSocket;

        const durationText = showDuration && test?.duration_ms != null
          ? `<span class="duration-text">${formatDuration(test.duration_ms)}</span>` : '';

        let indicator;
        if (shouldShowNA) {
          indicator = `<span class="status-na" data-test="${escapeHtml(testName)}" title="${escapeHtml(testName)}: Not Applicable">N/A</span>`;
        } else if (shouldShowFail) {
          indicator = `<span class="status-dot fail" data-test="${escapeHtml(testName)}" title="${escapeHtml(testName)}: FAIL (${escapeHtml(test?.details || 'Skipped')})"></span>`;
        } else {
          indicator = `<span class="status-dot ${statusClass}" data-test="${escapeHtml(testName)}" title="${escapeHtml(testName)}: ${escapeHtml(status)}"></span>`;
        }
        return `<td><div class="status-cell">${indicator}${durationText}</div></td>`;
      }).join('');
      return `<tr><td>${escapeHtml(feature)}</td>${cells}</tr>`;
    });

    // SDK tests section
    if (sdkTests.length > 0) {
      matrixRows.push(`
        <tr class="section-header">
          <td colspan="${columns.length + 1}" style="background: linear-gradient(90deg, #334155, transparent); padding: 12px; font-weight: 700; color: #818cf8;">
            🔧 SDK Compatibility Tests - Core
          </td>
        </tr>
      `);
      matrixRows.push(`
        <tr>
          <th style="background: #0f172a;">SDK Feature</th>
          ${columns.map(col => `<th style="background: #0f172a;">${escapeHtml(col)}</th>`).join('')}
        </tr>
      `);

      const sdkCoreFeatures = ['Basic', 'Timestamps', 'Diarize', 'Interim', 'Full'];
      sdkCoreFeatures.forEach(feature => {
        const cells = columns.map(col => {
          const testName = `SDK ${col} ${feature}`;
          const test = testMap.get(testName);
          const isWsOnly = feature === 'Interim';
          const isHttpColumn = col.startsWith('HTTP');
          if (isWsOnly && isHttpColumn) {
            return `<td><div class="status-cell"><span class="status-na" title="N/A for ${col}">-</span></div></td>`;
          }
          if (test) {
            const status = test.status || 'skip';
            const statusClass = getStatusClass(status);
            const durationText = showDuration && test.duration_ms != null
              ? `<span class="duration-text">${formatDuration(test.duration_ms)}</span>` : '';
            return `<td><div class="status-cell"><span class="status-dot ${statusClass}" data-test="${escapeHtml(testName)}" title="${escapeHtml(testName)}: ${escapeHtml(status)}"></span>${durationText}</div></td>`;
          }
          return `<td><div class="status-cell"><span class="status-dot skip" data-test="${escapeHtml(testName)}" title="${escapeHtml(testName)}: not run">-</span></div></td>`;
        }).join('');
        matrixRows.push(`<tr><td class="feature-label">SDK ${escapeHtml(feature)}</td>${cells}</tr>`);
      });

      // SDK Options
      matrixRows.push(`
        <tr class="section-header">
          <td colspan="${columns.length + 1}" style="background: linear-gradient(90deg, #1e3a5f, transparent); padding: 12px; font-weight: 700; color: #60a5fa;">
            🔧 SDK Compatibility Tests - Options
          </td>
        </tr>
      `);
      matrixRows.push(`
        <tr>
          <th style="background: #0f172a;">SDK Option</th>
          ${columns.map(col => `<th style="background: #0f172a;">${escapeHtml(col)}</th>`).join('')}
        </tr>
      `);

      const sdkOptionFeatures = [
        { name: 'SmartFormat', httpOnly: false, wsOnly: false },
        { name: 'Punctuate', httpOnly: false, wsOnly: false },
        { name: 'Language', httpOnly: false, wsOnly: false },
        { name: 'Numerals', httpOnly: false, wsOnly: false },
        { name: 'Profanity', httpOnly: false, wsOnly: false },
        { name: 'Paragraphs', httpOnly: true, wsOnly: false },
        { name: 'Utterances', httpOnly: true, wsOnly: false },
        { name: 'Keywords', httpOnly: false, wsOnly: false },
        { name: 'Combined', httpOnly: false, wsOnly: false },
        { name: 'AllOpts', httpOnly: false, wsOnly: false },
      ];
      sdkOptionFeatures.forEach(featureObj => {
        const feature = featureObj.name;
        const cells = columns.map(col => {
          const testName = `SDK ${col} ${feature}`;
          const test = testMap.get(testName);
          const isWsColumn = col.startsWith('WS');
          const isHttpColumn = col.startsWith('HTTP');
          if ((featureObj.httpOnly && isWsColumn) || (featureObj.wsOnly && isHttpColumn)) {
            return `<td><div class="status-cell"><span class="status-na" title="N/A for ${col}">-</span></div></td>`;
          }
          if (test) {
            const status = test.status || 'skip';
            const statusClass = getStatusClass(status);
            const durationText = showDuration && test.duration_ms != null
              ? `<span class="duration-text">${formatDuration(test.duration_ms)}</span>` : '';
            return `<td><div class="status-cell"><span class="status-dot ${statusClass}" data-test="${escapeHtml(testName)}" title="${escapeHtml(testName)}: ${escapeHtml(status)}"></span>${durationText}</div></td>`;
          }
          return `<td><div class="status-cell"><span class="status-dot skip" data-test="${escapeHtml(testName)}" title="${escapeHtml(testName)}: not run">-</span></div></td>`;
        }).join('');
        matrixRows.push(`<tr><td class="feature-label">SDK ${escapeHtml(feature)}</td>${cells}</tr>`);
      });
    }

    matrixBody.innerHTML = matrixRows.join('');

    // WS stress tests section
    let wstsSection = matrixView.querySelector('.wsts-section');
    if (!wstsSection) {
      wstsSection = document.createElement('div');
      wstsSection.className = 'wsts-section';
      matrixView.appendChild(wstsSection);
    }

    const buildWsTestRow = (test, label, testType) => {
      if (!test) return '';
      const testStatus = test.status?.toUpperCase() || 'SKIP';
      const testStatusClass = getStatusClass(testStatus);
      const durationText = showDuration && test.duration_ms != null
        ? `<span class="duration-text">${formatDuration(test.duration_ms)}</span>` : '';

      let perTestHtml = '';
      const breakdown = test.load_breakdown;
      if (breakdown?.per_test_statuses?.length > 0) {
        perTestHtml = breakdown.per_test_statuses.map((status, idx) => {
          const statusClass = getStatusClass(status);
          const transcript = breakdown.per_test_transcripts?.[idx] || '';
          const truncated = transcript.length > 40 ? transcript.substring(0, 40) + '...' : transcript;
          return `<span class="wsts-test-dot ${statusClass}" data-test-type="${testType}" data-test-idx="${idx}" title="Test ${idx + 1}: ${escapeHtml(truncated)}">${idx + 1}</span>`;
        }).join('');
      } else {
        perTestHtml = `<span class="status-dot ${testStatusClass}" data-test-type="${testType}" title="${escapeHtml(test.name)}: ${escapeHtml(testStatus)}"></span>`;
      }

      return `
        <div class="wsts-row" data-test-type="${testType}">
          <div class="wsts-row-label">${escapeHtml(label)}</div>
          <div class="wsts-row-tests">${perTestHtml}</div>
          ${durationText}
        </div>
      `;
    };

    if (wstsTest || wsConcurrentTest) {
      let rowsHtml = '';
      if (wstsTest) rowsHtml += buildWsTestRow(wstsTest, '10 sequential', 'sequential');
      if (wsConcurrentTest) rowsHtml += buildWsTestRow(wsConcurrentTest, '5 concurrent × 4', 'concurrent');

      wstsSection.innerHTML = `
        <div class="wsts-header">
          <div class="eyebrow">WebSocket Stress Tests</div>
          <h4>Timestamp Transcription</h4>
          <p class="wsts-description">Tests WebSocket streaming with timestamps enabled.</p>
        </div>
        <div class="wsts-rows">${rowsHtml}</div>
      `;

      wstsSection.querySelectorAll('.wsts-test-dot, .status-dot').forEach(el => {
        el.addEventListener('click', () => {
          const testType = el.dataset.testType;
          const targetTest = testType === 'concurrent' ? wsConcurrentTest : wstsTest;
          if (targetTest) {
            state.selectedTest = targetTest;
            const testIdx = el.dataset.testIdx != null ? parseInt(el.dataset.testIdx, 10) : null;
            renderDetails(targetTest, testIdx);
          }
        });
      });
    } else {
      wstsSection.remove();
    }

    // Matrix cell click handlers
    matrixBody.querySelectorAll('.status-dot, .status-na').forEach(el => {
      el.addEventListener('click', () => {
        const testName = el.dataset.test;
        const test = testMap.get(testName);
        if (test) {
          state.selectedTest = test;
          renderDetails(test);
        }
      });
    });
  }

  // ── Details panel ──────────────────────────────────────────────────

  function renderDetails(test, highlightIdx = null) {
    if (!test) {
      detailsPanel.classList.add('hidden');
      return;
    }

    detailsPanel.classList.remove('hidden');
    const statusClass = getStatusClass(test.status);

    let content = `<div class="details-content">${escapeHtml(test.details || 'No details available')}</div>`;

    if (test.transcript) {
      content += `
        <div class="transcript-section">
          <div class="transcript-header">Transcript</div>
          <div class="transcript-content">${escapeHtml(test.transcript)}</div>
        </div>
      `;
    }

    if (test.pii_breakdown) {
      const pii = test.pii_breakdown;
      const items = [
        { key: 'name_redacted', label: 'Name' }, { key: 'account_redacted', label: 'Account#' },
        { key: 'phone_redacted', label: 'Phone' }, { key: 'address_redacted', label: 'Address' },
        { key: 'credit_card_redacted', label: 'CreditCard' }, { key: 'cvv_redacted', label: 'CVV' },
        { key: 'order_redacted', label: 'Order#' }, { key: 'tracking_redacted', label: 'Tracking#' },
        { key: 'dob_redacted', label: 'DOB' }, { key: 'ssn_redacted', label: 'SSN' },
        { key: 'policy_redacted', label: 'Policy#' }, { key: 'license_plate_redacted', label: 'LicPlate' },
        { key: 'email_redacted', label: 'Email' },
      ];
      const rows = items.map((item, idx) => {
        const isLast = idx === items.length - 1;
        const value = Boolean(pii[item.key]);
        const branch = isLast ? '&#9492;&#9472;' : '&#9500;&#9472;';
        return `<div class="pii-item"><span class="pii-branch">${branch}</span><span class="pii-label">${escapeHtml(item.label)}:</span><span class="pii-status ${value ? 'pass' : 'fail'}">${value ? 'PASS' : 'FAIL'}</span></div>`;
      }).join('');
      content += `<div class="pii-tree">${rows}</div>`;
    }

    if (test.load_breakdown) {
      const load = test.load_breakdown;
      const summaryItems = [
        { label: 'Tests Passed', value: load.ok_count, total: load.total_count, isCount: true },
        { label: 'Tests Failed', value: load.fail_count, isFailCount: true },
        { label: 'Short Transcripts', value: load.short_transcript_count, isWarnCount: true },
        { label: 'Empty Transcripts', value: load.empty_transcript_count, isWarnCount: true },
        { label: 'Has Timestamps', value: load.has_timestamps, isBool: true },
      ];
      const summaryRows = summaryItems.map((item, idx) => {
        const isLast = idx === summaryItems.length - 1 && (!load.per_test_statuses || load.per_test_statuses.length === 0);
        const br = isLast ? '&#9492;&#9472;' : '&#9500;&#9472;';
        let itemStatusClass = '', displayValue = '';
        if (item.isCount) { displayValue = `${item.value}/${item.total}`; itemStatusClass = item.value === item.total ? 'pass' : 'fail'; }
        else if (item.isFailCount) { displayValue = String(item.value); itemStatusClass = item.value === 0 ? 'pass' : 'fail'; }
        else if (item.isWarnCount) { displayValue = String(item.value); itemStatusClass = item.value === 0 ? 'pass' : 'warn'; }
        else if (item.isBool) { displayValue = item.value ? 'Yes' : 'No'; itemStatusClass = item.value ? 'pass' : 'fail'; }
        return `<div class="pii-item"><span class="pii-branch">${br}</span><span class="pii-label">${escapeHtml(item.label)}:</span><span class="pii-status ${itemStatusClass}">${escapeHtml(displayValue)}</span></div>`;
      }).join('');
      content += `<div class="pii-tree load-breakdown">${summaryRows}</div>`;

      if (load.per_test_statuses?.length > 0) {
        const perTestRows = load.per_test_statuses.map((status, idx) => {
          const isLast = idx === load.per_test_statuses.length - 1;
          const br = isLast ? '&#9492;&#9472;' : '&#9500;&#9472;';
          const testStatusClass = getStatusClass(status);
          const transcript = load.per_test_transcripts?.[idx] || '(no transcript)';
          const isHighlighted = highlightIdx === idx;
          return `<div class="per-test-item ${isHighlighted ? 'highlighted' : ''}" data-idx="${idx}"><span class="pii-branch">${br}</span><span class="test-number">[${idx + 1}]</span><span class="pii-status ${testStatusClass}">${escapeHtml(status)}</span><span class="test-transcript">${escapeHtml(transcript)}</span></div>`;
        }).join('');
        content += `<div class="per-test-section"><div class="per-test-header">Individual Test Results</div><div class="per-test-list">${perTestRows}</div></div>`;
      }
    }

    let statusLabel, displayStatusClass;
    if (statusClass === 'skip') {
      const parsed = parseTestName(test.name || '');
      const isCbWs = parsed.feature === 'Callback' && parsed.mode === 'WS' && (parsed.lang === 'EN' || parsed.lang === 'ES');
      if (isCbWs) { statusLabel = 'N/A'; displayStatusClass = 'skip'; }
      else { statusLabel = 'FAIL'; displayStatusClass = 'fail'; }
    } else {
      statusLabel = (test.status || 'SKIP').toUpperCase();
      displayStatusClass = statusClass;
    }

    detailsPanel.innerHTML = `
      <div class="details-header" id="details-header">
        <span class="details-title">${escapeHtml(test.name)}</span>
        <span class="details-status ${displayStatusClass}">${escapeHtml(statusLabel)}</span>
      </div>
      ${content}
    `;

    const header = detailsPanel.querySelector('#details-header');
    const contentEl = detailsPanel.querySelector('.details-content');
    header?.addEventListener('click', () => contentEl?.classList.toggle('collapsed'));
  }

  function clearDetails() {
    state.selectedTest = null;
    detailsPanel.classList.add('hidden');
    detailsPanel.innerHTML = '';
  }

  // ── Report loading ─────────────────────────────────────────────────

  async function loadReport(entry) {
    if (!entry || !entry.report_json) {
      setStatus('No report data available', 'warn');
      return;
    }

    try {
      setStatus('Loading report...');
      const reportUrl = toAbsoluteUrl(entry.report_json);

      // Check cache
      let report = state.reports.get(entry.timestamp);
      if (!report) {
        report = await fetchJson(reportUrl);
        state.reports.set(entry.timestamp, report);
      }

      state.currentReport = report;
      state.currentEnv = report.environments?.[0] || null;

      renderEnvTabs(report.environments || []);
      renderMatrix();
      renderSummary();
      clearDetails();
      setStatus('');
      lastUpdated.textContent = `Last updated: ${new Date().toLocaleTimeString()}`;
    } catch (err) {
      console.error('Error loading report:', err);
      setStatus(`Failed to load report: ${err.message}`, 'warn');
    }
  }

  // ── Manifest loading (with eager pre-fetch of recent reports) ──────

  async function loadManifest() {
    try {
      setStatus('Loading manifest...');
      const data = await fetchJson(manifestUrl);
      state.manifest = Array.isArray(data) ? data : [];

      if (!state.manifest.length) {
        setStatus('No feature test runs found', 'warn');
        matrixView.classList.add('hidden');
        summaryBar.classList.add('hidden');
        runHistory.classList.add('hidden');
        return;
      }

      // Pre-fetch the most recent N reports for mini-matrix rendering
      const toFetch = state.manifest.slice(0, MAX_HISTORY_RUNS).filter(e => !state.reports.has(e.timestamp));
      const fetches = toFetch.map(async entry => {
        try {
          const url = toAbsoluteUrl(entry.report_json);
          const report = await fetchJson(url);
          state.reports.set(entry.timestamp, report);
        } catch (_) { /* skip failed fetches */ }
      });
      await Promise.all(fetches);

      renderRunHistory();

      // Load the selected run (default: most recent)
      state.currentRun = state.manifest[state.selectedRunIdx] || state.manifest[0];
      await loadReport(state.currentRun);

      setStatus('');
    } catch (err) {
      console.error('Error loading manifest:', err);
      setStatus(`Failed to load manifest: ${err.message}`, 'warn');
    }
  }

  // ── Event listeners ────────────────────────────────────────────────

  function setupEventListeners() {
    refreshBtn?.addEventListener('click', async () => await loadManifest());

    autoRefreshCheck?.addEventListener('change', () => {
      state.autoRefresh = autoRefreshCheck.checked;
      if (state.autoRefresh) {
        state.refreshInterval = setInterval(async () => await loadManifest(), 30000);
      } else if (state.refreshInterval) {
        clearInterval(state.refreshInterval);
        state.refreshInterval = null;
      }
    });

    showDurationCheck?.addEventListener('change', () => {
      state.showDuration = showDurationCheck.checked;
      renderMatrix();
    });
  }

  async function init() {
    setupEventListeners();
    await loadManifest();
  }

  init();
})();
