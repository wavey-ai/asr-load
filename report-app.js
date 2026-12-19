(() => {
  const config = window.REPORT_CONFIG || {};
  const manifestAttr =
    (document.getElementById('app-root') || document.body).dataset?.manifest;
  const manifestUrl = (() => {
    const raw = config.manifestUrl || manifestAttr || 'reports/manifest.json';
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
          <div class="eyebrow">ASR load</div>
          <h1>Load test reports</h1>
          <p class="lede">Charts and report details render in the browser from JSON stored alongside each run.</p>
        </div>
        <div class="actions">
          <button id="home-button" class="pill" type="button">All runs</button>
          <a id="raw-link" class="pill hidden" target="_blank" rel="noreferrer">Raw JSON</a>
        </div>
      </header>
      <div id="status" class="banner hidden"></div>
      <section id="index-view" class="grid"></section>
      <section id="report-view" class="grid hidden"></section>
    </div>
  `;

  const appRoot = document.getElementById('app-root') || document.body;
  appRoot.innerHTML = template;
  const state = { manifest: [], cache: new Map() };
  const indexView = appRoot.querySelector('#index-view');
  const reportView = appRoot.querySelector('#report-view');
  const statusBar = appRoot.querySelector('#status');
  const rawLink = appRoot.querySelector('#raw-link');
  const homeButton = appRoot.querySelector('#home-button');

  document.title = 'ASR load reports';

  if (homeButton) {
    homeButton.addEventListener('click', async () => {
      const url = new URL(window.location.href);
      url.searchParams.delete('run');
      history.pushState({ view: 'index' }, '', url);
      // Refresh the manifest to get latest runs (bypass cache)
      try {
        setStatus('Refreshing...', 'info');
        const cacheBuster = `?_=${Date.now()}`;
        const data = await fetchJson(manifestUrl + cacheBuster);
        state.manifest = Array.isArray(data) ? data : [];
        setStatus('');
      } catch (err) {
        console.error('Failed to refresh manifest:', err);
        setStatus('');
      }
      showIndex();
    });
  }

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

  function formatLocation(loc) {
    if (!loc) return 'Unknown location';
    const parts = [loc.city, loc.region, loc.country]
      .filter(Boolean)
      .map((p) => p.trim())
      .filter(Boolean);
    return parts.length ? parts.join(', ') : 'Unknown location';
  }

  function coordsFromLocation(loc) {
    if (!loc) return null;
    const lat = Number(loc.latitude);
    const lon = Number(loc.longitude);
    if (!Number.isFinite(lat) || !Number.isFinite(lon)) return null;
    return { lat, lon };
  }

  function toRad(deg) {
    return (deg * Math.PI) / 180;
  }

  function greatCircleKm(a, b) {
    if (!a || !b) return null;
    const r = 6371;
    const dLat = toRad(b.lat - a.lat);
    const dLon = toRad(b.lon - a.lon);
    const lat1 = toRad(a.lat);
    const lat2 = toRad(b.lat);
    const sinLat = Math.sin(dLat / 2);
    const sinLon = Math.sin(dLon / 2);
    const h = sinLat * sinLat + Math.cos(lat1) * Math.cos(lat2) * sinLon * sinLon;
    return 2 * r * Math.asin(Math.min(1, Math.sqrt(h)));
  }

  function initialBearingDeg(a, b) {
    if (!a || !b) return null;
    const lat1 = toRad(a.lat);
    const lat2 = toRad(b.lat);
    const dLon = toRad(b.lon - a.lon);
    const y = Math.sin(dLon) * Math.cos(lat2);
    const x = Math.cos(lat1) * Math.sin(lat2) - Math.sin(lat1) * Math.cos(lat2) * Math.cos(dLon);
    const deg = (Math.atan2(y, x) * 180) / Math.PI;
    const normalized = (deg + 360) % 360;
    return Number.isFinite(normalized) ? normalized : null;
  }

  function formatDistanceKm(km) {
    if (!Number.isFinite(km)) return 'unknown';
    if (km < 100) return `${km.toFixed(1)} km`;
    return `${Math.round(km).toLocaleString('en-US')} km`;
  }

  function formatBearing(deg) {
    if (!Number.isFinite(deg)) return '';
    const dirs = ['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW'];
    const idx = Math.round(deg / 45) % dirs.length;
    return `${dirs[idx]} (${deg.toFixed(0)}°)`;
  }

  function uniqueLabelCores(labels) {
    if (!Array.isArray(labels) || !labels.length) return [];
    const normalize = (label) => {
      if (!label) return '';
      const withoutPort = label.split(':')[0] || label;
      const hostOnly = withoutPort.split('.')[0] || withoutPort;
      return hostOnly;
    };
    const base = labels.map((l) => normalize(l || ''));
    let prefix = base[0];
    for (const l of base.slice(1)) {
      let i = 0;
      while (i < prefix.length && i < l.length && prefix[i] === l[i]) i++;
      prefix = prefix.slice(0, i);
      if (!prefix) break;
    }
    let suffix = base[0];
    for (const l of base.slice(1)) {
      let i = 0;
      while (
        i < suffix.length &&
        i < l.length &&
        suffix[suffix.length - 1 - i] === l[l.length - 1 - i]
      ) {
        i++;
      }
      suffix = i === 0 ? '' : suffix.slice(suffix.length - i);
    }
    return base.map((label, idx) => {
      const start = prefix.length;
      const end = label.length - suffix.length;
      const rawCore = start >= end ? label : label.slice(start, end);
      const core = rawCore.replace(/^[-_.\s]+|[-_.\s]+$/g, '');
      const fallback = label || normalize(labels[idx] || '');
      const candidate = core || fallback;
      if (candidate.length < 3 && fallback) return fallback;
      return candidate || labels[idx] || '';
    });
  }

  function buildLabelMap(labels) {
    const list = (Array.isArray(labels) ? labels : []).map((l) => l || '').filter(Boolean);
    const cores = uniqueLabelCores(list);
    const map = new Map();
    list.forEach((label, idx) => {
      if (!map.has(label)) {
        map.set(label, cores[idx] || label);
      }
    });
    return map;
  }

  function shortLabel(map, label) {
    if (!label) return '';
    return (map && map.get(label)) || label;
  }

  function formatLabelList(labels, labelMap, maxItems, fallback = '') {
    const arr = Array.isArray(labels) ? labels : [];
    const mapped = arr
      .map((l) => shortLabel(labelMap, l || '') || l || '')
      .filter(Boolean);
    const unique = Array.from(new Set(mapped));
    if (!unique.length) return fallback;
    if (typeof maxItems === 'number' && maxItems > 0 && unique.length > maxItems) {
      return `${unique.slice(0, maxItems).join(' • ')} +${unique.length - maxItems}`;
    }
    return unique.join(' • ');
  }

  function niceStep(value) {
    if (!Number.isFinite(value) || value <= 0) return 100;
    const power = Math.pow(10, Math.floor(Math.log10(value)));
    const scaled = value / power;
    const nice = scaled < 1.5 ? 1 : scaled < 3 ? 2 : scaled < 7 ? 5 : 10;
    return nice * power;
  }

  function collectDistances(doc) {
    const origin = coordsFromLocation(doc && doc.location);
    if (!origin) return [];
    const seenLabels = new Set();
    const grouped = new Map();
    const add = (label, loc) => {
      if (!label || seenLabels.has(label)) return;
      const coords = coordsFromLocation(loc);
      if (!coords) return;
      const distanceKm = greatCircleKm(origin, coords);
      if (!Number.isFinite(distanceKm)) return;
      const key = `${coords.lat.toFixed(3)},${coords.lon.toFixed(3)}`;
      const locLabel = formatLocation(loc);
      const locationText = locLabel === 'Unknown location' ? '' : locLabel;
      const bearingDeg = initialBearingDeg(origin, coords);
      const existing = grouped.get(key);
      if (existing) {
        if (!existing.labels.includes(label)) {
          existing.labels.push(label);
        }
        if (!existing.locationText && locationText) {
          existing.locationText = locationText;
        }
      } else {
        grouped.set(key, {
          label,
          labels: [label],
          locationText,
          distanceKm,
          bearingDeg,
        });
      }
      seenLabels.add(label);
    };
    if (doc && doc.host_locations && typeof doc.host_locations === 'object') {
      Object.entries(doc.host_locations).forEach(([label, loc]) => add(label, loc));
    }
    if (Array.isArray(doc?.reports)) {
      doc.reports.forEach((rep) => {
        add(rep.server || '', resolveLocationFor(rep.server, rep, doc));
      });
    }
    return Array.from(grouped.values());
  }

  function resolveRunEntry(runKey) {
    return state.manifest.find(
      (entry) =>
        entry.timestamp === runKey ||
        entry.key === runKey ||
        entry.report_json === runKey
    );
  }

  function formatTargets(targets, labelMap) {
    if (!Array.isArray(targets) || !targets.length) return 'Unknown';
    const map = labelMap || buildLabelMap(targets);
    return targets.map((t) => shortLabel(map, t)).join(', ');
  }

  function formatMs(value) {
    const num = Number(value);
    if (!Number.isFinite(num)) return 'n/a';
    return `${num.toLocaleString('en-US')} ms`;
  }

  function formatSignedMs(value) {
    const num = Number(value);
    if (!Number.isFinite(num)) return 'n/a';
    const rounded = Math.round(num);
    return `${rounded > 0 ? '+' : ''}${rounded.toLocaleString('en-US')} ms`;
  }

  function formatCount(value) {
    const num = Number(value);
    if (!Number.isFinite(num)) return '0';
    return Math.round(num).toLocaleString('en-US');
  }

  function isFiniteMetric(value) {
    return Number.isFinite(Number(value));
  }

  function isNearZeroMs(value) {
    const num = Number(value);
    return Number.isFinite(num) && Math.abs(num) <= 1;
  }

  function buildUsageCheck(label, ok, detail) {
    const item = document.createElement('div');
    item.className = `usage-check ${ok ? 'ok' : 'error'}`;
    item.innerHTML = `
      <div class="usage-check-icon" aria-hidden="true">${ok ? '✓' : '✗'}</div>
      <div class="usage-check-copy">
        <div class="usage-check-title">${escapeHtml(label)}</div>
        <div class="usage-check-detail">${escapeHtml(detail)}</div>
      </div>
    `;
    return item;
  }

  function buildMetricCard(label, value, ok) {
    const item = document.createElement('div');
    item.className = `redis-metric-card ${ok ? 'ok' : 'error'}`;
    item.innerHTML = `
      <div class="redis-metric-card-head">
        <div class="redis-metric-label">${escapeHtml(label)}</div>
        <div class="redis-metric-status" aria-hidden="true">${ok ? '✓' : '✗'}</div>
      </div>
      <div class="redis-metric-value">${escapeHtml(value)}</div>
    `;
    return item;
  }

  function formatMonitorTimestamp(value) {
    const num = Number(value);
    if (!Number.isFinite(num)) return '—';
    const millis = Math.round(num * 1000);
    return `${new Date(millis).toISOString().slice(11, 23)}Z`;
  }

  function buildTargetOutputPanel(rep) {
    const finalLines = Array.isArray(rep?.final_lines) ? rep.final_lines : [];
    if (!finalLines.length) return null;

    const details = document.createElement('details');
    details.className = 'target-output-details';

    const summary = document.createElement('summary');
    summary.textContent = `Target Output (${formatCount(finalLines.length)} lines)`;
    details.appendChild(summary);

    const pre = document.createElement('pre');
    pre.className = 'details';
    pre.textContent = finalLines.join('\n');
    details.appendChild(pre);
    return details;
  }

  function buildUsageReportingPanel(rep) {
    const redis = rep?.redis_usage_summary || null;
    const entries = Array.isArray(rep?.redis_usage_entries) ? rep.redis_usage_entries : [];
    const commandLogSummary = rep?.redis_command_log_summary || null;
    const commandLogs = Array.isArray(rep?.redis_command_logs) ? rep.redis_command_logs : [];
    const postgres = rep?.postgres_usage_summary || null;
    const postgresRows = Array.isArray(rep?.postgres_usage_rows) ? rep.postgres_usage_rows : [];
    const hasRedisData = !!redis || !!commandLogSummary || commandLogs.length > 0 || entries.length > 0;
    const hasPostgresData = !!postgres || postgresRows.length > 0;
    if (!hasRedisData && !hasPostgresData) return null;

    const isWsTarget =
      String(rep?.server || '').startsWith('wss://') ||
      String(rep?.server || '').startsWith('ws://') ||
      Number(redis?.ws_audio_duration_ms) > 0 ||
      Number(redis?.ws_partial_entries) > 0 ||
      Number(redis?.ws_final_entries) > 0 ||
      Number(postgres?.ws_audio_duration_ms) > 0 ||
      Number(postgres?.ws_partial_rows) > 0 ||
      Number(postgres?.ws_final_rows) > 0;
    const commandsCaptured = Number(commandLogSummary?.commands_captured ?? commandLogs.length);

    const section = document.createElement('section');
    section.className = 'usage-reporting-panel';

    const header = document.createElement('div');
    header.className = 'usage-reporting-header';
    header.innerHTML = `
      <div>
        <div class="eyebrow">Usage</div>
        <h4>Usage Reporting</h4>
      </div>
    `;
    section.appendChild(header);

    if (hasRedisData) {
      const redisBlock = document.createElement('div');
      redisBlock.className = 'usage-source-block';

      const redisTitle = document.createElement('h5');
      redisTitle.className = 'usage-source-title';
      redisTitle.textContent = 'Redis Capture';
      redisBlock.appendChild(redisTitle);

      const meta = document.createElement('p');
      meta.className = 'meta';
      if (redis) {
        meta.textContent =
          `Source: ${redis.redis_url_display || 'n/a'} • stream=${redis.stream || 'usage:stream'} • org=${redis.org_filter || '<any>'}`;
      } else if (commandLogSummary?.cli) {
        meta.textContent = `Source: Redis command monitor via ${commandLogSummary.cli}`;
      } else {
        meta.textContent = 'Source: Redis command monitor only';
      }
      redisBlock.appendChild(meta);

      const checks = [];
      checks.push({
        label: 'Redis commands observed',
        ok: commandsCaptured > 0,
        detail: commandLogSummary?.error
          ? `monitor error: ${commandLogSummary.error}`
          : `${formatCount(commandsCaptured)} command(s) captured`,
      });
      checks.push({
        label: 'Redis stream captured',
        ok: !!redis && Number(redis.entries_captured) > 0,
        detail: redis
          ? `${formatCount(redis.entries_captured)} entries across ${formatCount(redis.unique_request_ids)} request(s)`
          : 'usage stream summary missing',
      });
      checks.push({
        label: 'Redis total recorded',
        ok: !!redis && Number(redis.total_audio_duration_ms) > 0,
        detail: redis
          ? `${formatMs(redis.total_audio_duration_ms)} total audio`
          : 'total audio metric missing',
      });
      if (isWsTarget) {
        checks.push({
          label: 'WS final usage emitted',
          ok: !!redis && Number(redis.ws_final_entries) > 0,
          detail: redis
            ? `${formatCount(redis.ws_partial_entries)} partials and ${formatCount(redis.ws_final_entries)} finals`
            : 'WS usage summary missing',
        });
      }

      const passCount = checks.filter((check) => check.ok).length;
      const failCount = checks.length - passCount;
      const overallPass = checks.length > 0 && failCount === 0;

      const overall = document.createElement('div');
      overall.className = `usage-overall ${overallPass ? 'ok' : 'error'}`;
      overall.innerHTML = `
        <span class="usage-overall-icon" aria-hidden="true">${overallPass ? '✓' : '✗'}</span>
        <span class="usage-overall-label">Overall ${overallPass ? 'PASS' : 'FAIL'}</span>
        <span class="usage-overall-detail">${escapeHtml(formatCount(passCount))} passing • ${escapeHtml(formatCount(failCount))} failing</span>
      `;
      redisBlock.appendChild(overall);

      const checkGrid = document.createElement('div');
      checkGrid.className = 'usage-check-grid';
      checks.forEach((check) => {
        checkGrid.appendChild(buildUsageCheck(check.label, check.ok, check.detail));
      });
      redisBlock.appendChild(checkGrid);

      const grid = document.createElement('div');
      grid.className = 'redis-metric-grid';
      const metrics = [
        {
          label: 'Redis total',
          value: formatMs(redis?.total_audio_duration_ms),
          ok: !!redis && Number(redis.total_audio_duration_ms) > 0,
        },
        {
          label: 'Redis HTTP',
          value: formatMs(redis?.http_audio_duration_ms),
          ok: !!redis && isFiniteMetric(redis?.http_audio_duration_ms),
        },
        {
          label: 'Redis WS',
          value: formatMs(redis?.ws_audio_duration_ms),
          ok: !!redis && isFiniteMetric(redis?.ws_audio_duration_ms),
        },
        {
          label: 'Redis entries',
          value: formatCount(redis?.entries_captured),
          ok: !!redis && Number(redis?.entries_captured) > 0,
        },
        {
          label: 'Unique requests',
          value: formatCount(redis?.unique_request_ids),
          ok: !!redis && Number(redis?.unique_request_ids) > 0,
        },
        {
          label: 'WS partials',
          value: formatCount(redis?.ws_partial_entries),
          ok: !!redis && isFiniteMetric(redis?.ws_partial_entries),
        },
        {
          label: 'WS finals',
          value: formatCount(redis?.ws_final_entries),
          ok: isWsTarget
            ? !!redis && Number(redis?.ws_final_entries) > 0
            : !!redis && isFiniteMetric(redis?.ws_final_entries),
        },
      ];
      metrics.forEach((metric) => {
        grid.appendChild(buildMetricCard(metric.label, metric.value, metric.ok));
      });
      redisBlock.appendChild(grid);

      if (redis && redis.entries_truncated) {
        const trunc = document.createElement('p');
        trunc.className = 'note';
        trunc.textContent = `Embedded ${formatCount(redis.entries_embedded)} of ${formatCount(redis.entries_captured)} captured Redis entries.`;
        redisBlock.appendChild(trunc);
      }

      if (commandLogSummary || commandLogs.length) {
        const logDetails = document.createElement('details');
        logDetails.className = 'usage-raw-details';

        const logSummary = document.createElement('summary');
        const embeddedCount = commandLogSummary?.commands_embedded ?? commandLogs.length;
        const capturedCount = commandLogSummary?.commands_captured ?? commandLogs.length;
        logSummary.textContent = `Redis Command Log (${formatCount(embeddedCount)} of ${formatCount(capturedCount)})`;
        logDetails.appendChild(logSummary);

        const logContent = document.createElement('div');
        logContent.className = 'usage-raw-content';

        if (commandLogSummary?.error) {
          const err = document.createElement('p');
          err.className = 'note';
          err.textContent = `Command log capture failed: ${commandLogSummary.error}`;
          logContent.appendChild(err);
        } else if (!commandLogs.length) {
          const empty = document.createElement('p');
          empty.className = 'note';
          empty.textContent = 'No Redis commands were captured during this target window.';
          logContent.appendChild(empty);
        } else {
          const tableWrap = document.createElement('div');
          tableWrap.className = 'redis-entry-table redis-command-log-table';
          let html = '<table><thead><tr><th>Time</th><th>Cmd</th><th>Raw</th></tr></thead><tbody>';
          commandLogs.forEach((entry) => {
            html += '<tr>';
            html += `<td class="mono">${escapeHtml(formatMonitorTimestamp(entry.timestamp_s))}</td>`;
            html += `<td class="mono">${escapeHtml(entry.command || '—')}</td>`;
            html += `<td class="mono redis-command-raw">${escapeHtml(entry.raw_line || '')}</td>`;
            html += '</tr>';
          });
          html += '</tbody></table>';
          tableWrap.innerHTML = html;
          logContent.appendChild(tableWrap);
        }

        if (commandLogSummary?.commands_truncated) {
          const trunc = document.createElement('p');
          trunc.className = 'note';
          trunc.textContent = `Embedded ${formatCount(commandLogSummary.commands_embedded)} of ${formatCount(commandLogSummary.commands_captured)} command lines.`;
          logContent.appendChild(trunc);
        }

        logDetails.appendChild(logContent);
        redisBlock.appendChild(logDetails);
      }

      if (entries.length) {
        const entryDetails = document.createElement('details');
        entryDetails.className = 'usage-raw-details';

        const entrySummary = document.createElement('summary');
        entrySummary.textContent = `Redis Stream Entries (${formatCount(entries.length)})`;
        entryDetails.appendChild(entrySummary);

        const entryContent = document.createElement('div');
        entryContent.className = 'usage-raw-content';

        const tableWrap = document.createElement('div');
        tableWrap.className = 'redis-entry-table';
        let html = '<table><thead><tr><th>ID</th><th>Request</th><th>WS</th><th>Type</th><th>Seq</th><th>Audio</th><th>Window</th><th>Status</th><th>Flush</th></tr></thead><tbody>';
        entries.forEach((entry) => {
          const windowText =
            Number.isFinite(Number(entry.window_start_ms)) && Number.isFinite(Number(entry.window_end_ms))
              ? `${entry.window_start_ms}-${entry.window_end_ms}`
              : '—';
          html += '<tr>';
          html += `<td class="mono">${escapeHtml(entry.id || '')}</td>`;
          html += `<td class="mono">${escapeHtml(entry.request_id || '')}</td>`;
          html += `<td>${entry.is_websocket ? 'yes' : 'no'}</td>`;
          html += `<td>${escapeHtml(entry.event_type || '—')}</td>`;
          html += `<td>${escapeHtml(entry.sequence != null ? String(entry.sequence) : '—')}</td>`;
          html += `<td>${escapeHtml(entry.audio_duration_ms != null ? `${entry.audio_duration_ms} ms` : '—')}</td>`;
          html += `<td class="mono">${escapeHtml(windowText)}</td>`;
          html += `<td>${escapeHtml(entry.status || '—')}</td>`;
          html += `<td>${escapeHtml(entry.flush_reason || '—')}</td>`;
          html += '</tr>';
        });
        html += '</tbody></table>';
        tableWrap.innerHTML = html;
        entryContent.appendChild(tableWrap);
        entryDetails.appendChild(entryContent);
        redisBlock.appendChild(entryDetails);
      }

      section.appendChild(redisBlock);
    }

    if (hasPostgresData) {
      const pgBlock = document.createElement('div');
      pgBlock.className = 'usage-source-block';

      const pgTitle = document.createElement('h5');
      pgTitle.className = 'usage-source-title';
      pgTitle.textContent = 'Postgres Capture';
      pgBlock.appendChild(pgTitle);

      const meta = document.createElement('p');
      meta.className = 'meta';
      meta.textContent =
        `Source: ${postgres?.postgres_url_display || 'n/a'} • table=${postgres?.table || 'stt_request_metrics'} • org=${postgres?.org_filter || '<any>'}`;
      pgBlock.appendChild(meta);

      const checks = [];
      checks.push({
        label: 'Postgres rows captured',
        ok: !!postgres && Number(postgres.rows_captured) > 0,
        detail: postgres
          ? `${formatCount(postgres.rows_captured)} rows across ${formatCount(postgres.unique_request_ids)} request(s)`
          : 'usage row summary missing',
      });
      checks.push({
        label: 'Postgres total recorded',
        ok: !!postgres && Number(postgres.total_audio_duration_ms) > 0,
        detail: postgres
          ? `${formatMs(postgres.total_audio_duration_ms)} total audio`
          : 'total audio metric missing',
      });
      if (isWsTarget) {
        checks.push({
          label: 'WS final usage persisted',
          ok: !!postgres && Number(postgres.ws_final_rows) > 0,
          detail: postgres
            ? `${formatCount(postgres.ws_partial_rows)} partials and ${formatCount(postgres.ws_final_rows)} finals`
            : 'WS usage summary missing',
        });
      }

      const passCount = checks.filter((check) => check.ok).length;
      const failCount = checks.length - passCount;
      const overallPass = checks.length > 0 && failCount === 0;

      const overall = document.createElement('div');
      overall.className = `usage-overall ${overallPass ? 'ok' : 'error'}`;
      overall.innerHTML = `
        <span class="usage-overall-icon" aria-hidden="true">${overallPass ? '✓' : '✗'}</span>
        <span class="usage-overall-label">Overall ${overallPass ? 'PASS' : 'FAIL'}</span>
        <span class="usage-overall-detail">${escapeHtml(formatCount(passCount))} passing • ${escapeHtml(formatCount(failCount))} failing</span>
      `;
      pgBlock.appendChild(overall);

      const checkGrid = document.createElement('div');
      checkGrid.className = 'usage-check-grid';
      checks.forEach((check) => {
        checkGrid.appendChild(buildUsageCheck(check.label, check.ok, check.detail));
      });
      pgBlock.appendChild(checkGrid);

      const grid = document.createElement('div');
      grid.className = 'redis-metric-grid';
      const metrics = [
        {
          label: 'Postgres total',
          value: formatMs(postgres?.total_audio_duration_ms),
          ok: !!postgres && Number(postgres?.total_audio_duration_ms) > 0,
        },
        {
          label: 'Postgres HTTP',
          value: formatMs(postgres?.http_audio_duration_ms),
          ok: !!postgres && isFiniteMetric(postgres?.http_audio_duration_ms),
        },
        {
          label: 'Postgres WS',
          value: formatMs(postgres?.ws_audio_duration_ms),
          ok: !!postgres && isFiniteMetric(postgres?.ws_audio_duration_ms),
        },
        {
          label: 'Postgres rows',
          value: formatCount(postgres?.rows_captured),
          ok: !!postgres && Number(postgres?.rows_captured) > 0,
        },
        {
          label: 'Unique requests',
          value: formatCount(postgres?.unique_request_ids),
          ok: !!postgres && Number(postgres?.unique_request_ids) > 0,
        },
        {
          label: 'WS partials',
          value: formatCount(postgres?.ws_partial_rows),
          ok: !!postgres && isFiniteMetric(postgres?.ws_partial_rows),
        },
        {
          label: 'WS finals',
          value: formatCount(postgres?.ws_final_rows),
          ok: isWsTarget
            ? !!postgres && Number(postgres?.ws_final_rows) > 0
            : !!postgres && isFiniteMetric(postgres?.ws_final_rows),
        },
      ];
      metrics.forEach((metric) => {
        grid.appendChild(buildMetricCard(metric.label, metric.value, metric.ok));
      });
      pgBlock.appendChild(grid);

      if (postgres?.rows_truncated) {
        const trunc = document.createElement('p');
        trunc.className = 'note';
        trunc.textContent = `Embedded ${formatCount(postgres.rows_embedded)} of ${formatCount(postgres.rows_captured)} captured Postgres rows.`;
        pgBlock.appendChild(trunc);
      }

      if (postgresRows.length) {
        const rowDetails = document.createElement('details');
        rowDetails.className = 'usage-raw-details';

        const rowSummary = document.createElement('summary');
        rowSummary.textContent = `Postgres Usage Rows (${formatCount(postgresRows.length)})`;
        rowDetails.appendChild(rowSummary);

        const rowContent = document.createElement('div');
        rowContent.className = 'usage-raw-content';

        const tableWrap = document.createElement('div');
        tableWrap.className = 'redis-entry-table';
        let html = '<table><thead><tr><th>Time</th><th>Row</th><th>Request</th><th>WS</th><th>Audio</th><th>Req Dur</th><th>HTTP</th><th>Endpoint</th><th>Error</th></tr></thead><tbody>';
        postgresRows.forEach((row) => {
          html += '<tr>';
          html += `<td class="mono">${escapeHtml(formatMonitorTimestamp(row.request_timestamp_s))}</td>`;
          html += `<td class="mono">${escapeHtml(row.id != null ? String(row.id) : '')}</td>`;
          html += `<td class="mono">${escapeHtml(row.request_id || '')}</td>`;
          html += `<td>${row.is_websocket ? 'yes' : 'no'}</td>`;
          html += `<td>${escapeHtml(row.audio_duration_ms != null ? `${row.audio_duration_ms} ms` : '—')}</td>`;
          html += `<td>${escapeHtml(row.request_duration_ms != null ? `${row.request_duration_ms} ms` : '—')}</td>`;
          html += `<td>${escapeHtml(row.http_response_code != null ? String(row.http_response_code) : '—')}</td>`;
          html += `<td class="mono">${escapeHtml(row.api_endpoint || row.endpoint_url || '—')}</td>`;
          html += `<td>${escapeHtml(row.error_message || '—')}</td>`;
          html += '</tr>';
        });
        html += '</tbody></table>';
        tableWrap.innerHTML = html;
        rowContent.appendChild(tableWrap);
        rowDetails.appendChild(rowContent);
        pgBlock.appendChild(rowDetails);
      }

      section.appendChild(pgBlock);
    }

    return section;
  }

  async function fetchJson(url) {
    const resp = await fetch(url, { cache: 'no-store' });
    if (!resp.ok) {
      throw new Error(`HTTP ${resp.status}`);
    }
    return await resp.json();
  }

  function renderIndex(list) {
    if (!indexView) return;
    indexView.innerHTML = '';
    reportView?.classList.add('hidden');
    indexView.classList.remove('hidden');
    rawLink?.classList.add('hidden');
    if (!list.length) {
      const empty = document.createElement('div');
      empty.className = 'empty';
      empty.textContent = 'No reports uploaded yet.';
      indexView.appendChild(empty);
      return;
    }

    const preferredTestingLocation = 'miami, florida, us';

    // Extract unique testing machines from manifest entries
    const testingMachineData = [];
    const seenMachines = new Set();
    list.forEach((entry) => {
      const location = entry.location || 'unknown';
      const ip = entry.ip || '';
      // Use IP as unique key if available, otherwise location string
      const key = ip || location;
      if (seenMachines.has(key)) return;
      seenMachines.add(key);
      testingMachineData.push({
        key,
        location,
        ip,
        displayLabel: ip ? `${location} (${ip})` : location,
      });
    });

    const preferredMachineKeys = testingMachineData
      .filter((machine) => String(machine.location || '').toLowerCase() === preferredTestingLocation)
      .map((machine) => machine.key);

    // State for selected machines (prefer Miami, otherwise fall back to all)
    const selectedMachines = preferredMachineKeys.length
      ? new Set(preferredMachineKeys)
      : new Set(testingMachineData.map((machine) => machine.key));

    let applyFilter = null;

    // Create testing machine filter UI if multiple machines
    if (testingMachineData.length > 1) {
      const filterContainer = document.createElement('div');
      filterContainer.className = 'host-filter-container';

      const filterHeader = document.createElement('div');
      filterHeader.className = 'host-filter-header';
      filterHeader.innerHTML = '<span class="filter-label">Filter by Testing Machine:</span>';

      const selectAllBtn = document.createElement('button');
      selectAllBtn.className = 'filter-btn';
      selectAllBtn.textContent = 'Select All';
      selectAllBtn.addEventListener('click', () => {
        testingMachineData.forEach(m => selectedMachines.add(m.key));
        updateCheckboxes();
        applyFilter();
      });

      const selectNoneBtn = document.createElement('button');
      selectNoneBtn.className = 'filter-btn';
      selectNoneBtn.textContent = 'Select None';
      selectNoneBtn.addEventListener('click', () => {
        selectedMachines.clear();
        updateCheckboxes();
        applyFilter();
      });

      filterHeader.appendChild(selectAllBtn);
      filterHeader.appendChild(selectNoneBtn);
      filterContainer.appendChild(filterHeader);

      const checklistContainer = document.createElement('div');
      checklistContainer.className = 'host-checklist';

      testingMachineData.forEach(machine => {
        const label = document.createElement('label');
        label.className = 'host-checkbox-label';

        const checkbox = document.createElement('input');
        checkbox.type = 'checkbox';
        checkbox.checked = selectedMachines.has(machine.key);
        checkbox.dataset.machineKey = machine.key;
        checkbox.addEventListener('change', () => {
          if (checkbox.checked) {
            selectedMachines.add(machine.key);
          } else {
            selectedMachines.delete(machine.key);
          }
          applyFilter();
        });

        const textSpan = document.createElement('span');
        textSpan.className = 'host-label-text';
        textSpan.textContent = machine.displayLabel;

        label.appendChild(checkbox);
        label.appendChild(textSpan);
        checklistContainer.appendChild(label);
      });

      filterContainer.appendChild(checklistContainer);

      // Filter note (shows when filtering is active)
      const filterNote = document.createElement('div');
      filterNote.className = 'filter-active-note hidden';
      filterContainer.appendChild(filterNote);

      indexView.appendChild(filterContainer);

      function updateCheckboxes() {
        checklistContainer.querySelectorAll('input[type="checkbox"]').forEach(cb => {
          cb.checked = selectedMachines.has(cb.dataset.machineKey);
        });
      }

      applyFilter = function applyTestingMachineFilter() {
        indexView.querySelectorAll('.card[data-machine-key]').forEach(card => {
          const key = card.dataset.machineKey;
          card.style.display = selectedMachines.has(key) ? '' : 'none';
        });

        if (selectedMachines.size < testingMachineData.length) {
          filterNote.textContent = `Showing ${selectedMachines.size} of ${testingMachineData.length} testing machines`;
          filterNote.classList.remove('hidden');
        } else {
          filterNote.classList.add('hidden');
        }
      };
    }

    list.forEach((entry) => {
      const card = document.createElement('article');
      card.className = 'card';
      // Add data attribute for filtering by testing machine
      const machineKey = entry.ip || entry.location || 'unknown';
      card.dataset.machineKey = machineKey;

      const header = document.createElement('div');
      header.className = 'card-header';
      const left = document.createElement('div');
      const eyebrow = document.createElement('div');
      eyebrow.className = 'eyebrow';
      eyebrow.textContent = 'Run';
      const h3 = document.createElement('h3');
      h3.textContent = entry.timestamp || entry.key || 'unknown';
      left.appendChild(eyebrow);
      left.appendChild(h3);
      header.appendChild(left);
      const actions = document.createElement('div');
      actions.className = 'actions';
      const openable = entry.report_json || (entry.key && entry.key.endsWith('.json'));
      if (openable) {
        const btn = document.createElement('button');
        btn.className = 'pill';
        btn.type = 'button';
        btn.textContent = 'Open';
        btn.addEventListener('click', () => openRun(entry.timestamp || entry.key));
        actions.appendChild(btn);
      }
      if (entry.key && entry.key.endsWith('.html')) {
        const link = document.createElement('a');
        link.className = 'pill ghost';
        link.href = toAbsoluteUrl(entry.key);
        link.target = '_blank';
        link.rel = 'noreferrer';
        link.textContent = 'Legacy HTML';
        actions.appendChild(link);
      }
      header.appendChild(actions);
      card.appendChild(header);

      const metaLoc = document.createElement('p');
      metaLoc.className = 'meta';
      metaLoc.textContent = `Testing host: ${entry.location || 'unknown'}${entry.ip ? ` (${entry.ip})` : ''}`;
      const metaTargets = document.createElement('p');
      metaTargets.className = 'meta';
      metaTargets.textContent = `Targets: ${formatTargets(entry.targets)}`;
      const metaCmd = document.createElement('p');
      metaCmd.className = 'meta mono';
      metaCmd.innerHTML = `Command: <code>${escapeHtml(entry.command || '')}</code>`;
      card.appendChild(metaLoc);
      card.appendChild(metaTargets);
      card.appendChild(metaCmd);

      indexView.appendChild(card);
    });

    if (typeof applyFilter === 'function') {
      applyFilter();
    }
  }

  function renderBarChart(data, opts) {
    let items = (data || [])
      .map((d) => ({
        label: d.label,
        value: opts.value(d),
        best: opts.best ? opts.best(d) : undefined,
        worst: opts.worst ? opts.worst(d) : undefined,
        hint: opts.hint ? opts.hint(d) : '',
        location: opts.location ? opts.location(d) : '',
      }))
      .filter((d) => Number.isFinite(d.value));
    if (!items.length) return '';
    const hasSignal = items.some((i) => i.value > 0);
    if (!hasSignal) return '';
    items.sort((a, b) => a.value - b.value);
    const rawLabels = items.map((i) => shortLabel(opts.labelMap, i.label));
    const shortLabels = uniqueLabelCores(rawLabels);
    items = items.map((item, idx) => ({
      ...item,
      displayLabel: shortLabels[idx] || rawLabels[idx] || item.label,
    }));
    const width = 1200;
    const pad = { left: 230, right: 200, top: 40, bottom: 32 };
    const rowHeight = 54;
    const height = pad.top + pad.bottom + items.length * rowHeight;
    const barW = width - pad.left - pad.right;
    const maxVal = Math.max(
      ...items.map((i) => {
        const best = Number.isFinite(i.best) ? i.best : 0;
        const worst = Number.isFinite(i.worst) ? i.worst : 0;
        return Math.max(i.value, best, worst);
      }),
      1
    );
    const mapX = (v) => pad.left + (v / maxVal) * barW;
    const labelX = pad.left - 24;
    let svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${height}">`;
    svg += '<defs><linearGradient id="bar" x1="0" y1="0" x2="1" y2="0"><stop offset="0%" stop-color="#22d3ee"/><stop offset="100%" stop-color="#0ea5e9"/></linearGradient></defs>';
    svg += '<rect x="0" y="0" width="100%" height="100%" fill="#0b1220"/>';
    svg += `<text x="${pad.left}" y="${pad.top - 12}" fill="#e5e7eb" font-family="Inter, system-ui" font-size="16" font-weight="700">${escapeHtml(opts.title)}</text>`;
    items.forEach((item, idx) => {
      const baseY = pad.top + idx * rowHeight;
      const barY = baseY + 22;
      const labelY = baseY + 16;
      const locY = baseY + 32;
      const hintY = baseY + rowHeight - 6;
      const barEnd = mapX(item.value);
      const barWidth = Math.max(6, barEnd - pad.left);
      svg += `<text x="${labelX}" y="${labelY}" text-anchor="end" fill="#e5e7eb" font-family="Inter, system-ui" font-size="13" font-weight="600">${escapeHtml(item.displayLabel)}</text>`;
      if (item.location) {
        svg += `<text x="${labelX}" y="${locY}" text-anchor="end" fill="#94a3b8" font-family="Inter, system-ui" font-size="11">${escapeHtml(item.location)}</text>`;
      }
      svg += `<rect x="${pad.left}" y="${barY - 10}" width="${barWidth.toFixed(2)}" height="18" rx="5" fill="url(#bar)" opacity="0.85"/>`;
      const marker = (val, color) => {
        if (!Number.isFinite(val)) return '';
        const x = mapX(val);
        return `<rect x="${(x - 3).toFixed(2)}" y="${(barY - 8).toFixed(2)}" width="6" height="26" rx="3" fill="${color}" opacity="0.95"/>`;
      };
      svg += marker(item.best, '#22c55e');
      svg += marker(item.worst, '#ef4444');
      const valueText = escapeHtml(opts.format(item.value));
      const valueX = barEnd + 18;
      const valueW = Math.max(64, valueText.length * 7 + 16);
      const rectX = valueX - 6;
      const rectY = barY - 12;
      svg += `<rect x="${rectX.toFixed(2)}" y="${rectY.toFixed(2)}" width="${valueW.toFixed(2)}" height="24" rx="7" fill="#0f172a" stroke="#1f2937" opacity="0.95"/>`;
      svg += `<text x="${(rectX + valueW / 2).toFixed(2)}" y="${(barY + 5).toFixed(2)}" text-anchor="middle" fill="#e2e8f0" font-family="Inter, system-ui" font-size="12" font-weight="700">${valueText}</text>`;
      if (item.hint) {
        svg += `<text x="${pad.left}" y="${hintY}" fill="#94a3b8" font-family="Inter, system-ui" font-size="11">${escapeHtml(item.hint)}</text>`;
      }
    });
    svg += '</svg>';
    return svg;
  }

  function renderThroughputLineChart(timeline, opts = {}) {
    const points = Array.isArray(timeline?.points)
      ? timeline.points
          .map((p) => ({
            sec: Number(p.second ?? p.sec ?? 0),
            rolling: Number(p.rolling_audio_s ?? p.audio_s ?? 0),
            raw: Number(p.audio_s ?? 0),
          }))
          .filter((p) => Number.isFinite(p.sec) && Number.isFinite(p.rolling))
      : [];
    if (!points.length) return '';
    points.sort((a, b) => a.sec - b.sec);
    const minX = points[0].sec;
    const maxX = points[points.length - 1].sec;
    const values = points.map((p) => p.rolling);
    const yMaxRaw = Math.max(...values, 0);
    const yMax = yMaxRaw > 0 ? yMaxRaw * 1.08 : 1;
    const width = 1200;
    const height = 320;
    const pad = { left: 80, right: 26, top: 34, bottom: 44 };
    const plotW = width - pad.left - pad.right;
    const plotH = height - pad.top - pad.bottom;
    const xRange = Math.max(1, maxX - minX);
    const safeStep = (value, minVal) => {
      const step = niceStep(value);
      if (!Number.isFinite(step) || step <= 0) return minVal;
      return Math.max(minVal, step);
    };
    const xStep = safeStep(xRange / 6, Math.max(1, Math.ceil(xRange / 6)));
    const yStep = safeStep(yMax / 4, yMax / 4 || 0.25);
    const mapX = (v) =>
      pad.left + (maxX > minX ? ((v - minX) / xRange) * plotW : plotW / 2);
    const mapY = (v) => pad.top + plotH - (v / yMax) * plotH;
    const xTicks = [];
    for (let t = Math.ceil(minX / xStep) * xStep; t <= maxX + 0.001; t += xStep) {
      xTicks.push(t);
      if (xTicks.length > 24) break;
    }
    const yTicks = [];
    for (let t = 0; t <= yMax + 0.001; t += yStep) {
      yTicks.push(t);
      if (yTicks.length > 24) break;
    }
    const pathD = points
      .map((p, idx) => `${idx === 0 ? 'M' : 'L'}${mapX(p.sec).toFixed(2)},${mapY(p.rolling).toFixed(2)}`)
      .join(' ');
    const baseY = pad.top + plotH;
    const areaPath =
      `M${mapX(points[0].sec).toFixed(2)},${baseY.toFixed(2)} ` +
      points
        .map((p) => `L${mapX(p.sec).toFixed(2)},${mapY(p.rolling).toFixed(2)}`)
        .join(' ') +
      ` L${mapX(points[points.length - 1].sec).toFixed(2)},${baseY.toFixed(2)} Z`;
    const label = opts.label || timeline?.label || 'target';
    const windowLabel = timeline?.window_s ? `${timeline.window_s}s` : '10s';
    const avgVal = values.reduce((acc, v) => acc + v, 0) / values.length;
    const peakVal = Math.max(...values);
    const last = points[points.length - 1];
    let svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${height}" preserveAspectRatio="xMidYMid meet">`;
    svg += '<defs>';
    svg += '<linearGradient id="tl-line" x1="0" y1="0" x2="1" y2="0"><stop offset="0%" stop-color="#22d3ee"/><stop offset="100%" stop-color="#0ea5e9"/></linearGradient>';
    svg += '<linearGradient id="tl-area" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="rgba(34,211,238,0.38)"/><stop offset="100%" stop-color="rgba(37,99,235,0.08)"/></linearGradient>';
    svg += '</defs>';
    svg += '<rect x="0" y="0" width="100%" height="100%" fill="#0b1220"/>';
    yTicks.forEach((val) => {
      const y = mapY(val);
      svg += `<line x1="${pad.left}" y1="${y.toFixed(2)}" x2="${(width - pad.right).toFixed(2)}" y2="${y.toFixed(2)}" stroke="#111827" stroke-width="1" opacity="0.9"/>`;
      svg += `<text x="${pad.left - 10}" y="${(y + 4).toFixed(2)}" text-anchor="end" fill="#64748b" font-family="Inter, system-ui" font-size="11">${val >= 10 ? val.toFixed(0) : val >= 1 ? val.toFixed(1) : val.toFixed(2)}</text>`;
    });
    xTicks.forEach((val) => {
      const x = mapX(val);
      svg += `<line x1="${x.toFixed(2)}" y1="${pad.top.toFixed(2)}" x2="${x.toFixed(2)}" y2="${(height - pad.bottom).toFixed(2)}" stroke="#0f172a" stroke-width="1" opacity="0.9"/>`;
      svg += `<text x="${x.toFixed(2)}" y="${(height - pad.bottom + 20).toFixed(2)}" text-anchor="middle" fill="#64748b" font-family="Inter, system-ui" font-size="11">${val.toFixed(0)}</text>`;
    });
    svg += `<text x="${pad.left}" y="${pad.top - 10}" fill="#e5e7eb" font-family="Inter, system-ui" font-size="15" font-weight="700">Audio throughput over time (${windowLabel} rolling mean)</text>`;
    svg += `<text x="${width - pad.right}" y="${pad.top - 10}" text-anchor="end" fill="#94a3b8" font-family="Inter, system-ui" font-size="12">${escapeHtml(label)} • avg ${avgVal.toFixed(2)} • peak ${peakVal.toFixed(2)} RTFx</text>`;
    svg += `<path d="${areaPath}" fill="url(#tl-area)" opacity="0.9"/>`;
    svg += `<path d="${pathD}" fill="none" stroke="url(#tl-line)" stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round"/>`;
    svg += `<circle cx="${mapX(last.sec).toFixed(2)}" cy="${mapY(last.rolling).toFixed(2)}" r="4.5" fill="#22d3ee" stroke="#0ea5e9" stroke-width="1.2"/>`;
    svg += `<text x="${(mapX(last.sec) + 8).toFixed(2)}" y="${(mapY(last.rolling) - 8).toFixed(2)}" fill="#e5e7eb" font-family="Inter, system-ui" font-size="11">last ${last.rolling.toFixed(2)}</text>`;
    svg += `<text x="${pad.left}" y="${height - 10}" fill="#64748b" font-family="Inter, system-ui" font-size="11">Seconds since start</text>`;
    svg += `<text x="${width - pad.right}" y="${height - 10}" text-anchor="end" fill="#64748b" font-family="Inter, system-ui" font-size="11">RTFx</text>`;
    svg += '</svg>';
    return svg;
  }

  function measureSpiderViewport() {
    const container =
      (reportView && !reportView.classList.contains('hidden') && reportView) || appRoot;
    const bounds = container?.getBoundingClientRect();
    const measured = bounds?.width || window.innerWidth || 760;
    const width = Math.min(1200, Math.max(640, Math.round(measured - 24)));
    const height = Math.max(560, Math.round(width * 0.9));
    return { width, height };
  }

  function renderDistanceSpider(originLoc, points, labelMap) {
    if (!originLoc || !Array.isArray(points) || !points.length) return '';
    const originLabel = formatLocation(originLoc);
    const { width, height } = measureSpiderViewport();
    const cx = width / 2;
    const cy = height / 2;
    const labelBand = Math.max(110, Math.min(220, Math.round(width * 0.12)));
    const radius = Math.max(140, Math.min(width, height) / 2 - labelBand);
    const maxKm = Math.max(...points.map((p) => p.distanceKm), 1);
    const step = niceStep(maxKm / 4);
    const rings = [];
    for (let d = step; d < maxKm; d += step) {
      rings.push(d);
    }
    rings.push(maxKm);
    const labelPad = Math.max(28, Math.round(radius * 0.14));
    const mapped = points
      .slice()
      .sort((a, b) => {
        const aBearing = Number.isFinite(a.bearingDeg) ? a.bearingDeg : Number.POSITIVE_INFINITY;
        const bBearing = Number.isFinite(b.bearingDeg) ? b.bearingDeg : Number.POSITIVE_INFINITY;
        if (Number.isFinite(aBearing) && Number.isFinite(bBearing)) {
          return aBearing - bBearing;
        }
        if (Number.isFinite(aBearing)) return -1;
        if (Number.isFinite(bBearing)) return 1;
        return (a.label || '').localeCompare(b.label || '');
      })
      .map((p, idx, arr) => {
        const angleDeg = Number.isFinite(p.bearingDeg)
          ? p.bearingDeg
          : (idx / Math.max(1, arr.length)) * 360;
        const theta = toRad(angleDeg);
        const r = (p.distanceKm / maxKm) * radius;
        const x = cx + Math.sin(theta) * r;
        const y = cy - Math.cos(theta) * r;
        const lx = cx + Math.sin(theta) * (r + labelPad);
        const ly = cy - Math.cos(theta) * (r + labelPad);
        const anchor = Math.sin(theta) >= 0 ? 'start' : 'end';
        const labelList = Array.isArray(p.labels) && p.labels.length ? p.labels : [p.label];
        const displayLabel =
          formatLabelList(labelList, labelMap, 3, p.label || 'target') ||
          shortLabel(labelMap, p.label || '') ||
          p.label ||
          'target';
        const fullLabel =
          formatLabelList(labelList, labelMap, null, displayLabel) || displayLabel;
        return {
          ...p,
          angleDeg,
          theta,
          r,
          x,
          y,
          displayLabel,
          fullLabel,
          labelX: lx,
          labelY: ly,
          anchor,
        };
      });

    let svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${height}" preserveAspectRatio="xMidYMid meet" style="width:100%;height:auto;display:block">`;
    svg += '<defs>';
    svg += '<radialGradient id="spider-bg" cx="50%" cy="50%" r="70%"><stop offset="0%" stop-color="#0b1220" stop-opacity="1"/><stop offset="100%" stop-color="#030712" stop-opacity="1"/></radialGradient>';
    svg += '<linearGradient id="spider-line" x1="0" y1="0" x2="1" y2="1"><stop offset="0%" stop-color="#22d3ee" stop-opacity="0.9"/><stop offset="100%" stop-color="#0ea5e9" stop-opacity="0.7"/></linearGradient>';
    svg += '<linearGradient id="spider-fill" x1="0" y1="0" x2="1" y2="1"><stop offset="0%" stop-color="#22d3ee" stop-opacity="0.2"/><stop offset="100%" stop-color="#2563eb" stop-opacity="0.08"/></linearGradient>';
    svg += '</defs>';
    svg += '<rect x="0" y="0" width="100%" height="100%" fill="url(#spider-bg)"/>';
    rings.forEach((dist, idx) => {
      const r = (Math.min(dist, maxKm) / maxKm) * radius;
      const opacity = Math.max(0.15, 0.35 - idx * 0.06);
      svg += `<circle cx="${cx}" cy="${cy}" r="${r.toFixed(2)}" fill="none" stroke="#1f2937" stroke-width="1" opacity="${opacity.toFixed(2)}"/>`;
      const lbl = formatDistanceKm(dist);
      svg += `<text x="${(cx + r + 10).toFixed(2)}" y="${(cy - 6).toFixed(2)}" fill="#64748b" font-family="Inter, system-ui" font-size="11">${escapeHtml(lbl)}</text>`;
    });
    const pathD = mapped
      .map((p, idx) => `${idx === 0 ? 'M' : 'L'}${p.x.toFixed(2)},${p.y.toFixed(2)}`)
      .join(' ');
    if (mapped.length > 1) {
      svg += `<path d="${pathD} Z" fill="url(#spider-fill)" stroke="rgba(34,211,238,0.5)" stroke-width="1.5"/>`;
    }
    mapped.forEach((p) => {
      svg += `<line x1="${cx}" y1="${cy}" x2="${p.x.toFixed(2)}" y2="${p.y.toFixed(2)}" stroke="url(#spider-line)" stroke-width="1.4" stroke-linecap="round" opacity="0.9"/>`;
      svg += `<circle cx="${p.x.toFixed(2)}" cy="${p.y.toFixed(2)}" r="5.5" fill="#22d3ee" stroke="#0ea5e9" stroke-width="1.2" opacity="0.95"/>`;
      const label = `${p.displayLabel || p.label || 'target'}`;
      const distLabel = formatDistanceKm(p.distanceKm);
      const locLine = p.locationText
        ? `<tspan x="${p.labelX.toFixed(2)}" dy="14" fill="#94a3b8">${escapeHtml(p.locationText)}</tspan>`
        : '';
      svg += `<text x="${p.labelX.toFixed(2)}" y="${p.labelY.toFixed(2)}" text-anchor="${p.anchor}" fill="#e5e7eb" font-family="Inter, system-ui" font-size="12" font-weight="700">` +
        `<tspan x="${p.labelX.toFixed(2)}" dy="0">${escapeHtml(label)}</tspan>` +
        `<tspan x="${p.labelX.toFixed(2)}" dy="14" fill="#22d3ee">${escapeHtml(distLabel)}</tspan>` +
        locLine +
        '</text>';
    });
    svg += `<circle cx="${cx}" cy="${cy}" r="7" fill="#f97316" stroke="#f59e0b" stroke-width="2" opacity="0.95"/>`;
    svg += `<text x="${cx}" y="${cy - 12}" text-anchor="middle" fill="#f8fafc" font-family="Inter, system-ui" font-size="12" font-weight="700">Testing host</text>`;
    svg += `<text x="${cx}" y="${cy + 6}" text-anchor="middle" fill="#cbd5e1" font-family="Inter, system-ui" font-size="11">${escapeHtml(originLabel)}</text>`;
    svg += '</svg>';
    return svg;
  }

  /**
   * Render a traceroute as a compass-style geographic map (N/E/S/W).
   * Each hop is plotted at its actual bearing from origin, with RTT determining distance.
   */
  function renderTracerouteSpider(trace, originLoc) {
    if (!trace || !trace.hops || !trace.hops.length) return '';
    const hops = trace.hops;
    const destHost = trace.host || 'destination';

    // Viewport with room for labels
    const width = 520;
    const height = 440;
    const cx = width / 2;
    const cy = height / 2;
    const radius = 150;

    // Calculate max RTT for scaling radial distance
    const maxRtt = Math.max(...hops.map(h => h.rtt_ms), 1);

    // Create RTT-based rings
    const step = niceStep(maxRtt / 3);
    const rings = [];
    for (let d = step; d < maxRtt; d += step) {
      rings.push(d);
    }
    rings.push(maxRtt);

    // Origin coordinates (support both lat/lon and latitude/longitude field names)
    const getLat = (loc) => loc?.lat ?? loc?.latitude;
    const getLon = (loc) => loc?.lon ?? loc?.longitude;
    const origin = originLoc && getLat(originLoc) && getLon(originLoc)
      ? { lat: getLat(originLoc), lon: getLon(originLoc) }
      : null;

    // Calculate bearing for each hop - use actual geo position
    const mappedHops = hops.map((hop, idx) => {
      let bearingDeg = null;
      let hasGeo = false;

      // Get actual bearing from origin to this hop
      const hopLat = getLat(hop.location);
      const hopLon = getLon(hop.location);
      if (origin && hopLat && hopLon) {
        bearingDeg = initialBearingDeg(origin, { lat: hopLat, lon: hopLon });
        hasGeo = true;
      }

      // Build location text
      let locText = '';
      if (hop.location) {
        const parts = [];
        if (hop.location.city) parts.push(hop.location.city);
        if (hop.location.country) parts.push(hop.location.country);
        locText = parts.join(', ');
      }

      return { ...hop, bearingDeg, hasGeo, locText, idx };
    });

    // For hops without geo, spread them along the path to final destination
    const finalBearing = mappedHops.filter(h => h.hasGeo).pop()?.bearingDeg ?? 90;
    mappedHops.forEach((hop, idx) => {
      if (!Number.isFinite(hop.bearingDeg)) {
        // Spread unknown hops in a small arc toward the destination
        const spread = 15; // degrees of spread
        const offset = ((idx % 3) - 1) * spread;
        hop.bearingDeg = finalBearing + offset;
      }
    });

    // Convert to screen coordinates
    mappedHops.forEach((hop) => {
      const rttRatio = hop.rtt_ms / maxRtt;
      const r = Math.max(25, rttRatio * radius);
      const theta = toRad(hop.bearingDeg);
      hop.x = cx + Math.sin(theta) * r;
      hop.y = cy - Math.cos(theta) * r;
      hop.r = r;
      hop.theta = theta;
    });

    let svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${height}" preserveAspectRatio="xMidYMid meet" style="width:100%;height:auto;display:block;max-width:520px">`;

    // Defs
    svg += '<defs>';
    svg += '<radialGradient id="trace-bg" cx="50%" cy="50%" r="70%"><stop offset="0%" stop-color="#0b1220"/><stop offset="100%" stop-color="#030712"/></radialGradient>';
    svg += '</defs>';

    // Background
    svg += '<rect x="0" y="0" width="100%" height="100%" fill="url(#trace-bg)"/>';

    // Compass directions N/E/S/W
    const compassR = radius + 25;
    svg += `<text x="${cx}" y="${cy - compassR}" text-anchor="middle" fill="#475569" font-family="Inter, system-ui" font-size="12" font-weight="600">N</text>`;
    svg += `<text x="${cx + compassR + 5}" y="${cy + 4}" text-anchor="start" fill="#475569" font-family="Inter, system-ui" font-size="12" font-weight="600">E</text>`;
    svg += `<text x="${cx}" y="${cy + compassR + 12}" text-anchor="middle" fill="#475569" font-family="Inter, system-ui" font-size="12" font-weight="600">S</text>`;
    svg += `<text x="${cx - compassR - 5}" y="${cy + 4}" text-anchor="end" fill="#475569" font-family="Inter, system-ui" font-size="12" font-weight="600">W</text>`;

    // Compass lines (subtle)
    svg += `<line x1="${cx}" y1="${cy - radius}" x2="${cx}" y2="${cy + radius}" stroke="#1e293b" stroke-width="1" opacity="0.5"/>`;
    svg += `<line x1="${cx - radius}" y1="${cy}" x2="${cx + radius}" y2="${cy}" stroke="#1e293b" stroke-width="1" opacity="0.5"/>`;

    // RTT rings
    rings.forEach((rtt, idx) => {
      const r = (Math.min(rtt, maxRtt) / maxRtt) * radius;
      const opacity = Math.max(0.15, 0.3 - idx * 0.05);
      svg += `<circle cx="${cx}" cy="${cy}" r="${r.toFixed(1)}" fill="none" stroke="#334155" stroke-width="1" opacity="${opacity.toFixed(2)}"/>`;
      svg += `<text x="${(cx + 4).toFixed(1)}" y="${(cy - r - 3).toFixed(1)}" fill="#475569" font-family="Inter, system-ui" font-size="9">${rtt.toFixed(0)}ms</text>`;
    });

    // Draw path connecting hops in sequence
    if (mappedHops.length > 0) {
      let pathD = `M${cx},${cy}`;
      mappedHops.forEach(h => {
        pathD += ` L${h.x.toFixed(1)},${h.y.toFixed(1)}`;
      });
      svg += `<path d="${pathD}" fill="none" stroke="#10b981" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" opacity="0.8"/>`;
    }

    // Draw hop badges
    mappedHops.forEach((hop, idx) => {
      const isLast = idx === mappedHops.length - 1;
      const isFirst = idx === 0;
      const bgColor = isLast ? '#0ea5e9' : (hop.hasGeo ? '#10b981' : '#6366f1');
      const size = isLast ? 15 : 13;

      // Badge circle
      svg += `<circle cx="${hop.x.toFixed(1)}" cy="${hop.y.toFixed(1)}" r="${size}" fill="${bgColor}" stroke="#fff" stroke-width="2"/>`;
      svg += `<text x="${hop.x.toFixed(1)}" y="${(hop.y + 4).toFixed(1)}" text-anchor="middle" fill="#fff" font-family="Inter, system-ui" font-size="${isLast ? 11 : 10}" font-weight="700">${hop.hop}</text>`;

      // Location label (for hops with geo)
      if (hop.locText && hop.hasGeo) {
        // Position label outside the badge
        const labelR = size + 6;
        const lx = hop.x + Math.sin(hop.theta) * labelR;
        const ly = hop.y - Math.cos(hop.theta) * labelR;
        const anchor = hop.x > cx ? 'start' : 'end';
        const xOffset = hop.x > cx ? 4 : -4;
        svg += `<text x="${(lx + xOffset).toFixed(1)}" y="${ly.toFixed(1)}" text-anchor="${anchor}" fill="#94a3b8" font-family="Inter, system-ui" font-size="10">${escapeHtml(hop.locText)}</text>`;
      }

      // RTT label under badge for significant hops
      if (isFirst || isLast || hop.hasGeo) {
        svg += `<text x="${hop.x.toFixed(1)}" y="${(hop.y + size + 12).toFixed(1)}" text-anchor="middle" fill="#64748b" font-family="Inter, system-ui" font-size="9">${hop.rtt_ms.toFixed(1)}ms</text>`;
      }
    });

    // Origin marker
    svg += `<circle cx="${cx}" cy="${cy}" r="12" fill="#f97316" stroke="#fff" stroke-width="2.5"/>`;
    svg += `<text x="${cx}" y="${cy + 4}" text-anchor="middle" fill="#fff" font-family="Inter, system-ui" font-size="10" font-weight="700">O</text>`;

    // Origin label
    const originLabel = origin ? formatLocation(originLoc) : 'Origin';
    svg += `<text x="${cx}" y="${cy + 28}" text-anchor="middle" fill="#f8fafc" font-family="Inter, system-ui" font-size="10" font-weight="600">Origin</text>`;

    // Destination label at final hop
    const lastHop = mappedHops[mappedHops.length - 1];
    if (lastHop) {
      const labelR = 15 + 24;
      const dlx = lastHop.x + Math.sin(lastHop.theta) * labelR;
      const dly = lastHop.y - Math.cos(lastHop.theta) * labelR;
      const anchor = lastHop.x > cx ? 'start' : 'end';
      svg += `<text x="${dlx.toFixed(1)}" y="${dly.toFixed(1)}" text-anchor="${anchor}" fill="#0ea5e9" font-family="Inter, system-ui" font-size="11" font-weight="700">${escapeHtml(destHost)}</text>`;
    }

    // Legend
    svg += `<g transform="translate(10, ${height - 35})">`;
    svg += `<circle cx="6" cy="0" r="5" fill="#10b981"/><text x="16" y="4" fill="#64748b" font-family="Inter, system-ui" font-size="9">Known location</text>`;
    svg += `<circle cx="106" cy="0" r="5" fill="#6366f1"/><text x="116" y="4" fill="#64748b" font-family="Inter, system-ui" font-size="9">Estimated</text>`;
    svg += `</g>`;

    svg += '</svg>';
    return svg;
  }

  /**
   * Render a hop legend/table for a traceroute with latency bars
   */
  function renderTracerouteHopList(hops) {
    if (!hops || !hops.length) return '';

    // Calculate delta RTT (time added by each hop)
    const totalRtt = hops[hops.length - 1]?.rtt_ms || 1;
    const hopsWithDelta = hops.map((hop, idx) => {
      const prevRtt = idx > 0 ? hops[idx - 1].rtt_ms : 0;
      const delta = Math.max(0, hop.rtt_ms - prevRtt);
      const pct = (delta / totalRtt) * 100;
      return { ...hop, delta, pct };
    });

    let html = '<div class="traceroute-hop-table">';
    html += '<table><thead><tr><th>Hop</th><th>IP</th><th>RTT</th><th>Δ Latency</th><th>Location</th></tr></thead><tbody>';
    hopsWithDelta.forEach(hop => {
      const locParts = [];
      if (hop.location) {
        if (hop.location.city) locParts.push(hop.location.city);
        if (hop.location.region) locParts.push(hop.location.region);
        if (hop.location.country) locParts.push(hop.location.country);
      }
      const locText = locParts.join(', ') || '—';
      // Color bar based on percentage (green for low, yellow for medium, blue for high)
      // Using blue for high since the longest hop may just be the destination, not a problem
      const barColor = hop.pct > 40 ? '#3b82f6' : hop.pct > 20 ? '#f59e0b' : '#10b981';
      html += `<tr>`;
      html += `<td class="hop-num">${hop.hop}</td>`;
      html += `<td class="hop-ip">${escapeHtml(hop.ip)}</td>`;
      html += `<td class="hop-rtt">${hop.rtt_ms.toFixed(2)} ms</td>`;
      html += `<td class="hop-delta">`;
      html += `<div class="hop-bar-container">`;
      html += `<div class="hop-bar" style="width:${Math.min(100, hop.pct).toFixed(1)}%;background:${barColor}"></div>`;
      html += `</div>`;
      html += `<span class="hop-delta-text">+${hop.delta.toFixed(1)}ms (${hop.pct.toFixed(0)}%)</span>`;
      html += `</td>`;
      html += `<td class="hop-loc">${escapeHtml(locText)}</td>`;
      html += `</tr>`;
    });
    html += '</tbody></table></div>';
    return html;
  }

  function resolveLocationFor(server, report, doc) {
    if (report && report.location) return report.location;
    if (doc && doc.host_locations && doc.host_locations[server]) {
      return doc.host_locations[server];
    }
    return null;
  }

  function renderReport(doc, manifestEntry, rawUrl) {
    if (!reportView || !rawLink) return;
    reportView.innerHTML = '';
    indexView?.classList.add('hidden');
    reportView.classList.remove('hidden');
    if (rawUrl) {
      rawLink.href = rawUrl;
      rawLink.classList.remove('hidden');
    } else {
      rawLink.classList.add('hidden');
    }

    const distancePoints = collectDistances(doc);
    const hostSummaries = Array.isArray(doc.host_summaries) ? doc.host_summaries : [];
    const reports = Array.isArray(doc.reports) ? doc.reports : [];
    const labelUniverse = [];
    const addLabel = (label) => {
      if (!label) return;
      if (!labelUniverse.includes(label)) {
        labelUniverse.push(label);
      }
    };
    (doc.targets || []).forEach(addLabel);
    distancePoints.forEach((p) => {
      if (Array.isArray(p.labels) && p.labels.length) {
        p.labels.forEach(addLabel);
      } else {
        addLabel(p.label);
      }
    });
    hostSummaries.forEach((h) => addLabel(h.label));
    reports.forEach((r) => addLabel(r.server));
    const labelMap = buildLabelMap(labelUniverse);

    const header = document.createElement('section');
    header.className = 'panel';
    const eyebrow = document.createElement('div');
    eyebrow.className = 'eyebrow';
    eyebrow.textContent = 'Run';
    const h2 = document.createElement('h2');
    h2.textContent = doc.timestamp || manifestEntry?.timestamp || 'Report';
    const meta1 = document.createElement('p');
    meta1.className = 'meta';
    const locLabel = formatLocation(doc.location);
    const locSource = doc.location && doc.location.source ? doc.location.source : 'unknown';
    meta1.textContent = `Testing host: ${locLabel} (source: ${locSource})`;
    const meta2 = document.createElement('p');
    meta2.className = 'meta';
    meta2.textContent = `Targets: ${formatTargets(doc.targets, labelMap)}`;
    const meta3 = document.createElement('p');
    meta3.className = 'meta mono';
    meta3.textContent = `Command: ${doc.command || ''}`;
    header.appendChild(eyebrow);
    header.appendChild(h2);
    header.appendChild(meta1);
    header.appendChild(meta2);
    header.appendChild(meta3);
    if (doc.merge_by_host) {
      const note = document.createElement('p');
      note.className = 'note';
      note.textContent = 'Charts are merged by host because --merge was used.';
      header.appendChild(note);
    }
    reportView.appendChild(header);

    // Build navigation links (populated as sections are created)
    const navLinks = [];
    const nav = document.createElement('nav');
    nav.className = 'report-nav';
    nav.id = 'report-nav';

    // Helper to add nav link
    const addNavLink = (id, label, isHost = false) => {
      navLinks.push({ id, label, isHost });
    };

    // Deferred sections (geography and traceroute go at the bottom)
    let geoCard = null;
    let traceCard = null;

    // Regression run summary (top-level summary for multi-host tests)
    if (doc.regression_run_summary) {
      const runSum = doc.regression_run_summary;
      const sumCard = document.createElement('article');
      sumCard.className = 'card run-summary-card';

      const sumHeader = document.createElement('div');
      sumHeader.className = 'run-summary-header';

      const statusBadge = document.createElement('span');
      if (runSum.overall_passed) {
        statusBadge.className = 'run-status-badge passed';
        statusBadge.innerHTML = '&#x2714; PASSED';
      } else if (runSum.hosts_consistent) {
        statusBadge.className = 'run-status-badge failed-consistent';
        statusBadge.innerHTML = '&#x2718; FAILED (consistent)';
      } else {
        statusBadge.className = 'run-status-badge failed-inconsistent';
        statusBadge.innerHTML = '&#x26A0; FAILED (inconsistent)';
      }
      sumHeader.appendChild(statusBadge);

      const runIdSpan = document.createElement('span');
      runIdSpan.className = 'run-id';
      runIdSpan.textContent = `Run: ${runSum.run_id}`;
      sumHeader.appendChild(runIdSpan);

      sumCard.appendChild(sumHeader);

      const sumStats = document.createElement('div');
      sumStats.className = 'run-summary-stats';
      sumStats.innerHTML = `
        <span class="stat"><strong>${runSum.passed_hosts}</strong> of <strong>${runSum.total_hosts}</strong> hosts passed</span>
      `;
      if (runSum.failed_hosts && runSum.failed_hosts.length > 0) {
        sumStats.innerHTML += `<span class="stat failed">Failed: ${runSum.failed_hosts.map(h => escapeHtml(h)).join(', ')}</span>`;
      }
      sumCard.appendChild(sumStats);

      // Host inconsistencies
      if (runSum.host_inconsistencies && runSum.host_inconsistencies.length > 0) {
        const incDetails = document.createElement('details');
        incDetails.className = 'host-inconsistencies';
        const incSummary = document.createElement('summary');
        incSummary.textContent = `${runSum.host_inconsistencies.length} test(s) have inconsistent results across hosts`;
        incDetails.appendChild(incSummary);

        const incList = document.createElement('div');
        incList.className = 'inconsistency-list';
        runSum.host_inconsistencies.forEach(inc => {
          const incItem = document.createElement('div');
          incItem.className = 'inconsistency-item';
          incItem.innerHTML = `
            <strong>${escapeHtml(inc.test_name)}</strong><br>
            <span class="inc-passed">Passed: ${inc.passed_hosts.map(h => escapeHtml(h)).join(', ')}</span><br>
            <span class="inc-failed">Failed: ${inc.failed_hosts.map(h => escapeHtml(h)).join(', ')}</span>
          `;
          incList.appendChild(incItem);
        });
        incDetails.appendChild(incList);
        sumCard.appendChild(incDetails);
      }

      reportView.appendChild(sumCard);
    }

    if (distancePoints.length) {
      geoCard = document.createElement('article');
      geoCard.className = 'card';
      geoCard.id = 'section-geography';
      const headerRow = document.createElement('div');
      headerRow.className = 'card-header';
      const title = document.createElement('div');
      const eyebrowGeo = document.createElement('div');
      eyebrowGeo.className = 'eyebrow';
      eyebrowGeo.textContent = 'Geography';
      const h3 = document.createElement('h3');
      h3.textContent = 'As-the-crow-flies distance';
      title.appendChild(eyebrowGeo);
      title.appendChild(h3);
      headerRow.appendChild(title);
      geoCard.appendChild(headerRow);

      const spiderSvg = renderDistanceSpider(doc.location, distancePoints, labelMap);
      if (spiderSvg) {
        const frame = document.createElement('div');
        frame.className = 'chart-frame chart spider';
        frame.innerHTML = spiderSvg;
        geoCard.appendChild(frame);
      }

      const legend = document.createElement('div');
      legend.className = 'spider-legend';
      distancePoints
        .slice()
        .sort((a, b) => a.distanceKm - b.distanceKm)
        .forEach((pt) => {
          const chip = document.createElement('div');
          chip.className = 'spider-chip';
          const chipTitle = document.createElement('div');
          chipTitle.className = 'spider-chip-title';
          const chipLabels =
            Array.isArray(pt.labels) && pt.labels.length ? pt.labels : [pt.label];
          chipTitle.textContent =
            formatLabelList(chipLabels, labelMap, null, pt.label || 'target') ||
            shortLabel(labelMap, pt.label || '') ||
            pt.label ||
            'target';
          const chipDist = document.createElement('div');
          chipDist.className = 'spider-chip-distance';
          chipDist.textContent = formatDistanceKm(pt.distanceKm);
          chip.appendChild(chipTitle);
          chip.appendChild(chipDist);
          if (pt.locationText) {
            const chipLoc = document.createElement('div');
            chipLoc.className = 'spider-chip-sub';
            chipLoc.textContent = pt.locationText;
            chip.appendChild(chipLoc);
          }
          if (Number.isFinite(pt.bearingDeg)) {
            const chipBearing = document.createElement('div');
            chipBearing.className = 'spider-chip-sub';
            chipBearing.textContent = `Heading: ${formatBearing(pt.bearingDeg)}`;
            chip.appendChild(chipBearing);
          }
          legend.appendChild(chip);
        });
      if (legend.childElementCount) {
        geoCard.appendChild(legend);
      }
      addNavLink('section-geography', 'Geography');
      // geoCard appended at bottom
    }

    // Traceroute visualization (stored for bottom)
    const traceroutes = Array.isArray(doc.traceroutes) ? doc.traceroutes : [];
    if (traceroutes.length > 0) {
      traceCard = document.createElement('article');
      traceCard.className = 'card traceroute-card';
      traceCard.id = 'section-traceroute';

      const traceHeader = document.createElement('div');
      traceHeader.className = 'card-header';
      const traceTitle = document.createElement('div');
      const traceEyebrow = document.createElement('div');
      traceEyebrow.className = 'eyebrow';
      traceEyebrow.textContent = 'Network';
      const traceH3 = document.createElement('h3');
      traceH3.textContent = 'Traceroute to Targets';
      traceTitle.appendChild(traceEyebrow);
      traceTitle.appendChild(traceH3);
      traceHeader.appendChild(traceTitle);
      traceCard.appendChild(traceHeader);

      const traceNote = document.createElement('p');
      traceNote.className = 'meta';
      traceNote.textContent = `Network path from testing host to ${traceroutes.length} target(s). Rings indicate RTT (latency).`;
      traceCard.appendChild(traceNote);

      // Vertical stack of mini spider maps, one per target
      const traceStack = document.createElement('div');
      traceStack.className = 'traceroute-stack';

      traceroutes.forEach(trace => {
        const traceItem = document.createElement('div');
        traceItem.className = 'traceroute-item';

        // Host title
        const hostTitle = document.createElement('h4');
        hostTitle.className = 'traceroute-host-title';
        hostTitle.textContent = trace.host;
        traceItem.appendChild(hostTitle);

        if (trace.hops && trace.hops.length > 0) {
          // Mini spider map
          const mapFrame = document.createElement('div');
          mapFrame.className = 'traceroute-map-frame';
          const spiderSvg = renderTracerouteSpider(trace, doc.location);
          if (spiderSvg) {
            mapFrame.innerHTML = spiderSvg;
          }
          traceItem.appendChild(mapFrame);

          // Hop table below the map
          const hopTable = document.createElement('div');
          hopTable.className = 'traceroute-details';
          hopTable.innerHTML = renderTracerouteHopList(trace.hops);
          traceItem.appendChild(hopTable);
        } else {
          const noHops = document.createElement('p');
          noHops.className = 'meta';
          noHops.textContent = 'No hops recorded';
          traceItem.appendChild(noHops);
        }

        traceStack.appendChild(traceItem);
      });

      traceCard.appendChild(traceStack);
      addNavLink('section-traceroute', 'Traceroute');
      // traceCard appended at bottom
    }

    if (hostSummaries.length) {
      const card = document.createElement('article');
      card.className = 'card';
      card.id = 'section-hosts';
      const headerRow = document.createElement('div');
      headerRow.className = 'card-header';
      const title = document.createElement('div');
      const eyebrowSum = document.createElement('div');
      eyebrowSum.className = 'eyebrow';
      eyebrowSum.textContent = 'Summary';
      const h3 = document.createElement('h3');
      h3.textContent = 'Host comparisons';
      title.appendChild(eyebrowSum);
      title.appendChild(h3);
      headerRow.appendChild(title);
      card.appendChild(headerRow);

      const locationFor = (d) =>
        (doc.host_locations && doc.host_locations[d.label]) || null;
      const locationText = (d) => {
        const loc = formatLocation(locationFor(d));
        return loc === 'Unknown location' ? '' : loc;
      };
      const latencySvg = renderBarChart(hostSummaries, {
        title: 'TTFB (ms — lower is better)',
        value: (d) => d.mean_latency_ms,
        best: (d) => d.best_latency_ms,
        worst: (d) => d.worst_latency_ms,
        labelMap,
        format: (v) => `${v.toFixed(1)} ms`,
        location: locationText,
        hint: (d) => {
          const parts = [];
          if (Number.isFinite(d.best_latency_ms)) {
            parts.push(`best10% ${d.best_latency_ms.toFixed(1)} ms`);
          }
          if (Number.isFinite(d.worst_latency_ms)) {
            parts.push(`worst10% ${d.worst_latency_ms.toFixed(1)} ms`);
          }
          return parts.join(' • ');
        },
      });
      if (latencySvg) {
        const frame = document.createElement('div');
        frame.className = 'chart-frame chart';
        frame.innerHTML = latencySvg;
        card.appendChild(frame);
      }
      const tpSvg = renderBarChart(hostSummaries, {
        title: 'Throughput (MB/s — higher is better)',
        value: (d) => d.throughput_mb_s,
        best: (d) => d.best_throughput_mb_s,
        worst: (d) => d.worst_throughput_mb_s,
        labelMap,
        format: (v) => `${v.toFixed(2)} MB/s`,
        location: locationText,
        hint: (d) => {
          const parts = [];
          if (Number.isFinite(d.best_throughput_mb_s)) {
            parts.push(`best10% ${d.best_throughput_mb_s.toFixed(2)} MB/s`);
          }
          if (Number.isFinite(d.worst_throughput_mb_s)) {
            parts.push(`worst10% ${d.worst_throughput_mb_s.toFixed(2)} MB/s`);
          }
          return parts.join(' • ');
        },
      });
      if (tpSvg) {
        const frame = document.createElement('div');
        frame.className = 'chart-frame chart';
        frame.innerHTML = tpSvg;
        card.appendChild(frame);
      }
      const audioSvg = renderBarChart(hostSummaries, {
        title: 'Real Time Factor (RTFx — higher is better)',
        value: (d) => d.throughput_audio_s,
        best: (d) => d.best_throughput_audio_s,
        worst: (d) => d.worst_throughput_audio_s,
        labelMap,
        format: (v) => `${v.toFixed(2)} RTFx`,
        location: locationText,
        hint: (d) => {
          const parts = [];
          if (Number.isFinite(d.best_throughput_audio_s)) {
            parts.push(`best10% ${d.best_throughput_audio_s.toFixed(2)} RTFx`);
          }
          if (Number.isFinite(d.worst_throughput_audio_s)) {
            parts.push(`worst10% ${d.worst_throughput_audio_s.toFixed(2)} RTFx`);
          }
          return parts.join(' • ');
        },
      });
      if (audioSvg) {
        const frame = document.createElement('div');
        frame.className = 'chart-frame chart';
        frame.innerHTML = audioSvg;
        card.appendChild(frame);
      }
      const pingSvg = renderBarChart(hostSummaries, {
        title: 'Ping /ha/available (ms — lower is better)',
        value: (d) => d.ping_mean_ms,
        best: (d) => d.ping_best_ms,
        worst: (d) => d.ping_worst_ms,
        labelMap,
        format: (v) => `${v.toFixed(1)} ms`,
        location: locationText,
        hint: (d) => {
          const parts = [];
          if (Number.isFinite(d.ping_best_ms)) {
            parts.push(`best10% ${d.ping_best_ms.toFixed(1)} ms`);
          }
          if (Number.isFinite(d.ping_worst_ms)) {
            parts.push(`worst10% ${d.ping_worst_ms.toFixed(1)} ms`);
          }
          return parts.join(' • ');
        },
      });
      if (pingSvg) {
        const frame = document.createElement('div');
        frame.className = 'chart-frame chart';
        frame.innerHTML = pingSvg;
        card.appendChild(frame);
      }
      addNavLink('section-hosts', 'Host Summary');
      reportView.appendChild(card);
    }

    // Per-backend stats (from X-Backend-Label header)
    const backendStats = Array.isArray(doc.backend_stats) ? doc.backend_stats : [];
    if (backendStats.length > 0) {
      // Parse instance ID and GPU from labels like "i-0481833a3684562ef-gpu0-3"
      const parseLabel = (label) => {
        const instanceMatch = label.match(/^(i-[a-f0-9]+)/i);
        const instanceId = instanceMatch ? instanceMatch[1] : null;
        // GPU part is everything after the instance ID
        const gpuPart = instanceId ? label.slice(instanceId.length).replace(/^-/, '') : label;
        return { instanceId, gpuPart };
      };

      // Group backends by instance ID
      const instanceGroups = new Map();
      backendStats.forEach(b => {
        const { instanceId, gpuPart } = parseLabel(b.label);
        const groupKey = instanceId || 'unknown';
        if (!instanceGroups.has(groupKey)) {
          instanceGroups.set(groupKey, []);
        }
        instanceGroups.get(groupKey).push({ ...b, instanceId, gpuPart });
      });

      // Calculate per-instance summaries
      const instanceSummaries = [];
      instanceGroups.forEach((backends, instanceId) => {
        const totalRequests = backends.reduce((sum, b) => sum + b.requests, 0);
        const totalOk = backends.reduce((sum, b) => sum + b.ok, 0);
        const totalFail = backends.reduce((sum, b) => sum + b.fail, 0);

        // Weighted average throughput
        const throughputSum = backends.reduce((sum, b) => {
          return sum + (b.throughput_audio_s || 0) * b.requests;
        }, 0);
        const avgThroughput = totalRequests > 0 ? throughputSum / totalRequests : null;

        // TTFB: min of mins, max of maxes, weighted mean
        const ttfbMins = backends.filter(b => b.ttfb_min_ms != null).map(b => b.ttfb_min_ms);
        const ttfbMaxes = backends.filter(b => b.ttfb_max_ms != null).map(b => b.ttfb_max_ms);
        const ttfbMeanSum = backends.reduce((sum, b) => {
          return sum + (b.ttfb_mean_ms || 0) * b.requests;
        }, 0);
        const avgTtfbMean = totalRequests > 0 ? ttfbMeanSum / totalRequests : null;

        // Weighted average edit distance
        const editSum = backends.reduce((sum, b) => {
          return sum + (b.avg_edit_distance || 0) * b.requests;
        }, 0);
        const avgEdit = totalRequests > 0 ? editSum / totalRequests : null;

        instanceSummaries.push({
          instanceId,
          backends: backends.length,
          gpuList: backends.map(b => b.gpuPart).filter(Boolean),
          requests: totalRequests,
          ok: totalOk,
          fail: totalFail,
          throughput_audio_s: avgThroughput,
          ttfb_min_ms: ttfbMins.length > 0 ? Math.min(...ttfbMins) : null,
          ttfb_max_ms: ttfbMaxes.length > 0 ? Math.max(...ttfbMaxes) : null,
          ttfb_mean_ms: avgTtfbMean,
          avg_edit_distance: avgEdit,
        });
      });

      // Sort instances by requests descending
      instanceSummaries.sort((a, b) => b.requests - a.requests);
      const hasMultipleInstances = instanceSummaries.length > 1;
      const hasInstanceIds = instanceSummaries.some(i => i.instanceId !== 'unknown');

      const backendCard = document.createElement('article');
      backendCard.className = 'card';
      backendCard.id = 'section-backends';
      const headerRow = document.createElement('div');
      headerRow.className = 'card-header';
      const title = document.createElement('div');
      const eyebrowBackend = document.createElement('div');
      eyebrowBackend.className = 'eyebrow';
      eyebrowBackend.textContent = 'Per-Backend';
      const h3Backend = document.createElement('h3');
      h3Backend.textContent = 'Backend Node Comparison';
      title.appendChild(eyebrowBackend);
      title.appendChild(h3Backend);
      headerRow.appendChild(title);
      backendCard.appendChild(headerRow);

      const backendNote = document.createElement('p');
      backendNote.className = 'meta';
      const instanceDesc = hasInstanceIds
        ? `${backendStats.length} GPU backends across ${instanceSummaries.length} compute instance(s)`
        : `${backendStats.length} backend nodes`;
      backendNote.textContent = `${instanceDesc} (from X-Backend-Label header)`;
      backendCard.appendChild(backendNote);

      // Per-instance summary table (always show if we have instance IDs)
      if (hasInstanceIds) {
        const instanceHeader = document.createElement('h4');
        instanceHeader.className = 'subsection-header';
        instanceHeader.textContent = 'Compute Instance Summary';
        backendCard.appendChild(instanceHeader);

        // Instance throughput chart
        const instanceThroughputData = instanceSummaries
          .filter(i => i.throughput_audio_s != null && i.instanceId !== 'unknown')
          .map(i => ({
            label: i.instanceId,
            value: i.throughput_audio_s,
            requests: i.requests,
            backends: i.backends,
            gpus: i.gpuList.length
          }));
        if (instanceThroughputData.length >= 1) {
          const throughputSvg = renderBarChart(instanceThroughputData, {
            title: 'Real Time Factor by Compute Instance (RTFx — higher is better)',
            value: (d) => d.value,
            labelMap: new Map(),
            format: (v) => `${v.toFixed(2)} RTFx`,
            hint: (d) => `${d.requests} requests across ${d.gpus} GPU(s)`,
          });
          if (throughputSvg) {
            const frame = document.createElement('div');
            frame.className = 'chart-frame chart';
            frame.innerHTML = throughputSvg;
            backendCard.appendChild(frame);
          }
        }

        const instanceTable = document.createElement('table');
        instanceTable.className = 'backend-stats-table instance-table';
        const instanceThead = document.createElement('thead');
        instanceThead.innerHTML = `<tr>
          <th>Instance ID</th>
          <th>GPUs</th>
          <th>Requests</th>
          <th>OK</th>
          <th>Fail</th>
          <th>RTFx</th>
          <th>TTFB (min/mean/max)</th>
          <th>Avg Edit</th>
        </tr>`;
        instanceTable.appendChild(instanceThead);
        const instanceTbody = document.createElement('tbody');
        instanceSummaries.forEach(i => {
          const row = document.createElement('tr');
          const ttfbStr = i.ttfb_mean_ms != null
            ? `${i.ttfb_min_ms?.toFixed(0) ?? '-'} / ${i.ttfb_mean_ms.toFixed(1)} / ${i.ttfb_max_ms?.toFixed(0) ?? '-'}`
            : '-';
          const throughputStr = i.throughput_audio_s != null ? i.throughput_audio_s.toFixed(2) : '-';
          const editStr = i.avg_edit_distance != null ? i.avg_edit_distance.toFixed(2) : '-';
          const gpuDesc = i.gpuList.length > 0 ? i.gpuList.join(', ') : `${i.backends}`;
          row.innerHTML = `
            <td class="backend-label instance-id">${escapeHtml(i.instanceId)}</td>
            <td class="gpu-list" title="${escapeHtml(i.gpuList.join(', '))}">${i.backends}</td>
            <td>${i.requests}</td>
            <td class="ok-cell">${i.ok}</td>
            <td class="fail-cell">${i.fail}</td>
            <td>${throughputStr}</td>
            <td>${ttfbStr}</td>
            <td>${editStr}</td>
          `;
          instanceTbody.appendChild(row);
        });
        instanceTable.appendChild(instanceTbody);
        backendCard.appendChild(instanceTable);
      }

      // Per-backend breakdown header
      const backendHeader = document.createElement('h4');
      backendHeader.className = 'subsection-header';
      backendHeader.textContent = 'Per-Backend Breakdown';
      backendCard.appendChild(backendHeader);

      // Throughput chart (all backends)
      const throughputData = backendStats
        .filter(b => b.throughput_audio_s != null)
        .map(b => ({ label: b.label, value: b.throughput_audio_s, requests: b.requests }));
      if (throughputData.length > 1) {
        const throughputSvg = renderBarChart(throughputData, {
          title: 'Real Time Factor by Backend (RTFx — higher is better)',
          value: (d) => d.value,
          labelMap: new Map(),
          format: (v) => `${v.toFixed(2)} RTFx`,
          hint: (d) => `${d.requests} requests`,
        });
        if (throughputSvg) {
          const frame = document.createElement('div');
          frame.className = 'chart-frame chart';
          frame.innerHTML = throughputSvg;
          backendCard.appendChild(frame);
        }
      }

      // TTFB chart
      const ttfbData = backendStats
        .filter(b => b.ttfb_mean_ms != null)
        .map(b => ({
          label: b.label,
          value: b.ttfb_mean_ms,
          best: b.ttfb_min_ms,
          worst: b.ttfb_max_ms,
          requests: b.requests,
        }));
      if (ttfbData.length > 1) {
        const ttfbSvg = renderBarChart(ttfbData, {
          title: 'TTFB by Backend (ms — lower is better)',
          value: (d) => d.value,
          best: (d) => d.best,
          worst: (d) => d.worst,
          labelMap: new Map(),
          format: (v) => `${v.toFixed(1)} ms`,
          hint: (d) => {
            const parts = [];
            if (d.best != null) parts.push(`min ${d.best.toFixed(1)} ms`);
            if (d.worst != null) parts.push(`max ${d.worst.toFixed(1)} ms`);
            return parts.join(' • ');
          },
        });
        if (ttfbSvg) {
          const frame = document.createElement('div');
          frame.className = 'chart-frame chart';
          frame.innerHTML = ttfbSvg;
          backendCard.appendChild(frame);
        }
      }

      // Backend stats table (grouped by instance)
      const table = document.createElement('table');
      table.className = 'backend-stats-table gpu-table';
      const thead = document.createElement('thead');
      const headerCols = hasInstanceIds
        ? `<th>Instance</th><th>GPU</th>`
        : `<th>Backend</th>`;
      thead.innerHTML = `<tr>
        ${headerCols}
        <th>Requests</th>
        <th>OK</th>
        <th>Fail</th>
        <th>RTFx</th>
        <th>TTFB (min/mean/max)</th>
        <th>Avg Edit</th>
      </tr>`;
      table.appendChild(thead);
      const tbody = document.createElement('tbody');

      // Group rows by instance with visual separation
      instanceSummaries.forEach((inst, instIdx) => {
        const backends = instanceGroups.get(inst.instanceId);
        backends.sort((a, b) => b.requests - a.requests);

        backends.forEach((b, idx) => {
          const row = document.createElement('tr');
          if (instIdx > 0 && idx === 0) {
            row.classList.add('instance-group-start');
          }

          const ttfbStr = b.ttfb_mean_ms != null
            ? `${b.ttfb_min_ms?.toFixed(0) ?? '-'} / ${b.ttfb_mean_ms.toFixed(1)} / ${b.ttfb_max_ms?.toFixed(0) ?? '-'}`
            : '-';
          const throughputStr = b.throughput_audio_s != null ? b.throughput_audio_s.toFixed(2) : '-';
          const editStr = b.avg_edit_distance != null ? b.avg_edit_distance.toFixed(2) : '-';

          if (hasInstanceIds) {
            // Show instance ID only on first row of group (with rowspan)
            const instanceCell = idx === 0
              ? `<td class="instance-cell" rowspan="${backends.length}">${escapeHtml(inst.instanceId)}</td>`
              : '';
            row.innerHTML = `
              ${instanceCell}
              <td class="gpu-cell">${escapeHtml(b.gpuPart || b.label)}</td>
              <td>${b.requests}</td>
              <td class="ok-cell">${b.ok}</td>
              <td class="fail-cell">${b.fail}</td>
              <td>${throughputStr}</td>
              <td>${ttfbStr}</td>
              <td>${editStr}</td>
            `;
          } else {
            row.innerHTML = `
              <td class="backend-label">${escapeHtml(b.label)}</td>
              <td>${b.requests}</td>
              <td class="ok-cell">${b.ok}</td>
              <td class="fail-cell">${b.fail}</td>
              <td>${throughputStr}</td>
              <td>${ttfbStr}</td>
              <td>${editStr}</td>
            `;
          }
          tbody.appendChild(row);
        });
      });
      table.appendChild(tbody);
      backendCard.appendChild(table);

      addNavLink('section-backends', 'Backends');
      reportView.appendChild(backendCard);
    }

    if (!reports.length) {
      const empty = document.createElement('div');
      empty.className = 'empty';
      empty.textContent = 'No per-target details available.';
      reportView.appendChild(empty);
    }
    reports.forEach((rep, repIdx) => {
      const card = document.createElement('article');
      card.className = 'card';
      const targetLabel = shortLabel(labelMap, rep.server || '') || rep.server || 'unknown target';
      const targetId = `section-target-${repIdx}`;
      card.id = targetId;
      addNavLink(targetId, targetLabel, true);
      const headerRow = document.createElement('div');
      headerRow.className = 'card-header';
      const left = document.createElement('div');
      const eyebrow = document.createElement('div');
      eyebrow.className = 'eyebrow';
      eyebrow.textContent = 'Target';
      const h3 = document.createElement('h3');
      h3.textContent = targetLabel;
      left.appendChild(eyebrow);
      left.appendChild(h3);
      headerRow.appendChild(left);
      card.appendChild(headerRow);

      if (rep.language) {
        const metaLang = document.createElement('p');
        metaLang.className = 'meta';
        metaLang.textContent = `Language: ${rep.language}`;
        card.appendChild(metaLang);
      }
      const loc = resolveLocationFor(rep.server, rep, doc);
      if (loc) {
        const metaLoc = document.createElement('p');
        metaLoc.className = 'meta';
        metaLoc.textContent = `Location: ${formatLocation(loc)}${
          loc.ip ? ` (${loc.ip})` : ''
        }`;
        card.appendChild(metaLoc);
      }
      if (rep.summary) {
        const metaSum = document.createElement('p');
        metaSum.className = 'meta';
        const tpParts = [
          `Throughput: ${
            Number.isFinite(rep.summary.throughput_mb_s)
              ? rep.summary.throughput_mb_s.toFixed(2)
              : '0.00'
          } MB/s`,
        ];
        if (
          Number.isFinite(rep.summary.throughput_audio_s) &&
          rep.summary.throughput_audio_s > 0
        ) {
          tpParts.push(`RTF: ${rep.summary.throughput_audio_s.toFixed(2)}x`);
        }
        if (Number.isFinite(rep.summary.best_throughput_mb_s)) {
          tpParts.push(`best10% ${rep.summary.best_throughput_mb_s.toFixed(2)}`);
        }
        if (Number.isFinite(rep.summary.worst_throughput_mb_s)) {
          tpParts.push(`worst10% ${rep.summary.worst_throughput_mb_s.toFixed(2)}`);
        }
        const latParts = [
          `TTFB: ${
            Number.isFinite(rep.summary.mean_latency_ms)
              ? rep.summary.mean_latency_ms.toFixed(1)
              : '0.0'
          } ms`,
        ];
        if (Number.isFinite(rep.summary.best_latency_ms)) {
          latParts.push(`best10% ${rep.summary.best_latency_ms.toFixed(1)} ms`);
        }
        if (Number.isFinite(rep.summary.worst_latency_ms)) {
          latParts.push(`worst10% ${rep.summary.worst_latency_ms.toFixed(1)} ms`);
        }
        metaSum.textContent = `${tpParts.join(' • ')} • ${latParts.join(' • ')}`;
        card.appendChild(metaSum);
      }
      const pingFromSummary =
        rep.summary &&
        (Number.isFinite(rep.summary.ping_mean_ms) ||
          Number.isFinite(rep.summary.ping_best_ms) ||
          Number.isFinite(rep.summary.ping_worst_ms))
          ? {
              mean_ms: rep.summary.ping_mean_ms,
              best_ms: rep.summary.ping_best_ms,
              worst_ms: rep.summary.ping_worst_ms,
            }
          : null;
      const ping = rep.ping_summary || pingFromSummary;
      if (ping && Number.isFinite(ping.mean_ms)) {
        const metaPing = document.createElement('p');
        metaPing.className = 'meta';
        const parts = [`Ping /ha/available: ${ping.mean_ms.toFixed(1)} ms`];
        if (Number.isFinite(ping.best_ms)) {
          parts.push(`best10% ${ping.best_ms.toFixed(1)} ms`);
        }
        if (Number.isFinite(ping.worst_ms)) {
          parts.push(`worst10% ${ping.worst_ms.toFixed(1)} ms`);
        }
        metaPing.textContent = parts.join(' • ');
        card.appendChild(metaPing);
      }

      // Callback test result (shown when callback was tested)
      if (rep.callback_test) {
        const cbt = rep.callback_test;
        const metaCallback = document.createElement('p');
        metaCallback.className = 'meta';
        const statusIcon = cbt.passed ? '✓' : '✗';
        const statusColor = cbt.passed ? '#22c55e' : '#ef4444';
        const parts = [`<span style="color: ${statusColor}">${statusIcon}</span> Callback:`];
        parts.push(cbt.callback_received ? 'received' : 'not received');
        if (cbt.callback_received) {
          parts.push(cbt.transcript_in_callback ? '• has transcript' : '• no transcript');
        }
        if (cbt.latency_ms != null) {
          parts.push(`• ${cbt.latency_ms}ms`);
        }
        if (cbt.error) {
          parts.push(`• ${escapeHtml(cbt.error)}`);
        }
        metaCallback.innerHTML = parts.join(' ');
        card.appendChild(metaCallback);
      }

      const usagePanel = buildUsageReportingPanel(rep);
      if (usagePanel) {
        card.appendChild(usagePanel);
      }

      const outputPanel = buildTargetOutputPanel(rep);
      if (outputPanel) {
        card.appendChild(outputPanel);
      }

      const timeline = rep.throughput_timeline;
      if (timeline && Array.isArray(timeline.points) && timeline.points.length) {
        const metaTl = document.createElement('p');
        metaTl.className = 'meta';
        const windowLabel = timeline.window_s ? `${timeline.window_s}s` : '10s';
        metaTl.textContent = `Audio throughput over time (${windowLabel} rolling mean)`;
        card.appendChild(metaTl);

        const tlFrame = document.createElement('div');
        tlFrame.className = 'chart-frame chart';
        tlFrame.innerHTML = renderThroughputLineChart(timeline, {
          label:
            shortLabel(labelMap, timeline.label || rep.server || '') ||
            timeline.label ||
            rep.server ||
            'target',
        });
        card.appendChild(tlFrame);
      }

      // Transcript details with edit distance (collapsible)
      if (Array.isArray(rep.transcript_details) && rep.transcript_details.length > 0) {
        const transcriptSection = document.createElement('details');
        transcriptSection.className = 'transcript-details-section';
        transcriptSection.id = `${targetId}-transcripts`;

        const summary = document.createElement('summary');
        const errorCount = rep.transcript_details.length;
        const okCount = rep.transcript_ok_count || 0;
        summary.innerHTML = `Transcript Details (<span class="ok-count">${okCount} OK</span>, <span class="error-count">${errorCount} with errors</span> shown below)`;
        transcriptSection.appendChild(summary);

        // Color legend
        const legend = document.createElement('div');
        legend.className = 'diff-legend';
        legend.innerHTML = `
          <span class="legend-title">Legend:</span>
          <span class="legend-item"><span class="legend-swatch legend-wrong"></span> Wrong word</span>
          <span class="legend-item"><span class="legend-swatch legend-extra"></span> Extra word</span>
          <span class="legend-item"><span class="legend-swatch legend-missing"></span> Missing word</span>
        `;
        transcriptSection.appendChild(legend);

        const transcriptList = document.createElement('div');
        transcriptList.className = 'transcript-list';

        rep.transcript_details.forEach((td, idx) => {
          const item = document.createElement('div');
          item.className = 'transcript-item' + (td.edit_distance > 0 ? ' has-errors' : '');

          const itemHeader = document.createElement('div');
          itemHeader.className = 'transcript-item-header';
          const editLabel = td.edit_distance === 0
            ? '<span class="edit-ok">✓ exact match</span>'
            : `<span class="edit-error">edit distance: ${td.edit_distance}</span>`;
          itemHeader.innerHTML = `<span class="file-name">${escapeHtml(td.name)}</span> ${editLabel}`;
          item.appendChild(itemHeader);

          const itemContent = document.createElement('div');
          itemContent.className = 'transcript-content-open';

          // Streaming mode: show interleaved expected/actual with dropdowns
          if (td.is_streaming) {
            // Build set of expected words for highlighting extra words in actual
            const expectedWords = new Set((td.expected || '').toLowerCase().split(/\s+/).filter(w => w));

            // 24 pale background colors for sentence highlighting
            const sentenceColors = [
              'rgba(239, 68, 68, 0.15)',    // red
              'rgba(249, 115, 22, 0.15)',   // orange
              'rgba(245, 158, 11, 0.15)',   // amber
              'rgba(234, 179, 8, 0.15)',    // yellow
              'rgba(132, 204, 22, 0.15)',   // lime
              'rgba(34, 197, 94, 0.15)',    // green
              'rgba(16, 185, 129, 0.15)',   // emerald
              'rgba(20, 184, 166, 0.15)',   // teal
              'rgba(6, 182, 212, 0.15)',    // cyan
              'rgba(14, 165, 233, 0.15)',   // sky
              'rgba(59, 130, 246, 0.15)',   // blue
              'rgba(99, 102, 241, 0.15)',   // indigo
              'rgba(139, 92, 246, 0.15)',   // violet
              'rgba(168, 85, 247, 0.15)',   // purple
              'rgba(217, 70, 239, 0.15)',   // fuchsia
              'rgba(236, 72, 153, 0.15)',   // pink
              'rgba(244, 63, 94, 0.15)',    // rose
              'rgba(120, 113, 108, 0.18)',  // stone
              'rgba(161, 98, 7, 0.15)',     // amber-dark
              'rgba(22, 163, 74, 0.15)',    // green-dark
              'rgba(3, 105, 161, 0.15)',    // sky-dark
              'rgba(67, 56, 202, 0.15)',    // indigo-dark
              'rgba(126, 34, 206, 0.15)',   // purple-dark
              'rgba(190, 24, 93, 0.15)',    // pink-dark
            ];

            // Use expected_parts from the data (individual file transcripts) if available,
            // otherwise fall back to splitting by punctuation
            const expectedSentences = (Array.isArray(td.expected_parts) && td.expected_parts.length > 0)
              ? td.expected_parts.filter(s => s && s.trim())
              : (() => {
                  // Fallback: split by sentence punctuation
                  if (!td.expected) return [];
                  const matches = td.expected.match(/[^.!?]+[.!?]+|[^.!?]+$/g) || [];
                  return matches.map(s => s.trim()).filter(s => s);
                })();

            // Levenshtein distance for edit distance calculation
            const levenshtein = (a, b) => {
              if (!a.length) return b.length;
              if (!b.length) return a.length;
              const matrix = [];
              for (let i = 0; i <= b.length; i++) matrix[i] = [i];
              for (let j = 0; j <= a.length; j++) matrix[0][j] = j;
              for (let i = 1; i <= b.length; i++) {
                for (let j = 1; j <= a.length; j++) {
                  matrix[i][j] = b[i-1] === a[j-1]
                    ? matrix[i-1][j-1]
                    : Math.min(matrix[i-1][j-1] + 1, matrix[i][j-1] + 1, matrix[i-1][j] + 1);
                }
              }
              return matrix[b.length][a.length];
            };

            // Check if two words are "similar enough" using heuristics
            // Handles typos, US/UK spelling, minor transcription errors
            const wordsAreSimilar = (word1, word2) => {
              if (word1 === word2) return true;
              const len1 = word1.length;
              const len2 = word2.length;
              // Very short words must match exactly or differ by 1
              if (len1 <= 2 || len2 <= 2) {
                return levenshtein(word1, word2) <= 1;
              }
              // Check if they share the same start (common for spelling variants)
              const minLen = Math.min(len1, len2);
              const prefixLen = Math.min(3, minLen - 1);
              const samePrefix = word1.substring(0, prefixLen) === word2.substring(0, prefixLen);
              // Allow edit distance proportional to word length (~20%, min 1, max 3)
              const maxDist = Math.min(3, Math.max(1, Math.floor(Math.max(len1, len2) * 0.25)));
              const dist = levenshtein(word1, word2);
              // Similar if: same prefix and small edit distance, OR very small edit distance
              return (samePrefix && dist <= maxDist) || dist <= Math.ceil(maxDist / 2);
            };

            // Word-level diff for showing divergence
            const wordDiff = (expected, actual) => {
              const expWords = expected.split(/\s+/).filter(w => w);
              const actWords = actual.split(/\s+/).filter(w => w);

              const result = [];
              let ei = 0, ai = 0;
              while (ei < expWords.length || ai < actWords.length) {
                if (ei >= expWords.length) {
                  result.push({ type: 'add', word: actWords[ai++] });
                } else if (ai >= actWords.length) {
                  result.push({ type: 'del', word: expWords[ei++] });
                } else if (expWords[ei].toLowerCase() === actWords[ai].toLowerCase()) {
                  result.push({ type: 'eq', word: actWords[ai] });
                  ei++; ai++;
                } else {
                  // Look ahead for better alignment
                  const expAhead = expWords.slice(ei, ei + 5).findIndex(w => w.toLowerCase() === actWords[ai].toLowerCase());
                  const actAhead = actWords.slice(ai, ai + 5).findIndex(w => w.toLowerCase() === expWords[ei].toLowerCase());
                  if (expAhead > 0 && (actAhead < 0 || expAhead <= actAhead)) {
                    for (let k = 0; k < expAhead; k++) result.push({ type: 'del', word: expWords[ei++] });
                  } else if (actAhead > 0) {
                    for (let k = 0; k < actAhead; k++) result.push({ type: 'add', word: actWords[ai++] });
                  } else {
                    result.push({ type: 'del', word: expWords[ei++] });
                    result.push({ type: 'add', word: actWords[ai++] });
                  }
                }
              }
              return result;
            };

            // Find best partial match for a sentence in actual text
            // Uses proportional positioning: sentence N of M searches in the Nth region of actual text
            const findBestPartialMatch = (sentence, sentenceIdx, actualText, allSentences) => {
              if (!actualText) return null;
              const words = sentence.split(/\s+/);
              if (words.length === 0) return null;

              const actWords = actualText.split(/\s+/);
              const numSentences = allSentences.length;

              // Calculate the proportional region for this sentence
              const wordsPerSentence = actWords.length / numSentences;
              const expectedCenter = (sentenceIdx + 0.5) * wordsPerSentence;
              const baseRadius = Math.max(wordsPerSentence * 2, words.length + 10);

              let bestMatch = null;
              let bestScore = 0;

              // Define search region
              const searchStart = Math.max(0, Math.floor(expectedCenter - baseRadius));
              const searchEnd = Math.min(actWords.length, Math.ceil(expectedCenter + baseRadius));

              // Pre-compute lowercase sentence
              const sentenceLower = sentence.toLowerCase();
              const sentenceWordsArr = sentenceLower.split(/\s+/);
              const sentenceWordSet = new Set(sentenceWordsArr);

              // Try the most likely window size first, then nearby sizes
              const windowSizes = [words.length, words.length + 1, words.length - 1, words.length + 2, words.length - 2, words.length + 3];

              for (const windowSize of windowSizes) {
                if (windowSize < 1) continue;

                for (let i = searchStart; i <= searchEnd - windowSize; i++) {
                  const windowWords = actWords.slice(i, i + windowSize);

                  // Quick check: require at least one word to be similar to expected
                  const firstWord = windowWords[0].toLowerCase();
                  const lastWord = windowWords[windowWords.length - 1].toLowerCase();
                  const firstSimilar = sentenceWordsArr.some(sw => wordsAreSimilar(sw, firstWord));
                  const lastSimilar = sentenceWordsArr.some(sw => wordsAreSimilar(sw, lastWord));
                  if (!firstSimilar && !lastSimilar) {
                    continue;
                  }

                  const window = windowWords.join(' ');
                  const dist = levenshtein(sentenceLower, window.toLowerCase());
                  const score = 1 - (dist / Math.max(sentence.length, window.length));

                  // Mild position preference
                  const centerDist = Math.abs(i + windowWords.length / 2 - expectedCenter);
                  const positionBonus = 1 - (centerDist / actWords.length) * 0.1;
                  const adjustedScore = score * positionBonus;

                  if (adjustedScore > bestScore && score > 0.5) {
                    bestScore = adjustedScore;
                    bestMatch = {
                      text: window,
                      start: i,
                      end: i + windowWords.length,
                      editDistance: dist,
                      similarity: score
                    };
                  }
                }

                // Early exit if we found a very good match
                if (bestScore > 0.9) break;
              }

              // If no match in region, try full text with higher threshold
              if (!bestMatch) {
                for (const windowSize of windowSizes) {
                  if (windowSize < 1) continue;

                  for (let i = 0; i <= actWords.length - windowSize; i++) {
                    const windowWords = actWords.slice(i, i + windowSize);
                    const window = windowWords.join(' ');
                    const dist = levenshtein(sentenceLower, window.toLowerCase());
                    const score = 1 - (dist / Math.max(sentence.length, window.length));

                    if (score > bestScore && score > 0.7) {
                      bestScore = score;
                      bestMatch = {
                        text: window,
                        start: i,
                        end: i + windowWords.length,
                        editDistance: dist,
                        similarity: score
                      };
                    }
                  }

                  if (bestScore > 0.9) break;
                }
              }

              // Post-process: trim leading/trailing words that clearly belong to OTHER sentences
              if (bestMatch) {
                const sentenceWordsArr = sentenceLower.split(/\s+/);

                // Build set of words from other sentences
                const otherSentenceWords = new Set();
                for (let i = 0; i < allSentences.length; i++) {
                  if (i === sentenceIdx) continue;
                  for (const w of allSentences[i].toLowerCase().split(/\s+/)) {
                    otherSentenceWords.add(w);
                  }
                }

                // Check if word is close to expected sentence (using heuristic similarity)
                const isCloseToExpected = (word) => {
                  const w = word.toLowerCase();
                  return sentenceWordsArr.some(sw => wordsAreSimilar(sw, w));
                };

                // Check if word clearly belongs to another sentence (exact match only)
                const belongsToOther = (word) => otherSentenceWords.has(word.toLowerCase());

                let matchWords = bestMatch.text.split(/\s+/);

                // Only trim if word belongs to another sentence AND is not close to expected
                while (matchWords.length > 0 && belongsToOther(matchWords[0]) && !isCloseToExpected(matchWords[0])) {
                  matchWords.shift();
                  bestMatch.start++;
                }

                while (matchWords.length > 0 && belongsToOther(matchWords[matchWords.length - 1]) && !isCloseToExpected(matchWords[matchWords.length - 1])) {
                  matchWords.pop();
                  bestMatch.end--;
                }

                if (matchWords.length === 0) {
                  return null;
                }

                // Recalculate similarity after trimming
                bestMatch.text = matchWords.join(' ');
                bestMatch.editDistance = levenshtein(sentenceLower, bestMatch.text.toLowerCase());
                bestMatch.similarity = 1 - (bestMatch.editDistance / Math.max(sentence.length, bestMatch.text.length));

                if (bestMatch.similarity < 0.5) {
                  return null;
                }
              }

              // Reject if another sentence is a clearly better match
              if (bestMatch) {
                const matchedText = bestMatch.text.toLowerCase();
                const ourSimilarity = bestMatch.similarity;

                for (let i = 0; i < allSentences.length; i++) {
                  if (i === sentenceIdx) continue;
                  const otherSentence = allSentences[i].toLowerCase();
                  const otherDist = levenshtein(otherSentence, matchedText);
                  const otherSimilarity = 1 - (otherDist / Math.max(otherSentence.length, matchedText.length));

                  if (otherSimilarity > ourSimilarity + 0.05) {
                    return null;
                  }
                }
              }

              return bestMatch;
            };

            // Helper to create a word span with optional timestamp superscript
            const createWordSpan = (wordText, className, title, timestamp) => {
              const span = document.createElement('span');
              if (className) span.className = className;
              if (title) span.title = title;
              span.textContent = wordText;
              if (timestamp !== null && timestamp !== undefined) {
                const sup = document.createElement('sup');
                sup.className = 'word-timestamp';
                sup.textContent = timestamp.toFixed(2);
                span.appendChild(sup);
              }
              return span;
            };

            // Helper function to build a transcript comparison dropdown
            const buildComparisonDropdown = (title, actualText, actualLabel, isOpen, timedWords) => {
              const dropdown = document.createElement('details');
              dropdown.className = 'streaming-dropdown';
              dropdown.open = isOpen;
              const summary = document.createElement('summary');
              summary.textContent = title;
              dropdown.appendChild(summary);

              const content = document.createElement('div');
              content.className = 'streaming-dropdown-content';

              // Build matches data first to compute statistics
              const matchData = [];
              const matchedIndices = new Set();

              if (actualText && expectedSentences.length > 0) {
                expectedSentences.forEach((sentence, idx) => {
                  const pos = actualText.indexOf(sentence);
                  if (pos !== -1) {
                    matchData.push({ idx, sentence, pos, matched: true });
                    matchedIndices.add(idx);
                  }
                });
              }

              // Check if matches are in order
              const matchPositions = matchData.map(m => m.pos);
              const isOrdered = matchPositions.every((pos, i) => i === 0 || pos > matchPositions[i-1]);
              const matchCount = matchData.length;
              const totalSentences = expectedSentences.length;
              const matchPercent = totalSentences > 0 ? Math.round((matchCount / totalSentences) * 100) : 0;

              // Find unmatched sentences
              const unmatchedSentences = expectedSentences
                .map((s, i) => ({ sentence: s, idx: i }))
                .filter(s => !matchedIndices.has(s.idx));

              // Pre-process partial matches to get divergence stats
              const divergenceStats = { missingStart: 0, missingEnd: 0, substitution: 0, extraWords: 0, other: 0, noMatch: 0 };
              const partialMatchData = [];

              unmatchedSentences.forEach(({ sentence, idx }) => {
                const otherSentences = expectedSentences.filter((_, i) => i !== idx);
                const partial = findBestPartialMatch(sentence, idx, actualText, expectedSentences);

                if (partial) {
                  let cleanedText = partial.text;
                  for (const other of otherSentences) {
                    cleanedText = cleanedText.split(other).join('').replace(/\s+/g, ' ').trim();
                  }

                  const expectedWords = sentence.toLowerCase().split(/\s+/);
                  const actualWords = cleanedText.toLowerCase().split(/\s+/);
                  const actualJoined = actualWords.join(' ');
                  const expectedJoined = expectedWords.join(' ');

                  let divergenceType = 'other';
                  if (expectedJoined.endsWith(actualJoined) && actualWords.length < expectedWords.length) {
                    divergenceType = 'missingStart';
                  } else if (expectedJoined.startsWith(actualJoined) && actualWords.length < expectedWords.length) {
                    divergenceType = 'missingEnd';
                  } else if (actualWords.length === expectedWords.length) {
                    divergenceType = 'substitution';
                  } else if (actualWords.length > expectedWords.length) {
                    divergenceType = 'extraWords';
                  }

                  divergenceStats[divergenceType]++;
                  partialMatchData.push({ sentence, idx, partial, cleanedText, divergenceType });
                } else {
                  divergenceStats.noMatch++;
                  partialMatchData.push({ sentence, idx, partial: null, cleanedText: null, divergenceType: null });
                }
              });

              const partialCount = partialMatchData.filter(p => p.partial).length;
              const noMatchCount = divergenceStats.noMatch;

              // === Test Matrix ===
              const matrixDiv = document.createElement('div');
              matrixDiv.className = 'comparison-matrix';
              matrixDiv.innerHTML = `
                <div class="matrix-row">
                  <span class="matrix-item">
                    <span class="matrix-label">Ordered:</span>
                    <span class="matrix-value ${isOrdered && matchCount > 0 ? 'pass' : 'fail'}">${isOrdered && matchCount > 0 ? '✓' : '✗'}</span>
                  </span>
                  <span class="matrix-item">
                    <span class="matrix-label">Exact:</span>
                    <span class="matrix-value ${matchPercent === 100 ? 'pass' : matchPercent >= 50 ? 'warn' : 'fail'}">${matchCount}/${totalSentences} (${matchPercent}%)</span>
                  </span>
                  ${partialCount > 0 ? `
                  <span class="matrix-item">
                    <span class="matrix-label">Partial:</span>
                    <span class="matrix-value warn">${partialCount}/${totalSentences} (${Math.round(partialCount/totalSentences*100)}%)</span>
                  </span>
                  ` : ''}
                  ${noMatchCount > 0 ? `
                  <span class="matrix-item">
                    <span class="matrix-label">No match:</span>
                    <span class="matrix-value fail">${noMatchCount}/${totalSentences} (${Math.round(noMatchCount/totalSentences*100)}%)</span>
                  </span>
                  ` : ''}
                </div>
                ${partialCount > 0 ? `
                <div class="matrix-row matrix-divergence-breakdown">
                  ${divergenceStats.missingStart > 0 ? `<span class="matrix-item"><span class="matrix-label">Truncated start:</span><span class="matrix-value">${divergenceStats.missingStart} (${Math.round(divergenceStats.missingStart/totalSentences*100)}%)</span></span>` : ''}
                  ${divergenceStats.missingEnd > 0 ? `<span class="matrix-item"><span class="matrix-label">Truncated end:</span><span class="matrix-value">${divergenceStats.missingEnd} (${Math.round(divergenceStats.missingEnd/totalSentences*100)}%)</span></span>` : ''}
                  ${divergenceStats.substitution > 0 ? `<span class="matrix-item"><span class="matrix-label">Word substitution:</span><span class="matrix-value">${divergenceStats.substitution} (${Math.round(divergenceStats.substitution/totalSentences*100)}%)</span></span>` : ''}
                  ${divergenceStats.extraWords > 0 ? `<span class="matrix-item"><span class="matrix-label">Extra words:</span><span class="matrix-value">${divergenceStats.extraWords} (${Math.round(divergenceStats.extraWords/totalSentences*100)}%)</span></span>` : ''}
                  ${divergenceStats.other > 0 ? `<span class="matrix-item"><span class="matrix-label">Other:</span><span class="matrix-value">${divergenceStats.other} (${Math.round(divergenceStats.other/totalSentences*100)}%)</span></span>` : ''}
                </div>
                ` : ''}
              `;
              content.appendChild(matrixDiv);

              // === Failed Sentences Analysis ===
              if (partialMatchData.length > 0) {
                const failedDiv = document.createElement('div');
                failedDiv.className = 'failed-sentences';

                // Legend
                const legend = document.createElement('div');
                legend.className = 'diff-legend-inline';
                legend.innerHTML = `
                  <span class="legend-title">Key:</span>
                  <span class="legend-item"><span class="legend-swatch legend-extra"></span> Extra word in actual</span>
                `;
                failedDiv.appendChild(legend);

                const failedList = document.createElement('div');
                failedList.className = 'failed-list';

                // Sort by index for consistent display order
                partialMatchData.sort((a, b) => a.idx - b.idx);

                partialMatchData.forEach(({ sentence, idx, partial, cleanedText, divergenceType }) => {
                  const item = document.createElement('div');
                  item.className = 'failed-item';

                  const header = document.createElement('div');
                  header.className = 'failed-header';
                  header.innerHTML = `
                    <span class="sentence-num" style="background-color: ${sentenceColors[idx % sentenceColors.length]}">
                      #${idx + 1}
                    </span>
                    <span class="failed-expected">${escapeHtml(sentence)}</span>
                  `;
                  item.appendChild(header);

                  if (partial && cleanedText) {
                    const analysis = document.createElement('div');
                    analysis.className = 'failed-analysis';

                    // Recalculate edit distance on cleaned text
                    const cleanedDist = levenshtein(sentence.toLowerCase(), cleanedText.toLowerCase());
                    const cleanedSim = cleanedText.length > 0
                      ? 1 - (cleanedDist / Math.max(sentence.length, cleanedText.length))
                      : 0;

                    const divergenceLabels = {
                      missingStart: 'MISSING START',
                      missingEnd: 'MISSING END',
                      substitution: 'SUBSTITUTION',
                      extraWords: 'EXTRA WORDS',
                      other: ''
                    };
                    const divergenceLabel = divergenceLabels[divergenceType] || '';

                    // Build actual line with color coding for differences
                    const diffResult = wordDiff(sentence, cleanedText, []);
                    const actualHtml = diffResult
                      .filter(d => d.type !== 'del') // Only show what's in actual
                      .map(d => {
                        if (d.type === 'eq') return `<span class="diff-actual-eq">${escapeHtml(d.word)}</span>`;
                        if (d.type === 'add') return `<span class="diff-actual-extra">${escapeHtml(d.word)}</span>`;
                        return '';
                      }).join(' ');

                    // Find missing words
                    const missingWords = diffResult.filter(d => d.type === 'del').map(d => d.word);

                    analysis.innerHTML = `
                      <div class="partial-match-info">
                        <span class="similarity">${Math.round(cleanedSim * 100)}% similar</span>
                        ${divergenceLabel ? `<span class="divergence-type divergence-${divergenceType}">${divergenceLabel}</span>` : ''}
                      </div>
                      <div class="diff-comparison">
                        <div class="diff-row">
                          <span class="diff-label">Expected:</span>
                          <span class="diff-text diff-expected-text">${escapeHtml(sentence)}</span>
                        </div>
                        <div class="diff-row">
                          <span class="diff-label">Actual:</span>
                          <span class="diff-text diff-actual-text">${actualHtml || '<em class="empty-actual">(empty)</em>'}</span>
                        </div>
                        ${missingWords.length > 0 ? `
                        <div class="diff-row diff-missing-row">
                          <span class="diff-label">Missing:</span>
                          <span class="diff-text diff-missing-text">${missingWords.map(w => escapeHtml(w)).join(', ')}</span>
                        </div>
                        ` : ''}
                      </div>
                    `;
                    item.appendChild(analysis);
                  } else {
                    const noMatch = document.createElement('div');
                    noMatch.className = 'no-partial-match';
                    noMatch.textContent = 'No partial match found in actual text';
                    item.appendChild(noMatch);
                  }

                  failedList.appendChild(item);
                });

                failedDiv.appendChild(failedList);
                content.appendChild(failedDiv);
              }

              // === Transcript Comparison ===
              const comparisonDiv = document.createElement('div');
              comparisonDiv.className = 'two-column-transcript';

              // Header row
              const headerRow = document.createElement('div');
              headerRow.className = 'transcript-columns-header';

              // Expected header with copy button
              const expectedHeader = document.createElement('span');
              expectedHeader.className = 'col-header expected-header';
              expectedHeader.innerHTML = 'EXPECTED <button class="copy-btn copy-btn-small" title="Copy expected text">Copy</button>';
              expectedHeader.querySelector('.copy-btn').addEventListener('click', (e) => {
                e.stopPropagation();
                navigator.clipboard.writeText(td.expected || '').then(() => {
                  const btn = e.target;
                  btn.textContent = 'Copied!';
                  setTimeout(() => btn.textContent = 'Copy', 1500);
                });
              });
              headerRow.appendChild(expectedHeader);

              // Actual header with copy button
              const actualHeader = document.createElement('span');
              actualHeader.className = 'col-header actual-header';
              actualHeader.innerHTML = `${actualLabel} <button class="copy-btn copy-btn-small" title="Copy ${actualLabel.toLowerCase()} text">Copy</button>`;
              actualHeader.querySelector('.copy-btn').addEventListener('click', (e) => {
                e.stopPropagation();
                navigator.clipboard.writeText(actualText || '').then(() => {
                  const btn = e.target;
                  btn.textContent = 'Copied!';
                  setTimeout(() => btn.textContent = 'Copy', 1500);
                });
              });
              headerRow.appendChild(actualHeader);

              comparisonDiv.appendChild(headerRow);

              // Content row with sentence highlighting
              const row = document.createElement('div');
              row.className = 'transcript-columns-row';

              // Expected column - highlight each sentence with its color
              const expCol = document.createElement('div');
              expCol.className = 'transcript-col expected-col';
              expectedSentences.forEach((sentence, idx) => {
                const span = document.createElement('span');
                span.className = 'sentence-highlight';
                if (!matchedIndices.has(idx)) span.className += ' unmatched';
                span.style.backgroundColor = sentenceColors[idx % sentenceColors.length];
                span.textContent = sentence;
                span.title = `Sentence ${idx + 1}${matchedIndices.has(idx) ? ' (matched)' : ' (unmatched)'}`;
                expCol.appendChild(span);
                if (idx < expectedSentences.length - 1) {
                  expCol.appendChild(document.createTextNode(' '));
                }
              });
              row.appendChild(expCol);

              // Actual column - find and highlight exact sentence matches
              const actCol = document.createElement('div');
              actCol.className = 'transcript-col actual-col';

              if (actualText) {
                // Build a list of matches with their positions
                const matches = [];
                expectedSentences.forEach((sentence, idx) => {
                  let pos = 0;
                  while ((pos = actualText.indexOf(sentence, pos)) !== -1) {
                    matches.push({
                      start: pos,
                      end: pos + sentence.length,
                      sentence,
                      colorIdx: idx
                    });
                    pos += sentence.length;
                  }
                });

                // Sort by start position
                matches.sort((a, b) => a.start - b.start);

                // Remove overlapping matches (keep earliest)
                const nonOverlapping = [];
                let lastEnd = 0;
                for (const m of matches) {
                  if (m.start >= lastEnd) {
                    nonOverlapping.push(m);
                    lastEnd = m.end;
                  }
                }

                // Build the actual column with highlights
                // Track word index for timestamp lookup
                let wordIdx = 0;
                const getTimestamp = () => {
                  if (timedWords && timedWords[wordIdx]) {
                    return timedWords[wordIdx++].start;
                  }
                  wordIdx++;
                  return null;
                };

                let cursor = 0;
                for (const m of nonOverlapping) {
                  if (cursor < m.start) {
                    const beforeText = actualText.substring(cursor, m.start);
                    const words = beforeText.split(/(\s+)/);
                    words.forEach(part => {
                      if (/\s+/.test(part)) {
                        actCol.appendChild(document.createTextNode(part));
                      } else if (part) {
                        const cleanWord = part.toLowerCase().replace(/[.,!?;:'"]/g, '');
                        const isExtra = !expectedWords.has(cleanWord);
                        const timestamp = getTimestamp();
                        const span = createWordSpan(
                          part,
                          isExtra ? 'extra-word' : null,
                          isExtra ? 'Extra word (not in expected)' : null,
                          timestamp
                        );
                        actCol.appendChild(span);
                      }
                    });
                  }
                  // For matched sentences, render word-by-word to include timestamps
                  const sentenceWords = m.sentence.split(/(\s+)/);
                  const sentenceSpan = document.createElement('span');
                  sentenceSpan.className = 'sentence-highlight sentence-match';
                  sentenceSpan.style.backgroundColor = sentenceColors[m.colorIdx % sentenceColors.length];
                  sentenceSpan.title = `Matched sentence ${m.colorIdx + 1}`;
                  sentenceWords.forEach(part => {
                    if (/\s+/.test(part)) {
                      sentenceSpan.appendChild(document.createTextNode(part));
                    } else if (part) {
                      const timestamp = getTimestamp();
                      if (timestamp !== null) {
                        const wordSpan = document.createElement('span');
                        wordSpan.textContent = part;
                        const sup = document.createElement('sup');
                        sup.className = 'word-timestamp';
                        sup.textContent = timestamp.toFixed(2);
                        wordSpan.appendChild(sup);
                        sentenceSpan.appendChild(wordSpan);
                      } else {
                        sentenceSpan.appendChild(document.createTextNode(part));
                      }
                    }
                  });
                  actCol.appendChild(sentenceSpan);
                  cursor = m.end;
                }
                if (cursor < actualText.length) {
                  const afterText = actualText.substring(cursor);
                  const words = afterText.split(/(\s+)/);
                  words.forEach(part => {
                    if (/\s+/.test(part)) {
                      actCol.appendChild(document.createTextNode(part));
                    } else if (part) {
                      const cleanWord = part.toLowerCase().replace(/[.,!?;:'"]/g, '');
                      const isExtra = !expectedWords.has(cleanWord);
                      const timestamp = getTimestamp();
                      const span = createWordSpan(
                        part,
                        isExtra ? 'extra-word' : null,
                        isExtra ? 'Extra word (not in expected)' : null,
                        timestamp
                      );
                      actCol.appendChild(span);
                    }
                  });
                }
              }
              row.appendChild(actCol);

              comparisonDiv.appendChild(row);
              content.appendChild(comparisonDiv);
              dropdown.appendChild(content);
              return dropdown;
            };

            // === Interim Results Comparison Dropdown ===
            if (td.interim_transcript) {
              itemContent.appendChild(
                buildComparisonDropdown('Interim Results Comparison', td.interim_transcript, 'INTERIM', true, null)
              );
            }

            // === Final Results Comparison Dropdown ===
            itemContent.appendChild(
              buildComparisonDropdown('Final Results Comparison', td.transcript || '', 'FINAL', true, td.timed_words)
            );

            // === Latency Timeline Dropdown ===
            if (Array.isArray(td.timed_segments) && td.timed_segments.length > 0) {
              const interims = td.timed_segments.filter(s => !s.is_final);
              const finals = td.timed_segments.filter(s => s.is_final);
              const maxTime = Math.max(...td.timed_segments.map(s => s.time_ms));

              if (maxTime > 0) {
                const chartDropdown = document.createElement('details');
                chartDropdown.className = 'streaming-dropdown';
                chartDropdown.open = true;
                const chartSummary = document.createElement('summary');
                chartSummary.textContent = `Latency Timeline (${interims.length} interim, ${finals.length} final) - ${(maxTime/1000).toFixed(1)}s`;
                chartDropdown.appendChild(chartSummary);

                const chartSection = document.createElement('div');
                chartSection.className = 'latency-chart-section';

                // Scroll container for horizontal scrolling
                const scrollContainer = document.createElement('div');
                scrollContainer.className = 'latency-scroll-container';

                const chartContainer = document.createElement('div');
                chartContainer.className = 'latency-chart';

                // Scale: 100px per second
                const pxPerSecond = 100;
                const trackWidth = (maxTime / 1000) * pxPerSecond;
                chartContainer.style.width = (trackWidth + 60) + 'px';

                // Interim row
                const interimRow = document.createElement('div');
                interimRow.className = 'latency-row';
                const interimLabel = document.createElement('span');
                interimLabel.className = 'latency-row-label interim-label';
                interimLabel.textContent = 'Interim';
                interimRow.appendChild(interimLabel);
                const interimTrack = document.createElement('div');
                interimTrack.className = 'latency-track';
                interimTrack.style.width = trackWidth + 'px';
                interims.forEach((seg, idx) => {
                  const px = (seg.time_ms / 1000) * pxPerSecond;
                  const marker = document.createElement('div');
                  marker.className = 'latency-marker interim-marker';
                  marker.style.left = px + 'px';
                  marker.title = `Interim ${idx + 1}: ${(seg.time_ms / 1000).toFixed(2)}s\n${seg.text.substring(0, 80)}${seg.text.length > 80 ? '...' : ''}`;
                  interimTrack.appendChild(marker);
                });
                interimRow.appendChild(interimTrack);
                chartContainer.appendChild(interimRow);

                // Final row
                const finalRow = document.createElement('div');
                finalRow.className = 'latency-row';
                const finalLabel = document.createElement('span');
                finalLabel.className = 'latency-row-label final-label';
                finalLabel.textContent = 'Final';
                finalRow.appendChild(finalLabel);
                const finalTrack = document.createElement('div');
                finalTrack.className = 'latency-track';
                finalTrack.style.width = trackWidth + 'px';
                finals.forEach((seg, idx) => {
                  const px = (seg.time_ms / 1000) * pxPerSecond;
                  const marker = document.createElement('div');
                  marker.className = 'latency-marker final-marker';
                  marker.style.left = px + 'px';
                  marker.title = `Final ${idx + 1}: ${(seg.time_ms / 1000).toFixed(2)}s\n${seg.text}`;
                  finalTrack.appendChild(marker);
                });
                finalRow.appendChild(finalTrack);
                chartContainer.appendChild(finalRow);

                // Time axis
                const axisRow = document.createElement('div');
                axisRow.className = 'latency-axis';
                const axisPad = document.createElement('span');
                axisPad.className = 'latency-row-label';
                axisPad.textContent = '';
                axisRow.appendChild(axisPad);
                const axisTrack = document.createElement('div');
                axisTrack.className = 'latency-axis-track';
                axisTrack.style.width = trackWidth + 'px';
                const tickInterval = maxTime > 30000 ? 5 : 1;
                for (let s = 0; s <= Math.ceil(maxTime / 1000); s += tickInterval) {
                  const tick = document.createElement('span');
                  tick.className = 'latency-tick';
                  tick.style.left = (s * pxPerSecond) + 'px';
                  tick.textContent = s + 's';
                  axisTrack.appendChild(tick);
                }
                axisRow.appendChild(axisTrack);
                chartContainer.appendChild(axisRow);

                // Text labels - offset to prevent overlap, show only delta text for interims
                const textSection = document.createElement('div');
                textSection.className = 'latency-text-section';
                textSection.style.width = (trackWidth + 200) + 'px';

                const allSegs = [...td.timed_segments].sort((a, b) => a.time_ms - b.time_ms);
                const labelWidth = 12;
                let nextAvailableX = 0;
                let chartAccumulatedFinals = '';

                allSegs.forEach((seg) => {
                  let px = (seg.time_ms / 1000) * pxPerSecond;
                  if (px < nextAvailableX) px = nextAvailableX;
                  nextAvailableX = px + labelWidth;

                  // Calculate delta text for interims
                  let displayText = seg.text;
                  if (!seg.is_final && chartAccumulatedFinals) {
                    const segLower = seg.text.toLowerCase();
                    const accLower = chartAccumulatedFinals.toLowerCase();
                    if (segLower.startsWith(accLower)) {
                      displayText = seg.text.substring(chartAccumulatedFinals.length).trim();
                    }
                    if (!displayText) displayText = '...';
                  }

                  const item = document.createElement('div');
                  item.className = 'latency-text-item';
                  item.style.left = px + 'px';

                  const lineClass = seg.is_final ? 'final-line' : 'interim-line';
                  const textClass = seg.is_final ? 'final-text' : 'interim-text';

                  const line = document.createElement('div');
                  line.className = 'latency-text-line ' + lineClass;
                  line.style.height = '20px';
                  item.appendChild(line);

                  const label = document.createElement('span');
                  label.className = 'latency-text-label ' + textClass;
                  const typePrefix = seg.is_final ? 'F: ' : 'I: ';
                  label.textContent = typePrefix + displayText;
                  label.title = `${seg.is_final ? 'Final' : 'Interim'} @ ${(seg.time_ms/1000).toFixed(2)}s\n${seg.text}`;
                  item.appendChild(label);

                  textSection.appendChild(item);

                  if (seg.is_final) {
                    chartAccumulatedFinals += (chartAccumulatedFinals ? ' ' : '') + seg.text;
                  }
                });

                chartContainer.appendChild(textSection);
                scrollContainer.appendChild(chartContainer);
                chartSection.appendChild(scrollContainer);
                chartDropdown.appendChild(chartSection);
                itemContent.appendChild(chartDropdown);
              }
            }

            // === Timed Results Dropdown ===
            if (Array.isArray(td.timed_segments) && td.timed_segments.length > 0) {
              const timedDropdown = document.createElement('details');
              timedDropdown.className = 'streaming-dropdown';
              timedDropdown.open = true;
              const timedSummary = document.createElement('summary');
              timedSummary.textContent = `Timed Results (${td.timed_segments.length} segments)`;
              timedDropdown.appendChild(timedSummary);

              const timedSection = document.createElement('div');
              timedSection.className = 'timed-segments-section';

              const timedList = document.createElement('div');
              timedList.className = 'timed-segments-list';

              // Track accumulated finals text and last final time
              let accumulatedFinals = '';
              let lastFinalTime = 0;

              td.timed_segments.forEach((seg, idx) => {
                const row = document.createElement('div');
                row.className = 'timed-row ' + (seg.is_final ? 'row-final' : 'row-interim');

                const idxSpan = document.createElement('span');
                idxSpan.className = 'timed-idx';
                idxSpan.textContent = (idx + 1);
                row.appendChild(idxSpan);

                const typeSpan = document.createElement('span');
                typeSpan.className = 'timed-type ' + (seg.is_final ? 'type-final' : 'type-interim');
                typeSpan.textContent = seg.is_final ? 'F' : 'I';
                row.appendChild(typeSpan);

                // Time relative to PREVIOUS final (latency since last finalization)
                // This shows how long after the previous final this result arrived
                const delta = seg.time_ms - lastFinalTime;
                const deltaSpan = document.createElement('span');
                deltaSpan.className = 'timed-delta';
                deltaSpan.textContent = '+' + (delta / 1000).toFixed(2) + 's';
                row.appendChild(deltaSpan);

                // For interims: strip the already-finalized prefix to show only new text
                // For finals: show the final text as-is (it's already just the new portion)
                let displayText = seg.text;
                if (!seg.is_final && accumulatedFinals) {
                  // Strip prefix that matches accumulated finals
                  const segLower = seg.text.toLowerCase();
                  const accLower = accumulatedFinals.toLowerCase();
                  if (segLower.startsWith(accLower)) {
                    displayText = seg.text.substring(accumulatedFinals.length).trim();
                  } else {
                    // Try to find where the new content starts
                    const accWords = accumulatedFinals.split(/\s+/);
                    if (accWords.length >= 3) {
                      const lastWords = accWords.slice(-3).join(' ').toLowerCase();
                      const foundIdx = segLower.indexOf(lastWords);
                      if (foundIdx !== -1) {
                        displayText = seg.text.substring(foundIdx + lastWords.length).trim();
                      }
                    }
                  }
                  if (!displayText) displayText = '(same as previous)';
                }

                const textSpan = document.createElement('span');
                textSpan.className = 'timed-text';
                textSpan.textContent = displayText;
                textSpan.title = seg.text; // Full text in tooltip
                row.appendChild(textSpan);

                timedList.appendChild(row);

                // Update tracking AFTER displaying - so finals show time since PREVIOUS final
                if (seg.is_final) {
                  accumulatedFinals += (accumulatedFinals ? ' ' : '') + seg.text;
                  lastFinalTime = seg.time_ms;
                }
              });

              timedSection.appendChild(timedList);
              timedDropdown.appendChild(timedSection);
              itemContent.appendChild(timedDropdown);
            }
          } else {
            // Non-streaming mode: show expected/actual/diff separately
            // Expected text
            const expLabel = document.createElement('div');
            expLabel.className = 'transcript-label';
            expLabel.textContent = 'Expected:';
            itemContent.appendChild(expLabel);

            const expText = document.createElement('div');
            expText.className = 'transcript-text expected';
            expText.textContent = td.expected || '(empty)';
            itemContent.appendChild(expText);

            // Actual transcript
            const actLabel = document.createElement('div');
            actLabel.className = 'transcript-label';
            actLabel.textContent = 'Actual:';
            itemContent.appendChild(actLabel);

            const actText = document.createElement('div');
            actText.className = 'transcript-text actual';
            actText.textContent = td.transcript || '(empty)';
            itemContent.appendChild(actText);

            // Diff visualization
            if (Array.isArray(td.diff_ops) && td.diff_ops.length > 0 && td.edit_distance > 0) {
              const diffLabel = document.createElement('div');
              diffLabel.className = 'transcript-label';
              diffLabel.textContent = 'Diff:';
              itemContent.appendChild(diffLabel);

              const diffText = document.createElement('div');
              diffText.className = 'transcript-diff';
              const opClassMap = {'=': 'diff-eq', '+': 'diff-add', '-': 'diff-del', '~': 'diff-sub'};
              td.diff_ops.forEach(([op, text]) => {
                const span = document.createElement('span');
                span.className = opClassMap[op] || 'diff-eq';
                span.textContent = text + ' ';
                diffText.appendChild(span);
              });
              itemContent.appendChild(diffText);
            }

            // Timed words visualization (if timestamps are available)
            if (Array.isArray(td.timed_words) && td.timed_words.length > 0) {
              const timedDropdown = document.createElement('details');
              timedDropdown.className = 'timed-words-dropdown';
              timedDropdown.open = true;
              const timedSummary = document.createElement('summary');
              const totalDuration = td.timed_words.length > 0
                ? td.timed_words[td.timed_words.length - 1].end
                : 0;
              timedSummary.textContent = `Word Timestamps (${td.timed_words.length} words, ${totalDuration.toFixed(1)}s)`;
              timedDropdown.appendChild(timedSummary);

              const timedContent = document.createElement('div');
              timedContent.className = 'timed-words-content';

              // Create table for timed words
              const table = document.createElement('table');
              table.className = 'timed-words-table';
              const thead = document.createElement('thead');
              thead.innerHTML = '<tr><th>Start</th><th>End</th><th>Word</th><th>Speaker</th></tr>';
              table.appendChild(thead);

              const tbody = document.createElement('tbody');
              td.timed_words.forEach((w, idx) => {
                const tr = document.createElement('tr');
                tr.innerHTML = `
                  <td class="time-col">${w.start.toFixed(2)}s</td>
                  <td class="time-col">${w.end.toFixed(2)}s</td>
                  <td class="word-col">${w.word}</td>
                  <td class="speaker-col">${w.speaker || '-'}</td>
                `;
                tbody.appendChild(tr);
              });
              table.appendChild(tbody);
              timedContent.appendChild(table);

              timedDropdown.appendChild(timedContent);
              itemContent.appendChild(timedDropdown);
            }
          }

          item.appendChild(itemContent);
          transcriptList.appendChild(item);
        });

        transcriptSection.appendChild(transcriptList);
        card.appendChild(transcriptSection);
      }

      // Internal navigation for regression reports
      const hasRegressionResults = rep.regression_id || (Array.isArray(rep.regression_results) && rep.regression_results.length > 0);
      // Show feature matrix if any standalone feature tests are present (callback, direct_diarize)
      const hasStandaloneFeatures = rep.callback_test || rep.direct_diarize_test;
      const hasRegression = hasRegressionResults || hasStandaloneFeatures;
      const hasTranscripts = Array.isArray(rep.transcript_details) && rep.transcript_details.length > 0;
      // Check for protocol-specific diarized segments
      const hasHttpsDiarized = Array.isArray(rep.https_diarized_segments) && rep.https_diarized_segments.length > 0;
      const hasWssDiarized = Array.isArray(rep.wss_diarized_segments) && rep.wss_diarized_segments.length > 0;
      // Legacy fallback for older reports
      const hasLegacyDiarized = Array.isArray(rep.diarized_segments) && rep.diarized_segments.length > 0;
      const hasDiarizedSegments = hasHttpsDiarized || hasWssDiarized || hasLegacyDiarized;
      const hasDiarization = hasDiarizedSegments || rep.diarize_requested;

      if (hasRegression && (hasTranscripts || hasDiarization)) {
        const internalNav = document.createElement('nav');
        internalNav.className = 'target-internal-nav';
        const navLabel = document.createElement('span');
        navLabel.className = 'internal-nav-label';
        navLabel.textContent = 'Jump to:';
        internalNav.appendChild(navLabel);

        const sections = [
          { id: `${targetId}-regression`, label: 'Regression Matrix', show: hasRegression },
          { id: `${targetId}-transcripts`, label: 'Transcripts', show: hasTranscripts },
          { id: `${targetId}-diarization`, label: 'Diarization', show: hasDiarization },
        ];

        sections.filter(s => s.show).forEach(section => {
          const link = document.createElement('a');
          link.href = `#${section.id}`;
          link.className = 'internal-nav-link';
          link.textContent = section.label;
          link.addEventListener('click', (e) => {
            e.preventDefault();
            const el = document.getElementById(section.id);
            if (el) el.scrollIntoView({ behavior: 'smooth', block: 'start' });
          });
          internalNav.appendChild(link);
        });

        card.appendChild(internalNav);
      }

      // Feature/Regression results table (when regression_results or standalone features are present)
      if (hasRegression) {
        const regressionSection = document.createElement('div');
        regressionSection.className = 'regression-results-section';
        regressionSection.id = `${targetId}-regression`;

        // Header with KSUID
        const regressionHeader = document.createElement('div');
        regressionHeader.className = 'regression-header';
        const regressionTitle = document.createElement('h4');
        // Use different title for standalone feature tests vs full regression
        regressionTitle.textContent = hasRegressionResults ? 'Regression Test Results' : 'Feature Test Results';
        regressionHeader.appendChild(regressionTitle);

        if (rep.regression_id) {
          const ksuidRow = document.createElement('div');
          ksuidRow.className = 'regression-ksuid-row';
          const ksuidLabel = document.createElement('span');
          ksuidLabel.className = 'ksuid-label';
          ksuidLabel.textContent = 'Report ID: ';
          const ksuidValue = document.createElement('code');
          ksuidValue.className = 'ksuid-value';
          ksuidValue.textContent = rep.regression_id;
          const copyBtn = document.createElement('button');
          copyBtn.className = 'copy-btn';
          copyBtn.textContent = 'Copy';
          copyBtn.title = 'Copy KSUID to clipboard';
          copyBtn.addEventListener('click', () => {
            navigator.clipboard.writeText(rep.regression_id).then(() => {
              copyBtn.textContent = 'Copied!';
              setTimeout(() => { copyBtn.textContent = 'Copy'; }, 1500);
            });
          });
          ksuidRow.appendChild(ksuidLabel);
          ksuidRow.appendChild(ksuidValue);
          ksuidRow.appendChild(copyBtn);

          // Show schema version - fallback to "legacy" for old reports
          const versionSpan = document.createElement('span');
          versionSpan.className = 'schema-version';
          if (rep.schema_version) {
            versionSpan.textContent = `v${rep.schema_version}`;
          } else {
            versionSpan.textContent = 'legacy';
            versionSpan.classList.add('legacy');
          }
          ksuidRow.appendChild(versionSpan);

          regressionHeader.appendChild(ksuidRow);

          // Re-run command
          const cmdRow = document.createElement('div');
          cmdRow.className = 'regression-cmd-row';
          const cmdLabel = document.createElement('span');
          cmdLabel.className = 'cmd-label';
          cmdLabel.textContent = 'Re-run against this baseline: ';
          const cmdCode = document.createElement('code');
          cmdCode.className = 'cmd-code';
          const baseCmd = `asr-load --regression --regression-baseline ${rep.regression_id} --url ${escapeHtml(rep.server)}`;
          cmdCode.textContent = baseCmd;
          const cmdCopyBtn = document.createElement('button');
          cmdCopyBtn.className = 'copy-btn';
          cmdCopyBtn.textContent = 'Copy';
          cmdCopyBtn.title = 'Copy command to clipboard';
          cmdCopyBtn.addEventListener('click', () => {
            navigator.clipboard.writeText(baseCmd).then(() => {
              cmdCopyBtn.textContent = 'Copied!';
              setTimeout(() => { cmdCopyBtn.textContent = 'Copy'; }, 1500);
            });
          });
          cmdRow.appendChild(cmdLabel);
          cmdRow.appendChild(cmdCode);
          cmdRow.appendChild(cmdCopyBtn);
          regressionHeader.appendChild(cmdRow);
        }

        // Baseline comparison display (when comparison data is present)
        if (rep.regression_comparison) {
          const cmp = rep.regression_comparison;
          const compSection = document.createElement('div');
          compSection.className = 'comparison-section';

          // Comparison header
          const compHeader = document.createElement('div');
          compHeader.className = 'comparison-header';
          const compTitle = document.createElement('h5');
          compTitle.textContent = 'Baseline Comparison';
          compHeader.appendChild(compTitle);

          // Status badges
          const statusRow = document.createElement('div');
          statusRow.className = 'comparison-status-row';
          statusRow.innerHTML = `
            <span class="comp-label">Baseline:</span>
            <code class="comp-id">${escapeHtml(cmp.baseline_id)}</code>
            <span class="status-badge ${cmp.baseline_passed ? 'pass' : 'fail'}">${cmp.baseline_passed ? 'PASSED' : 'FAILED'}</span>
            <span class="comp-arrow">→</span>
            <span class="comp-label">Current:</span>
            <span class="status-badge ${cmp.current_passed ? 'pass' : 'fail'}">${cmp.current_passed ? 'PASSED' : 'FAILED'}</span>
          `;
          compHeader.appendChild(statusRow);

          // Soundness indicator
          const soundnessRow = document.createElement('div');
          soundnessRow.className = 'soundness-row';
          if (cmp.is_sound) {
            soundnessRow.innerHTML = `
              <span class="soundness-badge sound">&#x2714; SOUND</span>
              <span class="soundness-desc">Results are identical to baseline (deterministic)</span>
            `;
          } else if (cmp.comparison_passed) {
            soundnessRow.innerHTML = `
              <span class="soundness-badge improved">&#x2191; IMPROVED</span>
              <span class="soundness-desc">Some tests now pass that previously failed</span>
            `;
          } else {
            soundnessRow.innerHTML = `
              <span class="soundness-badge unsound">&#x2718; UNSOUND</span>
              <span class="soundness-desc">Test results differ from baseline</span>
            `;
          }
          compHeader.appendChild(soundnessRow);

          // Overall comparison result
          const compResult = document.createElement('div');
          compResult.className = `comparison-result ${cmp.comparison_passed ? 'pass' : 'fail'}`;
          compResult.textContent = cmp.comparison_passed
            ? 'No regressions detected'
            : `${cmp.regressions ? cmp.regressions.length : 0} regression(s) detected`;
          compHeader.appendChild(compResult);

          compSection.appendChild(compHeader);

          // Regressions list
          if (cmp.regressions && cmp.regressions.length > 0) {
            const regList = document.createElement('div');
            regList.className = 'comparison-list regressions';
            const regTitle = document.createElement('div');
            regTitle.className = 'list-title';
            regTitle.innerHTML = `<span class="fail-icon">&#x2718;</span> Regressions (${cmp.regressions.length})`;
            regList.appendChild(regTitle);
            const regItems = document.createElement('ul');
            cmp.regressions.forEach(r => {
              const li = document.createElement('li');
              li.textContent = r;
              regItems.appendChild(li);
            });
            regList.appendChild(regItems);
            compSection.appendChild(regList);
          }

          // Improvements list
          if (cmp.improvements && cmp.improvements.length > 0) {
            const impList = document.createElement('div');
            impList.className = 'comparison-list improvements';
            const impTitle = document.createElement('div');
            impTitle.className = 'list-title';
            impTitle.innerHTML = `<span class="pass-icon">&#x2714;</span> Improvements (${cmp.improvements.length})`;
            impList.appendChild(impTitle);
            const impItems = document.createElement('ul');
            cmp.improvements.forEach(i => {
              const li = document.createElement('li');
              li.textContent = i;
              impItems.appendChild(li);
            });
            impList.appendChild(impItems);
            compSection.appendChild(impList);
          }

          // Matching failures list (tests that consistently fail in both baseline and current)
          if (cmp.matching_failures && cmp.matching_failures.length > 0) {
            const matchList = document.createElement('div');
            matchList.className = 'comparison-list matching-failures';
            const matchTitle = document.createElement('div');
            matchTitle.className = 'list-title';
            matchTitle.innerHTML = `<span class="match-icon">&#x25CF;</span> Consistent Failures (${cmp.matching_failures.length})`;
            matchList.appendChild(matchTitle);
            const matchItems = document.createElement('ul');
            cmp.matching_failures.forEach(m => {
              const li = document.createElement('li');
              li.textContent = m;
              matchItems.appendChild(li);
            });
            matchList.appendChild(matchItems);
            compSection.appendChild(matchList);
          }

          regressionHeader.appendChild(compSection);
        }

        regressionSection.appendChild(regressionHeader);

        // Results table
        if (Array.isArray(rep.regression_results) && rep.regression_results.length > 0) {
          const table = document.createElement('table');
          table.className = 'regression-table';

          // Get unique protocols from results (default to 'https' if not present)
          const protocols = [...new Set(rep.regression_results.map(r => r.protocol || 'https'))].sort();

          // Get unique languages from results
          const languages = [...new Set(rep.regression_results.map(r => r.language))].sort();

          // Get unique combinations (preserving order)
          const seenCombos = new Set();
          const combinations = [];
          rep.regression_results.forEach(r => {
            if (!seenCombos.has(r.combination.name)) {
              seenCombos.add(r.combination.name);
              combinations.push(r.combination);
            }
          });

          // Build lookup map (protocol/combo/lang -> result)
          const resultMap = new Map();
          rep.regression_results.forEach(r => {
            const proto = r.protocol || 'https';
            resultMap.set(`${proto}/${r.combination.name}/${r.language}`, r);
          });

          // Table header - show protocol/language combinations
          const thead = document.createElement('thead');
          const headerRow = document.createElement('tr');
          const comboHeader = document.createElement('th');
          comboHeader.textContent = 'Feature Combination';
          headerRow.appendChild(comboHeader);

          // Create column headers for each protocol/language combo
          protocols.forEach(proto => {
            languages.forEach(lang => {
              const th = document.createElement('th');
              th.innerHTML = `<span class="proto-badge ${proto}">${proto.toUpperCase()}</span><br>${lang}`;
              headerRow.appendChild(th);
            });
          });
          thead.appendChild(headerRow);
          table.appendChild(thead);

          // Table body
          const tbody = document.createElement('tbody');
          combinations.forEach(combo => {
            const row = document.createElement('tr');
            const nameCell = document.createElement('td');
            nameCell.className = 'combo-name';
            nameCell.innerHTML = `<span class="combo-label">${escapeHtml(combo.name)}</span>` +
              `<span class="combo-flags">` +
              `<span class="flag ${combo.timestamps ? 'on' : 'off'}">ts</span>` +
              `<span class="flag ${combo.smart_format ? 'on' : 'off'}">sf</span>` +
              `<span class="flag ${combo.detect_language ? 'on' : 'off'}">dl</span>` +
              `</span>`;
            row.appendChild(nameCell);

            protocols.forEach(proto => {
              languages.forEach(lang => {
                const cell = document.createElement('td');
                cell.className = 'result-cell';
                const result = resultMap.get(`${proto}/${combo.name}/${lang}`);
                if (result) {
                  // Build cell content with icon and subtests
                  let cellHTML = '';
                  if (result.passed) {
                    cellHTML = '<span class="pass-icon">&#x2714;</span>';
                    cell.classList.add('passed');
                  } else {
                    cellHTML = '<span class="fail-icon">&#x2718;</span>';
                    cell.classList.add('failed');
                  }

                  // Show subtests directly in cell
                  if (result.feature_validations && result.feature_validations.length > 0) {
                    const subtests = result.feature_validations
                      .filter(fv => fv.enabled && fv.feature.startsWith('diar:'));
                    if (subtests.length > 0) {
                      cellHTML += '<div class="cell-subtests">';
                      subtests.forEach(fv => {
                        const icon = fv.passed ? '✓' : '✗';
                        const cls = fv.passed ? 'subtest-pass' : 'subtest-fail';
                        // Shorten feature name: diar:wss_word_count -> wss_word_count
                        const shortName = fv.feature.replace('diar:', '');
                        cellHTML += `<div class="subtest ${cls}">${icon} ${escapeHtml(shortName)}</div>`;
                      });
                      cellHTML += '</div>';
                    }
                  }

                  // Show errors directly in cell (no tooltips)
                  if (result.errors && result.errors.length > 0) {
                    cellHTML += '<div class="cell-errors">';
                    result.errors.forEach(err => {
                      cellHTML += `<div class="cell-error">${escapeHtml(err)}</div>`;
                    });
                    cellHTML += '</div>';
                  }

                  cell.innerHTML = cellHTML;
                } else {
                  cell.innerHTML = '<span class="no-data">-</span>';
                }
                row.appendChild(cell);
              });
            });

            tbody.appendChild(row);
          });

          // Direct diarize test row (port 4434 with tensors)
          if (rep.direct_diarize_test) {
            const ddt = rep.direct_diarize_test;
            const directRow = document.createElement('tr');
            directRow.className = 'direct-diarize-row';

            const nameCell = document.createElement('td');
            nameCell.className = 'combo-name';
            nameCell.innerHTML = `<strong>direct_diarize</strong><br><span class="combo-flags">port 4434 service</span>`;
            directRow.appendChild(nameCell);

            // Span across all protocol/language columns
            const resultCell = document.createElement('td');
            resultCell.colSpan = protocols.length * languages.length;
            resultCell.className = 'result-cell';

            let cellHTML = '';
            if (ddt.passed) {
              cellHTML = '<span class="pass-icon">&#x2714;</span>';
              resultCell.classList.add('passed');
            } else {
              cellHTML = '<span class="fail-icon">&#x2718;</span>';
              resultCell.classList.add('failed');
            }
            cellHTML += '<div class="cell-subtests">';
            cellHTML += `<div class="subtest ${ddt.num_speakers >= 2 ? 'subtest-pass' : 'subtest-fail'}">`;
            cellHTML += `${ddt.num_speakers >= 2 ? '✓' : '✗'} speakers: ${ddt.num_speakers}</div>`;
            cellHTML += `<div class="subtest subtest-pass">✓ segments: ${ddt.num_segments}</div>`;
            cellHTML += `<div class="subtest subtest-pass">✓ duration: ${ddt.audio_duration_secs.toFixed(1)}s</div>`;
            if (ddt.error) {
              cellHTML += `<div class="subtest subtest-fail">✗ ${escapeHtml(ddt.error)}</div>`;
            }
            cellHTML += '</div>';
            resultCell.innerHTML = cellHTML;
            directRow.appendChild(resultCell);

            tbody.appendChild(directRow);

            // Add diarization segments dropdown row if segments are available
            if (ddt.segments && ddt.segments.length > 0) {
              const segmentsRow = document.createElement('tr');
              segmentsRow.className = 'diarize-segments-row';

              const emptyCell = document.createElement('td');
              emptyCell.className = 'combo-name';
              segmentsRow.appendChild(emptyCell);

              const segmentsCell = document.createElement('td');
              segmentsCell.colSpan = protocols.length * languages.length;
              segmentsCell.className = 'diarize-segments-cell';

              // Create dropdown for segments
              const segDetails = document.createElement('details');
              segDetails.className = 'diarization-section';

              const segSummary = document.createElement('summary');
              const speakerSet = new Set(ddt.segments.map(s => s.speaker));
              segSummary.innerHTML = `<span class="diar-status success">&#x2714;</span> Diarization Output (${speakerSet.size} speakers, ${ddt.segments.length} segments)`;
              segDetails.appendChild(segSummary);

              const segContent = document.createElement('div');
              segContent.className = 'diarization-content';

              // Speaker colors
              const speakerColors = ['#3b82f6', '#10b981', '#f59e0b', '#8b5cf6', '#ef4444', '#06b6d4', '#ec4899', '#6366f1'];
              const speakerList = Array.from(speakerSet);
              const speakerColorMap = {};
              speakerList.forEach((speaker, idx) => {
                speakerColorMap[speaker] = speakerColors[idx % speakerColors.length];
              });

              // Legend
              const legend = document.createElement('div');
              legend.className = 'diar-legend';
              speakerList.forEach(speaker => {
                const item = document.createElement('span');
                item.className = 'diar-legend-item';
                item.innerHTML = `<span class="diar-legend-color" style="background:${speakerColorMap[speaker]}"></span>${escapeHtml(speaker)}`;
                legend.appendChild(item);
              });
              segContent.appendChild(legend);

              // Segments list with timing
              const segList = document.createElement('div');
              segList.className = 'diar-transcript';
              ddt.segments.forEach(seg => {
                const line = document.createElement('div');
                line.className = 'diar-line';

                const timeSpan = document.createElement('span');
                timeSpan.className = 'diar-time';
                timeSpan.textContent = `[${seg.start.toFixed(1)}s - ${seg.end.toFixed(1)}s]`;
                line.appendChild(timeSpan);

                const speakerSpan = document.createElement('span');
                speakerSpan.className = 'diar-speaker';
                speakerSpan.style.color = speakerColorMap[seg.speaker];
                speakerSpan.textContent = ' ' + seg.speaker;
                line.appendChild(speakerSpan);

                if (seg.text) {
                  const textSpan = document.createElement('span');
                  textSpan.className = 'diar-text';
                  textSpan.textContent = ': ' + seg.text;
                  line.appendChild(textSpan);
                }

                segList.appendChild(line);
              });
              segContent.appendChild(segList);

              segDetails.appendChild(segContent);
              segmentsCell.appendChild(segDetails);
              segmentsRow.appendChild(segmentsCell);
              tbody.appendChild(segmentsRow);
            }
          }

          // Callback test row (when callback was tested)
          if (rep.callback_test) {
            const cbt = rep.callback_test;
            const callbackRow = document.createElement('tr');
            callbackRow.className = 'callback-test-row';

            const nameCell = document.createElement('td');
            nameCell.className = 'combo-name';
            nameCell.innerHTML = `<strong>callback</strong><br><span class="combo-flags">webhook delivery</span>`;
            callbackRow.appendChild(nameCell);

            const resultCell = document.createElement('td');
            resultCell.colSpan = protocols.length * languages.length;
            resultCell.className = 'result-cell';

            let cellHTML = '';
            if (cbt.passed) {
              cellHTML = '<span class="pass-icon">&#x2714;</span>';
              resultCell.classList.add('passed');
            } else {
              cellHTML = '<span class="fail-icon">&#x2718;</span>';
              resultCell.classList.add('failed');
            }
            cellHTML += '<div class="cell-subtests">';
            cellHTML += `<div class="subtest ${cbt.callback_received ? 'subtest-pass' : 'subtest-fail'}">`;
            cellHTML += `${cbt.callback_received ? '✓' : '✗'} received</div>`;
            cellHTML += `<div class="subtest ${cbt.transcript_in_callback ? 'subtest-pass' : 'subtest-fail'}">`;
            cellHTML += `${cbt.transcript_in_callback ? '✓' : '✗'} transcript</div>`;
            if (cbt.latency_ms != null) {
              cellHTML += `<div class="subtest subtest-pass">✓ latency: ${cbt.latency_ms}ms</div>`;
            }
            if (cbt.error) {
              cellHTML += `<div class="subtest subtest-fail">✗ ${escapeHtml(cbt.error)}</div>`;
            }
            cellHTML += '</div>';
            resultCell.innerHTML = cellHTML;
            callbackRow.appendChild(resultCell);

            tbody.appendChild(callbackRow);
          }

          table.appendChild(tbody);

          // Summary row
          let passedCount = rep.regression_results.filter(r => r.passed).length;
          let totalCount = rep.regression_results.length;
          // Include direct diarize in counts
          if (rep.direct_diarize_test) {
            totalCount += 1;
            if (rep.direct_diarize_test.passed) passedCount += 1;
          }
          // Include callback test in counts
          if (rep.callback_test) {
            totalCount += 1;
            if (rep.callback_test.passed) passedCount += 1;
          }
          const failedResults = rep.regression_results.filter(r => !r.passed);
          const summaryDiv = document.createElement('div');
          summaryDiv.className = 'regression-summary';
          if (passedCount === totalCount) {
            summaryDiv.innerHTML = `<span class="summary-pass">All ${totalCount} test sets passed</span>`;
          } else {
            summaryDiv.innerHTML = `<span class="summary-fail">${totalCount - passedCount} of ${totalCount} test sets failed</span>`;
          }
          regressionSection.appendChild(summaryDiv);

          // Failure details dropdown (if there are failures)
          if (failedResults.length > 0) {
            const detailsContainer = document.createElement('details');
            detailsContainer.className = 'failure-details';
            const detailsSummary = document.createElement('summary');
            detailsSummary.textContent = `Show failure details (${failedResults.length})`;
            detailsContainer.appendChild(detailsSummary);

            const detailsList = document.createElement('div');
            detailsList.className = 'failure-list';

            failedResults.forEach(result => {
              const proto = result.protocol || 'https';
              const failItem = document.createElement('div');
              failItem.className = 'failure-item';

              const failHeader = document.createElement('div');
              failHeader.className = 'failure-header';
              failHeader.innerHTML = `<span class="fail-icon">&#x2718;</span> <strong>${proto.toUpperCase()}/${escapeHtml(result.combination.name)}/${escapeHtml(result.language)}</strong>`;
              failItem.appendChild(failHeader);

              const failStats = document.createElement('div');
              failStats.className = 'failure-stats';
              const stats = [];
              stats.push(`${result.successful_requests}/${result.total_requests} requests OK`);
              if (result.edit_distance_mean > 0) {
                stats.push(`edit distance: ${result.edit_distance_mean.toFixed(2)}`);
              }
              failStats.textContent = stats.join(' | ');
              failItem.appendChild(failStats);

              // Feature validations - show ALL subtests with pass/fail indicators
              if (result.feature_validations && result.feature_validations.length > 0) {
                const subtests = result.feature_validations.filter(fv => fv.enabled && fv.feature.startsWith('diar:'));
                if (subtests.length > 0) {
                  const valDiv = document.createElement('div');
                  valDiv.className = 'failure-validations subtests-grid';
                  valDiv.innerHTML = subtests.map(fv => {
                    const statusClass = fv.passed ? 'validation-pass' : 'validation-fail';
                    const icon = fv.passed ? '✓' : '✗';
                    return `<span class="${statusClass}">${icon} ${escapeHtml(fv.feature)}: ${(fv.pass_rate * 100).toFixed(0)}%</span>`;
                  }).join(' ');
                  failItem.appendChild(valDiv);
                }
                // Also show non-diar failed validations
                const otherFailed = result.feature_validations.filter(fv => fv.enabled && !fv.passed && !fv.feature.startsWith('diar:'));
                if (otherFailed.length > 0) {
                  const valDiv = document.createElement('div');
                  valDiv.className = 'failure-validations';
                  valDiv.innerHTML = otherFailed.map(fv =>
                    `<span class="validation-fail">${escapeHtml(fv.feature)}: ${(fv.pass_rate * 100).toFixed(0)}% pass rate</span>`
                  ).join(' ');
                  failItem.appendChild(valDiv);
                }
              }

              // Error messages
              if (result.errors && result.errors.length > 0) {
                const errDiv = document.createElement('div');
                errDiv.className = 'failure-errors';
                result.errors.slice(0, 3).forEach(err => {
                  const errLine = document.createElement('div');
                  errLine.className = 'error-line';
                  errLine.textContent = err;
                  errDiv.appendChild(errLine);
                });
                if (result.errors.length > 3) {
                  const moreErr = document.createElement('div');
                  moreErr.className = 'error-more';
                  moreErr.textContent = `... and ${result.errors.length - 3} more errors`;
                  errDiv.appendChild(moreErr);
                }
                failItem.appendChild(errDiv);
              }

              detailsList.appendChild(failItem);
            });

            detailsContainer.appendChild(detailsList);
            regressionSection.appendChild(detailsContainer);
          }

          regressionSection.appendChild(table);
        } else if (hasStandaloneFeatures) {
          // Show a simplified feature table when no regression_results but standalone features exist
          const table = document.createElement('table');
          table.className = 'regression-table';

          // Table header
          const thead = document.createElement('thead');
          const headerRow = document.createElement('tr');
          const featureHeader = document.createElement('th');
          featureHeader.textContent = 'Feature';
          headerRow.appendChild(featureHeader);
          const resultHeader = document.createElement('th');
          resultHeader.textContent = 'Result';
          headerRow.appendChild(resultHeader);
          thead.appendChild(headerRow);
          table.appendChild(thead);

          // Table body
          const tbody = document.createElement('tbody');

          // Direct diarize test row
          if (rep.direct_diarize_test) {
            const ddt = rep.direct_diarize_test;
            const directRow = document.createElement('tr');
            directRow.className = 'direct-diarize-row';

            const nameCell = document.createElement('td');
            nameCell.className = 'combo-name';
            nameCell.innerHTML = `<strong>direct_diarize</strong><br><span class="combo-flags">port 4434 service</span>`;
            directRow.appendChild(nameCell);

            const resultCell = document.createElement('td');
            resultCell.className = 'result-cell';

            let cellHTML = '';
            if (ddt.passed) {
              cellHTML = '<span class="pass-icon">&#x2714;</span>';
              resultCell.classList.add('passed');
            } else {
              cellHTML = '<span class="fail-icon">&#x2718;</span>';
              resultCell.classList.add('failed');
            }
            cellHTML += '<div class="cell-subtests">';
            cellHTML += `<div class="subtest ${ddt.num_speakers >= 2 ? 'subtest-pass' : 'subtest-fail'}">`;
            cellHTML += `${ddt.num_speakers >= 2 ? '✓' : '✗'} speakers: ${ddt.num_speakers}</div>`;
            cellHTML += `<div class="subtest subtest-pass">✓ segments: ${ddt.num_segments}</div>`;
            cellHTML += `<div class="subtest subtest-pass">✓ duration: ${ddt.audio_duration_secs.toFixed(1)}s</div>`;
            if (ddt.error) {
              cellHTML += `<div class="subtest subtest-fail">✗ ${escapeHtml(ddt.error)}</div>`;
            }
            cellHTML += '</div>';
            resultCell.innerHTML = cellHTML;
            directRow.appendChild(resultCell);

            tbody.appendChild(directRow);
          }

          // Callback test row
          if (rep.callback_test) {
            const cbt = rep.callback_test;
            const callbackRow = document.createElement('tr');
            callbackRow.className = 'callback-test-row';

            const nameCell = document.createElement('td');
            nameCell.className = 'combo-name';
            nameCell.innerHTML = `<strong>callback</strong><br><span class="combo-flags">webhook delivery</span>`;
            callbackRow.appendChild(nameCell);

            const resultCell = document.createElement('td');
            resultCell.className = 'result-cell';

            let cellHTML = '';
            if (cbt.passed) {
              cellHTML = '<span class="pass-icon">&#x2714;</span>';
              resultCell.classList.add('passed');
            } else {
              cellHTML = '<span class="fail-icon">&#x2718;</span>';
              resultCell.classList.add('failed');
            }
            cellHTML += '<div class="cell-subtests">';
            cellHTML += `<div class="subtest ${cbt.callback_received ? 'subtest-pass' : 'subtest-fail'}">`;
            cellHTML += `${cbt.callback_received ? '✓' : '✗'} received</div>`;
            cellHTML += `<div class="subtest ${cbt.transcript_in_callback ? 'subtest-pass' : 'subtest-fail'}">`;
            cellHTML += `${cbt.transcript_in_callback ? '✓' : '✗'} transcript</div>`;
            if (cbt.latency_ms != null) {
              cellHTML += `<div class="subtest subtest-pass">✓ latency: ${cbt.latency_ms}ms</div>`;
            }
            if (cbt.error) {
              cellHTML += `<div class="subtest subtest-fail">✗ ${escapeHtml(cbt.error)}</div>`;
            }
            cellHTML += '</div>';
            resultCell.innerHTML = cellHTML;
            callbackRow.appendChild(resultCell);

            tbody.appendChild(callbackRow);
          }

          table.appendChild(tbody);

          // Summary row
          let passedCount = 0;
          let totalCount = 0;
          if (rep.direct_diarize_test) {
            totalCount += 1;
            if (rep.direct_diarize_test.passed) passedCount += 1;
          }
          if (rep.callback_test) {
            totalCount += 1;
            if (rep.callback_test.passed) passedCount += 1;
          }
          const summaryDiv = document.createElement('div');
          summaryDiv.className = 'regression-summary';
          if (passedCount === totalCount) {
            summaryDiv.innerHTML = `<span class="summary-pass">All ${totalCount} feature test(s) passed</span>`;
          } else {
            summaryDiv.innerHTML = `<span class="summary-fail">${totalCount - passedCount} of ${totalCount} feature test(s) failed</span>`;
          }
          regressionSection.appendChild(summaryDiv);

          regressionSection.appendChild(table);
        }

        card.appendChild(regressionSection);
      }

      // Diarization output (speaker-attributed transcript in separate dropdowns per protocol)
      // Helper to render a diarization dropdown
      const renderDiarDropdown = (segments, label, id) => {
        const diarSection = document.createElement('details');
        diarSection.className = 'diarization-section';
        diarSection.id = id;

        const diarSummary = document.createElement('summary');
        const hasSegments = Array.isArray(segments) && segments.length > 0;

        if (hasSegments) {
          const speakerSet = new Set(segments.map(s => s.speaker));
          diarSummary.innerHTML = `<span class="diar-status success">&#x2714;</span> ${label} (${speakerSet.size} speakers, ${segments.length} segments)`;
        } else {
          diarSummary.innerHTML = `<span class="diar-status failed">&#x2718;</span> ${label} (no speaker segments found)`;
        }
        diarSection.appendChild(diarSummary);

        const diarContent = document.createElement('div');
        diarContent.className = 'diarization-content';

        if (hasSegments) {
          // Color palette for speakers
          const speakerColors = [
            '#3b82f6', // blue
            '#10b981', // green
            '#f59e0b', // amber
            '#8b5cf6', // purple
            '#ef4444', // red
            '#06b6d4', // cyan
            '#ec4899', // pink
            '#6366f1', // indigo
          ];
          const speakerSet = new Set(segments.map(s => s.speaker));
          const speakerList = Array.from(speakerSet);
          const speakerColorMap = {};
          speakerList.forEach((speaker, idx) => {
            speakerColorMap[speaker] = speakerColors[idx % speakerColors.length];
          });

          // Speaker legend
          const legend = document.createElement('div');
          legend.className = 'diar-legend';
          speakerList.forEach(speaker => {
            const item = document.createElement('span');
            item.className = 'diar-legend-item';
            item.innerHTML = `<span class="diar-legend-color" style="background:${speakerColorMap[speaker]}"></span>${escapeHtml(speaker)}`;
            legend.appendChild(item);
          });
          diarContent.appendChild(legend);

          // Transcript with speaker styling
          const transcript = document.createElement('div');
          transcript.className = 'diar-transcript';

          segments.forEach(seg => {
            const line = document.createElement('div');
            line.className = 'diar-line';

            const speakerLabel = document.createElement('span');
            speakerLabel.className = 'diar-speaker';
            speakerLabel.style.color = speakerColorMap[seg.speaker];
            speakerLabel.textContent = seg.speaker + ':';
            line.appendChild(speakerLabel);

            const text = document.createElement('span');
            text.className = 'diar-text';
            text.textContent = ' ' + seg.text;
            line.appendChild(text);

            transcript.appendChild(line);
          });
          diarContent.appendChild(transcript);
        } else {
          // No segments found - show failure message
          const failureMsg = document.createElement('div');
          failureMsg.className = 'diar-failure';
          failureMsg.innerHTML = `
            <p>Diarization was requested but no speaker segments were found in the API response.</p>
            <p class="diar-failure-hint">Possible causes:</p>
            <ul>
              <li>The API did not return speaker information</li>
              <li>The audio may have been too short or unclear</li>
              <li>The diarize parameter may not have been applied correctly</li>
            </ul>
          `;
          diarContent.appendChild(failureMsg);
        }

        diarSection.appendChild(diarContent);
        return diarSection;
      };

      if (hasDiarization) {
        // Container for diarization dropdowns
        const diarContainer = document.createElement('div');
        diarContainer.className = 'diarization-container';
        diarContainer.id = `${targetId}-diarization`;

        // Render HTTPS and WSS dropdowns separately if we have protocol-specific data
        if (hasHttpsDiarized || hasWssDiarized) {
          // Use side-by-side layout when we have both protocols
          const showBoth = (hasHttpsDiarized || rep.diarize_requested) && (hasWssDiarized || rep.diarize_requested);
          if (showBoth) {
            diarContainer.classList.add('diarization-side-by-side');
          }
          // HTTPS diarization dropdown
          if (hasHttpsDiarized || rep.diarize_requested) {
            const httpsDropdown = renderDiarDropdown(
              rep.https_diarized_segments || [],
              'HTTPS',
              `${targetId}-diarization-https`
            );
            diarContainer.appendChild(httpsDropdown);
          }
          // WSS diarization dropdown
          if (hasWssDiarized || rep.diarize_requested) {
            const wssDropdown = renderDiarDropdown(
              rep.wss_diarized_segments || [],
              'WSS',
              `${targetId}-diarization-wss`
            );
            diarContainer.appendChild(wssDropdown);
          }
        } else {
          // Legacy: single diarization dropdown
          const legacyDropdown = renderDiarDropdown(
            rep.diarized_segments || [],
            'Diarization Output',
            `${targetId}-diarization-legacy`
          );
          diarContainer.appendChild(legacyDropdown);
        }

        card.appendChild(diarContainer);
      }

      reportView.appendChild(card);
    });

    // Append deferred sections at the bottom (geography, traceroute)
    if (geoCard) {
      reportView.appendChild(geoCard);
    }
    if (traceCard) {
      reportView.appendChild(traceCard);
    }

    // Build and insert navigation bar after header
    console.log('[nav] navLinks collected:', navLinks.map(l => l.id));
    if (navLinks.length > 0) {
      const navInner = document.createElement('div');
      navInner.className = 'nav-links';

      // Group: non-host links first, then host links
      const sectionLinks = navLinks.filter(l => !l.isHost);
      const hostLinks = navLinks.filter(l => l.isHost);

      const scrollToSection = (id) => {
        const el = document.getElementById(id);
        console.log('[nav] scrollToSection', id, el ? 'found' : 'NOT FOUND');
        if (el) {
          el.scrollIntoView({ behavior: 'smooth', block: 'start' });
        } else {
          // Fallback: try finding by selector
          const fallback = document.querySelector(`[id="${id}"]`);
          console.log('[nav] fallback search', fallback ? 'found' : 'NOT FOUND');
          if (fallback) {
            fallback.scrollIntoView({ behavior: 'smooth', block: 'start' });
          }
        }
      };

      sectionLinks.forEach(link => {
        const a = document.createElement('a');
        a.href = `#${link.id}`;
        a.className = 'nav-link';
        a.textContent = link.label;
        a.addEventListener('click', (e) => {
          e.preventDefault();
          scrollToSection(link.id);
        });
        navInner.appendChild(a);
      });

      if (hostLinks.length > 0) {
        const sep = document.createElement('span');
        sep.className = 'nav-sep';
        sep.textContent = '|';
        navInner.appendChild(sep);

        const hostLabel = document.createElement('span');
        hostLabel.className = 'nav-label';
        hostLabel.textContent = 'Targets:';
        navInner.appendChild(hostLabel);

        hostLinks.forEach(link => {
          const a = document.createElement('a');
          a.href = `#${link.id}`;
          a.className = 'nav-link nav-host';
          a.textContent = link.label;
          a.addEventListener('click', (e) => {
            e.preventDefault();
            scrollToSection(link.id);
          });
          navInner.appendChild(a);
        });
      }

      nav.appendChild(navInner);
      // Insert nav after header
      header.after(nav);
    }
  }

  function escapeHtml(str) {
    const div = document.createElement('div');
    div.textContent = str;
    return div.innerHTML;
  }

  function decodeRunParam() {
    const params = new URLSearchParams(window.location.search);
    return params.get('run');
  }

  async function openRun(runKey) {
    const entry = resolveRunEntry(runKey);
    const dataPath =
      (entry && entry.report_json) ||
      (entry && entry.key && entry.key.endsWith('.json') ? entry.key : null) ||
      runKey;
    const resolved = toAbsoluteUrl(dataPath);
    try {
      setStatus('Loading report...', 'info');
      let doc = state.cache.get(resolved);
      if (!doc) {
        // Check for preloaded report data (from versioned asset loader)
        if (window.PRELOADED_REPORT && window.PRELOADED_REPORT.timestamp === runKey) {
          doc = window.PRELOADED_REPORT;
          window.PRELOADED_REPORT = null; // Clear after use
        } else {
          doc = await fetchJson(resolved);
        }
        state.cache.set(resolved, doc);
      }
      renderReport(doc, entry, resolved);
      const url = new URL(window.location.href);
      url.searchParams.set('run', entry?.timestamp || runKey);
      history.pushState({ run: entry?.timestamp || runKey }, '', url);
      setStatus('');
    } catch (err) {
      console.error(err);
      setStatus(`Unable to load report: ${err.message}`, 'warn');
    }
  }

  async function syncFromUrl() {
    const run = decodeRunParam();
    if (run) {
      await openRun(run);
    } else {
      showIndex();
    }
  }

  function showIndex() {
    setStatus('');
    renderIndex(state.manifest);
  }

  async function init() {
    // Single report mode (used by regression viewer with versioned assets)
    if (window.REGRESSION_REPORT && config.singleReport) {
      try {
        setStatus('');
        // Build JSON URL from report ID for raw link
        const reportId = window.REGRESSION_REPORT.id;
        const jsonUrl = reportId ? `/regression/${reportId}.json` : null;
        renderReport(window.REGRESSION_REPORT, null, jsonUrl);
        // Hide home button in single report mode
        if (homeButton) homeButton.style.display = 'none';
      } catch (err) {
        console.error(err);
        setStatus(`Unable to render report: ${err.message}`, 'warn');
      }
      return;
    }

    try {
      setStatus('Loading manifest...', 'info');
      const data = await fetchJson(manifestUrl);
      state.manifest = Array.isArray(data) ? data : [];
      renderIndex(state.manifest);
      setStatus('');
      await syncFromUrl();
    } catch (err) {
      console.error(err);
      setStatus(`Unable to load manifest: ${err.message}`, 'warn');
    }
  }

  window.addEventListener('popstate', () => {
    syncFromUrl();
  });

  init();
})();
