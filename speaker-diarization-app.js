(() => {
  const root = document.getElementById('speaker-diarization-root') || document.body;
  const manifestUrl = root.dataset?.manifest || '/speaker-diarization/manifest.json';
  const state = { manifest: [], cache: new Map() };

  const html = `
    <div class="app-shell">
      <header class="hero">
        <div>
          <div class="eyebrow">Speaker Diarization</div>
          <h1 id="hero-title">Speaker Boundary Comparison</h1>
          <p id="hero-lede" class="lede">Expected speaker boundaries vs API outputs. Transcript text is intentionally excluded.</p>
        </div>
        <div class="hero-actions">
          <button id="home-btn" class="btn" type="button">All runs</button>
          <a id="raw-link" class="btn ghost hidden" target="_blank" rel="noreferrer">Raw JSON</a>
        </div>
      </header>
      <div id="status" class="status hidden"></div>
      <section id="index-view" class="stack"></section>
      <section id="report-view" class="stack hidden"></section>
    </div>
  `;

  root.innerHTML = html;
  const indexView = root.querySelector('#index-view');
  const reportView = root.querySelector('#report-view');
  const statusEl = root.querySelector('#status');
  const homeBtn = root.querySelector('#home-btn');
  const rawLink = root.querySelector('#raw-link');
  const heroTitle = root.querySelector('#hero-title');
  const heroLede = root.querySelector('#hero-lede');

  const palette = [
    '#38bdf8', '#34d399', '#f59e0b', '#f472b6', '#a78bfa', '#f87171',
    '#22d3ee', '#fb7185', '#4ade80', '#60a5fa', '#facc15', '#c084fc'
  ];

  const params = new URLSearchParams(window.location.search);

  if (homeBtn) {
    homeBtn.addEventListener('click', async () => {
      const url = new URL(window.location.href);
      url.searchParams.delete('run');
      history.pushState({ view: 'index' }, '', url);
      await loadManifest();
      renderIndex();
    });
  }

  function setStatus(msg, kind = 'info') {
    if (!statusEl) return;
    if (!msg) {
      statusEl.className = 'status hidden';
      statusEl.textContent = '';
      return;
    }
    statusEl.className = kind === 'warn' ? 'status warn' : 'status';
    statusEl.textContent = msg;
  }

  function esc(v) {
    return (v ?? '')
      .toString()
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  async function fetchJson(url) {
    const r = await fetch(url, { cache: 'no-store' });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    return await r.json();
  }

  async function loadManifest() {
    try {
      setStatus('Loading manifest...');
      const data = await fetchJson(manifestUrl);
      state.manifest = Array.isArray(data) ? data : [];
      setStatus('');
    } catch (err) {
      console.error(err);
      setStatus(`Failed to load manifest: ${err.message}`, 'warn');
      state.manifest = [];
    }
  }

  function manifestEntryFromRun(runKey) {
    return state.manifest.find((m) => m.timestamp === runKey || m.key === runKey);
  }

  async function openRun(runKey) {
    try {
      setStatus('Loading run...');
      const entry = manifestEntryFromRun(runKey);
      const key = entry?.key || `speaker-diarization/reports/${runKey}.json`;
      const absKey = key.startsWith('/') ? key : `/${key}`;
      const doc = state.cache.get(absKey) || await fetchJson(absKey);
      state.cache.set(absKey, doc);

      const url = new URL(window.location.href);
      url.searchParams.set('run', runKey);
      history.pushState({ view: 'run', runKey }, '', url);

      renderReport(doc, entry, absKey);
      setStatus('');
    } catch (err) {
      console.error(err);
      setStatus(`Failed to load run: ${err.message}`, 'warn');
    }
  }

  function renderIndex() {
    setHeroCopy('unknown');
    reportView.classList.add('hidden');
    indexView.classList.remove('hidden');
    rawLink.classList.add('hidden');
    indexView.innerHTML = '';

    if (!state.manifest.length) {
      indexView.innerHTML = `<article class="card"><p class="muted">No speaker diarization reports found.</p></article>`;
      return;
    }

    state.manifest.forEach((entry) => {
      const card = document.createElement('article');
      card.className = 'card';
      const targets = Array.isArray(entry.targets) ? entry.targets.join(', ') : 'n/a';
      const audioTag = entry.audio_url ? 'available' : 'none';
      card.innerHTML = `
        <div class="card-head">
          <div>
            <div class="eyebrow">Run</div>
            <h2>${esc(entry.timestamp || 'unknown')}</h2>
          </div>
          <button class="btn" type="button">Open</button>
        </div>
        <p class="meta">Targets: ${esc(targets)}</p>
        <p class="meta">Turns: ${esc(entry.turns)} | Seed: ${esc(entry.seed)} | Expected speakers: ${esc(entry.expected_speaker_count)}</p>
        <p class="meta">Audio: ${esc(audioTag)}</p>
        <p class="mono">${esc(entry.command || '')}</p>
      `;
      const btn = card.querySelector('button');
      btn?.addEventListener('click', () => openRun(entry.timestamp || entry.key));
      indexView.appendChild(card);
    });
  }

  function buildSpeakerColorMap(report) {
    const speakers = [];
    (report.expected_boundaries || []).forEach((b) => b?.speaker && speakers.push(b.speaker));
    (report.results || []).forEach((r) => {
      (r.boundaries || []).forEach((b) => b?.speaker && speakers.push(b.speaker));
    });
    const unique = Array.from(new Set(speakers));
    const map = new Map();
    unique.forEach((s, i) => map.set(s, palette[i % palette.length]));
    return map;
  }

  function normalizeBoundary(boundary) {
    const start = Number(boundary?.start_s);
    const endRaw = Number(boundary?.end_s);
    if (!Number.isFinite(start) || !Number.isFinite(endRaw)) return null;
    return {
      ...boundary,
      start_s: start,
      end_s: Math.max(start, endRaw),
      speaker: boundary?.speaker || 'UNKNOWN'
    };
  }

  function mergeContiguousSpeakerBoundariesWithMarkers(boundaries) {
    const ordered = (Array.isArray(boundaries) ? boundaries : [])
      .map(normalizeBoundary)
      .filter(Boolean)
      .sort((a, b) => a.start_s - b.start_s || a.end_s - b.end_s);

    const merged = [];
    const markers = [];

    ordered.forEach((boundary) => {
      const last = merged[merged.length - 1];
      if (last && last.speaker === boundary.speaker) {
        markers.push({
          speaker: boundary.speaker,
          at_s: boundary.start_s
        });
        last.end_s = Math.max(last.end_s, boundary.end_s);
        return;
      }
      merged.push({ ...boundary });
    });

    return { merged, markers };
  }

  function mergeContiguousSpeakerBoundaries(boundaries) {
    return mergeContiguousSpeakerBoundariesWithMarkers(boundaries).merged;
  }

  function canonicalSpeakerLabel(label) {
    return (label || '').toString().trim().toLowerCase();
  }

  function pct(value) {
    return Number.isFinite(value) ? value * 100 : null;
  }

  function formatPct(value, digits = 1) {
    return Number.isFinite(value) ? `${value.toFixed(digits)}%` : 'n/a';
  }

  function formatSeconds(value, digits = 2) {
    return Number.isFinite(value) ? `${value.toFixed(digits)}s` : 'n/a';
  }

  function formatMs(value, digits = 0) {
    return Number.isFinite(value) ? `${value.toFixed(digits)}ms` : 'n/a';
  }

  function boundaryDuration(boundary) {
    const start = Number(boundary?.start_s);
    const end = Number(boundary?.end_s);
    if (!Number.isFinite(start) || !Number.isFinite(end)) return 0;
    return Math.max(0, end - start);
  }

  function totalBoundaryDuration(boundaries) {
    return (Array.isArray(boundaries) ? boundaries : []).reduce((sum, b) => sum + boundaryDuration(b), 0);
  }

  function overlapSeconds(a, b) {
    const start = Math.max(Number(a?.start_s), Number(b?.start_s));
    const end = Math.min(Number(a?.end_s), Number(b?.end_s));
    if (!Number.isFinite(start) || !Number.isFinite(end)) return 0;
    return Math.max(0, end - start);
  }

  function collectSpeakerMeta(boundaries) {
    const canons = [];
    const displayByCanon = new Map();
    (Array.isArray(boundaries) ? boundaries : []).forEach((b) => {
      const canon = canonicalSpeakerLabel(b?.speaker);
      if (!canon) return;
      if (!displayByCanon.has(canon)) {
        displayByCanon.set(canon, b.speaker);
        canons.push(canon);
      }
    });
    const indexByCanon = new Map(canons.map((canon, idx) => [canon, idx]));
    return { canons, displayByCanon, indexByCanon };
  }

  function buildSpeakerOverlapMatrix(expectedBoundaries, predictedBoundaries) {
    const expectedMeta = collectSpeakerMeta(expectedBoundaries);
    const predictedMeta = collectSpeakerMeta(predictedBoundaries);
    const matrix = expectedMeta.canons.map(() => predictedMeta.canons.map(() => 0));

    (Array.isArray(expectedBoundaries) ? expectedBoundaries : []).forEach((e) => {
      const eCanon = canonicalSpeakerLabel(e?.speaker);
      const eIdx = expectedMeta.indexByCanon.get(eCanon);
      if (eIdx === undefined) return;
      (Array.isArray(predictedBoundaries) ? predictedBoundaries : []).forEach((p) => {
        const pCanon = canonicalSpeakerLabel(p?.speaker);
        const pIdx = predictedMeta.indexByCanon.get(pCanon);
        if (pIdx === undefined) return;
        const overlap = overlapSeconds(e, p);
        if (overlap > 0) matrix[eIdx][pIdx] += overlap;
      });
    });

    return { expectedMeta, predictedMeta, matrix };
  }

  function greedyWeightAssignment(matrix) {
    const expectedLen = matrix.length;
    const predictedLen = matrix[0]?.length || 0;
    const assignment = Array(expectedLen).fill(-1);
    const usedExpected = new Set();
    const usedPredicted = new Set();
    const entries = [];
    for (let i = 0; i < expectedLen; i += 1) {
      for (let j = 0; j < predictedLen; j += 1) {
        const value = Number(matrix[i]?.[j] || 0);
        if (value > 0) entries.push({ value, i, j });
      }
    }
    entries.sort((a, b) => b.value - a.value);
    entries.forEach(({ i, j }) => {
      if (usedExpected.has(i) || usedPredicted.has(j)) return;
      assignment[i] = j;
      usedExpected.add(i);
      usedPredicted.add(j);
    });
    return assignment;
  }

  function bestWeightAssignment(matrix) {
    const expectedLen = matrix.length;
    const predictedLen = matrix[0]?.length || 0;
    if (!expectedLen) return [];
    if (!predictedLen) return Array(expectedLen).fill(-1);
    if (predictedLen > 16) return greedyWeightAssignment(matrix);

    const memo = new Map();
    const choice = new Map();

    function solve(i, usedMask) {
      const key = `${i}:${usedMask}`;
      if (memo.has(key)) return memo.get(key);
      if (i >= expectedLen) return 0;
      let bestScore = solve(i + 1, usedMask);
      let bestChoice = -1;
      for (let j = 0; j < predictedLen; j += 1) {
        const bit = 1 << j;
        if ((usedMask & bit) !== 0) continue;
        const score = Number(matrix[i]?.[j] || 0) + solve(i + 1, usedMask | bit);
        if (score > bestScore) {
          bestScore = score;
          bestChoice = j;
        }
      }
      memo.set(key, bestScore);
      choice.set(key, bestChoice);
      return bestScore;
    }

    solve(0, 0);
    const assignment = Array(expectedLen).fill(-1);
    let usedMask = 0;
    for (let i = 0; i < expectedLen; i += 1) {
      const key = `${i}:${usedMask}`;
      const selected = choice.has(key) ? choice.get(key) : -1;
      assignment[i] = Number.isInteger(selected) ? selected : -1;
      if (assignment[i] >= 0) usedMask |= 1 << assignment[i];
    }
    return assignment;
  }

  function mapPredictedToExpectedLabels(overlapData, assignment) {
    const out = new Map();
    overlapData.expectedMeta.canons.forEach((expectedCanon, expectedIdx) => {
      const predictedIdx = assignment[expectedIdx];
      if (!Number.isInteger(predictedIdx) || predictedIdx < 0) return;
      const predictedCanon = overlapData.predictedMeta.canons[predictedIdx];
      if (!predictedCanon) return;
      out.set(predictedCanon, expectedCanon);
    });
    return out;
  }

  function totalOverlapDuration(expectedBoundaries, predictedBoundaries) {
    const expected = Array.isArray(expectedBoundaries) ? expectedBoundaries : [];
    const predicted = Array.isArray(predictedBoundaries) ? predictedBoundaries : [];
    let i = 0;
    let j = 0;
    let total = 0;
    while (i < expected.length && j < predicted.length) {
      const e = expected[i];
      const p = predicted[j];
      total += overlapSeconds(e, p);
      if (Number(e.end_s) <= Number(p.end_s)) {
        i += 1;
      } else {
        j += 1;
      }
    }
    return total;
  }

  function mapAndMergePredictedBoundaries(
    predictedBoundaries,
    predictedToExpected,
    expectedDisplayByCanon
  ) {
    const ordered = (Array.isArray(predictedBoundaries) ? predictedBoundaries : [])
      .map(normalizeBoundary)
      .filter(Boolean)
      .sort((a, b) => a.start_s - b.start_s || a.end_s - b.end_s);
    const merged = [];

    ordered.forEach((boundary) => {
      const predictedCanon = canonicalSpeakerLabel(boundary.speaker);
      const mappedCanon = predictedToExpected.get(predictedCanon) || `__unmapped__:${predictedCanon || 'unknown'}`;
      const mappedSpeaker = expectedDisplayByCanon.get(mappedCanon) || `UNMAPPED:${boundary.speaker}`;
      const mappedBoundary = {
        ...boundary,
        speaker: mappedSpeaker,
        canon_speaker: mappedCanon
      };
      const last = merged[merged.length - 1];
      if (last && last.canon_speaker === mappedBoundary.canon_speaker) {
        last.end_s = Math.max(last.end_s, mappedBoundary.end_s);
      } else {
        merged.push(mappedBoundary);
      }
    });

    return merged;
  }

  function collapseRuns(values) {
    const src = Array.isArray(values) ? values : [];
    const out = [];
    src.forEach((v) => {
      if (!v) return;
      if (!out.length || out[out.length - 1] !== v) out.push(v);
    });
    return out;
  }

  function levenshteinDistance(a, b) {
    const left = Array.isArray(a) ? a : [];
    const right = Array.isArray(b) ? b : [];
    if (!left.length) return right.length;
    if (!right.length) return left.length;

    const prev = new Array(right.length + 1).fill(0);
    const curr = new Array(right.length + 1).fill(0);
    for (let j = 0; j <= right.length; j += 1) prev[j] = j;

    for (let i = 1; i <= left.length; i += 1) {
      curr[0] = i;
      for (let j = 1; j <= right.length; j += 1) {
        const cost = left[i - 1] === right[j - 1] ? 0 : 1;
        curr[j] = Math.min(
          prev[j] + 1,
          curr[j - 1] + 1,
          prev[j - 1] + cost
        );
      }
      for (let j = 0; j <= right.length; j += 1) prev[j] = curr[j];
    }
    return prev[right.length];
  }

  function sequenceAccuracy(expectedSequence, predictedSequence) {
    const expected = Array.isArray(expectedSequence) ? expectedSequence : [];
    const predicted = Array.isArray(predictedSequence) ? predictedSequence : [];
    if (!expected.length && !predicted.length) {
      return { editDistance: 0, maxLength: 0, accuracyPct: 100 };
    }
    const distance = levenshteinDistance(expected, predicted);
    const maxLength = Math.max(expected.length, predicted.length);
    const accuracyPct = maxLength > 0 ? (1 - (distance / maxLength)) * 100 : null;
    return { editDistance: distance, maxLength, accuracyPct };
  }

  function dedupeSortedTimes(times, epsilonS = 0.001) {
    const ordered = [...(Array.isArray(times) ? times : [])]
      .map((v) => Number(v))
      .filter((v) => Number.isFinite(v))
      .sort((a, b) => a - b);
    if (!ordered.length) return [];
    const out = [ordered[0]];
    for (let i = 1; i < ordered.length; i += 1) {
      if (Math.abs(ordered[i] - out[out.length - 1]) > epsilonS) out.push(ordered[i]);
    }
    return out;
  }

  function boundaryTransitionTimes(boundaries) {
    const ordered = Array.isArray(boundaries) ? boundaries : [];
    const times = [];
    for (let i = 0; i < ordered.length - 1; i += 1) {
      const cur = ordered[i];
      const next = ordered[i + 1];
      const curCanon = cur?.canon_speaker || canonicalSpeakerLabel(cur?.speaker);
      const nextCanon = next?.canon_speaker || canonicalSpeakerLabel(next?.speaker);
      if (!curCanon || !nextCanon || curCanon === nextCanon) continue;
      const end = Number(cur?.end_s);
      const startNext = Number(next?.start_s);
      const boundaryTime = Number.isFinite(end)
        ? end
        : (Number.isFinite(startNext) ? startNext : null);
      if (Number.isFinite(boundaryTime)) times.push(Math.max(0, boundaryTime));
    }
    return dedupeSortedTimes(times);
  }

  function matchBoundariesWithinTolerance(expectedTimes, predictedTimes, toleranceS) {
    const expected = dedupeSortedTimes(expectedTimes);
    const predicted = dedupeSortedTimes(predictedTimes);

    if (!expected.length && !predicted.length) {
      return {
        matches: 0,
        precisionPct: 100,
        recallPct: 100,
        f1Pct: 100,
        errorsS: []
      };
    }
    if (!expected.length) {
      return {
        matches: 0,
        precisionPct: 0,
        recallPct: 100,
        f1Pct: 0,
        errorsS: []
      };
    }
    if (!predicted.length) {
      return {
        matches: 0,
        precisionPct: 0,
        recallPct: 0,
        f1Pct: 0,
        errorsS: []
      };
    }

    let i = 0;
    let j = 0;
    let matches = 0;
    const errorsS = [];

    while (i < expected.length && j < predicted.length) {
      const delta = predicted[j] - expected[i];
      const absDelta = Math.abs(delta);
      if (absDelta <= toleranceS) {
        matches += 1;
        errorsS.push(absDelta);
        i += 1;
        j += 1;
      } else if (predicted[j] < expected[i] - toleranceS) {
        j += 1;
      } else {
        i += 1;
      }
    }

    const precision = matches / predicted.length;
    const recall = matches / expected.length;
    const f1 = (precision + recall) > 0 ? (2 * precision * recall) / (precision + recall) : 0;

    return {
      matches,
      precisionPct: pct(precision),
      recallPct: pct(recall),
      f1Pct: pct(f1),
      errorsS
    };
  }

  function nearestBoundaryErrors(expectedTimes, predictedTimes) {
    const expected = dedupeSortedTimes(expectedTimes);
    const predicted = dedupeSortedTimes(predictedTimes);
    if (!expected.length || !predicted.length) return [];
    const errors = [];
    let j = 0;
    expected.forEach((time) => {
      while (
        j + 1 < predicted.length &&
        Math.abs(predicted[j + 1] - time) <= Math.abs(predicted[j] - time)
      ) {
        j += 1;
      }
      errors.push(Math.abs(predicted[j] - time));
    });
    return errors;
  }

  function boundaryAccuracy(expectedBoundaries, mappedPredictedBoundaries) {
    const expectedTimes = boundaryTransitionTimes(expectedBoundaries);
    const predictedTimes = boundaryTransitionTimes(mappedPredictedBoundaries);
    const nearestErrors = nearestBoundaryErrors(expectedTimes, predictedTimes);
    const match500ms = matchBoundariesWithinTolerance(expectedTimes, predictedTimes, 0.5);
    const maeS = nearestErrors.length
      ? nearestErrors.reduce((sum, v) => sum + v, 0) / nearestErrors.length
      : null;
    const within250 = nearestErrors.length
      ? pct(nearestErrors.filter((v) => v <= 0.25).length / nearestErrors.length)
      : null;
    const within500 = nearestErrors.length
      ? pct(nearestErrors.filter((v) => v <= 0.5).length / nearestErrors.length)
      : null;
    const within1000 = nearestErrors.length
      ? pct(nearestErrors.filter((v) => v <= 1.0).length / nearestErrors.length)
      : null;

    return {
      expectedCount: expectedTimes.length,
      predictedCount: predictedTimes.length,
      matched500ms: match500ms.matches,
      precision500msPct: match500ms.precisionPct,
      recall500msPct: match500ms.recallPct,
      f1500msPct: match500ms.f1Pct,
      maeMs: Number.isFinite(maeS) ? maeS * 1000 : null,
      within250msPct: within250,
      within500msPct: within500,
      within1000msPct: within1000
    };
  }

  function nearestTimestampDelta(targetS, candidateTimesS) {
    const target = Number(targetS);
    if (!Number.isFinite(target)) return null;
    let best = null;
    (Array.isArray(candidateTimesS) ? candidateTimesS : []).forEach((candidate) => {
      const value = Number(candidate);
      if (!Number.isFinite(value)) return;
      const delta = Math.abs(value - target);
      if (!Number.isFinite(best) || delta < best) best = delta;
    });
    return Number.isFinite(best) ? best : null;
  }

  function timestampMatchStatus(targetS, candidateTimesS, toleranceS) {
    const deltaS = nearestTimestampDelta(targetS, candidateTimesS);
    return {
      ok: Number.isFinite(deltaS) && deltaS <= toleranceS,
      deltaS
    };
  }

  function expectedSpeakerAtTime(boundaries, timeS, maxDistanceS = 1.0) {
    const target = Number(timeS);
    if (!Number.isFinite(target)) return null;
    const ordered = Array.isArray(boundaries) ? boundaries : [];
    let bestSpeaker = null;
    let bestDistance = Number.POSITIVE_INFINITY;
    for (let i = 0; i < ordered.length; i += 1) {
      const boundary = ordered[i];
      const speaker = boundary?.canon_speaker || canonicalSpeakerLabel(boundary?.speaker);
      if (!speaker) continue;
      const start = Number(boundary?.start_s);
      const end = Number(boundary?.end_s);
      if (!Number.isFinite(start) || !Number.isFinite(end)) continue;
      const lo = Math.min(start, end);
      const hi = Math.max(start, end);
      const distance = target < lo ? lo - target : (target > hi ? target - hi : 0);
      if (distance < bestDistance) {
        bestDistance = distance;
        bestSpeaker = speaker;
        if (distance === 0) break;
      }
    }
    if (!Number.isFinite(bestDistance) || bestDistance > maxDistanceS) return null;
    return bestSpeaker;
  }

  function computeAccuracyMetrics(expectedBoundaries, predictedBoundaries) {
    const expected = mergeContiguousSpeakerBoundaries(expectedBoundaries || []);
    const predicted = mergeContiguousSpeakerBoundaries(predictedBoundaries || []);
    if (!expected.length) return null;

    const overlapData = buildSpeakerOverlapMatrix(expected, predicted);
    const assignment = bestWeightAssignment(overlapData.matrix);
    const predictedToExpected = mapPredictedToExpectedLabels(overlapData, assignment);
    const expectedDurationS = totalBoundaryDuration(expected);
    const coveredDurationS = totalOverlapDuration(expected, predicted);

    let correctDurationS = 0;
    overlapData.expectedMeta.canons.forEach((canon, expectedIdx) => {
      const predictedIdx = assignment[expectedIdx];
      if (!Number.isInteger(predictedIdx) || predictedIdx < 0) return;
      const overlap = Number(overlapData.matrix[expectedIdx]?.[predictedIdx] || 0);
      if (overlap > 0) correctDurationS += overlap;
    });

    const expectedDurationByCanon = new Map();
    expected.forEach((boundary) => {
      const canon = canonicalSpeakerLabel(boundary.speaker);
      if (!canon) return;
      expectedDurationByCanon.set(
        canon,
        (expectedDurationByCanon.get(canon) || 0) + boundaryDuration(boundary)
      );
    });

    const perSpeaker = overlapData.expectedMeta.canons.map((expectedCanon, expectedIdx) => {
      const expectedSpeakerDurationS = expectedDurationByCanon.get(expectedCanon) || 0;
      const mappedPredictedIdx = assignment[expectedIdx];
      const matchedDurationS = Number.isInteger(mappedPredictedIdx) && mappedPredictedIdx >= 0
        ? Number(overlapData.matrix[expectedIdx]?.[mappedPredictedIdx] || 0)
        : 0;
      return {
        expectedCanon,
        expectedSpeaker: overlapData.expectedMeta.displayByCanon.get(expectedCanon) || expectedCanon,
        expectedDurationS: expectedSpeakerDurationS,
        matchedDurationS,
        recallPct: expectedSpeakerDurationS > 0
          ? pct(matchedDurationS / expectedSpeakerDurationS)
          : null
      };
    });

    const expectedIndexByCanon = new Map(
      overlapData.expectedMeta.canons.map((canon, idx) => [canon, idx])
    );
    const speakerMapping = overlapData.predictedMeta.canons.map((predictedCanon, predictedIdx) => {
      const mappedExpectedCanon = predictedToExpected.get(predictedCanon) || null;
      const mappedExpectedIdx = mappedExpectedCanon ? expectedIndexByCanon.get(mappedExpectedCanon) : null;
      const overlapS = Number.isInteger(mappedExpectedIdx)
        ? Number(overlapData.matrix[mappedExpectedIdx]?.[predictedIdx] || 0)
        : 0;
      return {
        predictedSpeaker: overlapData.predictedMeta.displayByCanon.get(predictedCanon) || predictedCanon,
        predictedCanon,
        mappedExpectedSpeaker: mappedExpectedCanon
          ? (overlapData.expectedMeta.displayByCanon.get(mappedExpectedCanon) || mappedExpectedCanon)
          : null,
        mappedExpectedCanon,
        overlapS
      };
    });

    const mappedPredictedBoundaries = mapAndMergePredictedBoundaries(
      predicted,
      predictedToExpected,
      overlapData.expectedMeta.displayByCanon
    );

    const expectedSequence = collapseRuns(
      expected.map((boundary) => canonicalSpeakerLabel(boundary.speaker))
    );
    const predictedSequence = collapseRuns(
      mappedPredictedBoundaries.map((boundary) => boundary.canon_speaker || canonicalSpeakerLabel(boundary.speaker))
    );
    const order = sequenceAccuracy(expectedSequence, predictedSequence);
    const boundary = boundaryAccuracy(expected, mappedPredictedBoundaries);

    const attributionAccuracyPct = expectedDurationS > 0
      ? pct(correctDurationS / expectedDurationS)
      : null;
    const coveragePct = expectedDurationS > 0
      ? pct(coveredDurationS / expectedDurationS)
      : null;

    const weightedParts = [
      { weight: 0.6, value: attributionAccuracyPct },
      { weight: 0.2, value: order.accuracyPct },
      { weight: 0.2, value: boundary.f1500msPct }
    ].filter((part) => Number.isFinite(part.value));
    const totalWeight = weightedParts.reduce((sum, part) => sum + part.weight, 0);
    const overallPct = totalWeight > 0
      ? weightedParts.reduce((sum, part) => sum + (part.weight * part.value), 0) / totalWeight
      : null;

    return {
      overallPct,
      attribution: {
        accuracyPct: attributionAccuracyPct,
        coveragePct,
        expectedDurationS,
        coveredDurationS,
        correctDurationS
      },
      order: {
        accuracyPct: order.accuracyPct,
        editDistance: order.editDistance,
        expectedTurns: expectedSequence.length,
        predictedTurns: predictedSequence.length
      },
      boundary,
      perSpeaker,
      speakerMapping,
      predictedToExpected: Object.fromEntries(predictedToExpected.entries())
    };
  }

  function accuracyPanelHtml(label, accuracy) {
    if (!accuracy) {
      return `
        <section class="accuracy-panel">
          <div class="accuracy-panel-head">
            <h4>${esc(label)}</h4>
            <div class="accuracy-score">n/a</div>
          </div>
          <p class="muted">No expected boundary data to score.</p>
        </section>
      `;
    }

    const mappingText = accuracy.speakerMapping.length
      ? accuracy.speakerMapping
        .map((m) => `${m.predictedSpeaker} -> ${m.mappedExpectedSpeaker || 'UNMAPPED'} (${m.overlapS.toFixed(2)}s)`)
        .join(' | ')
      : 'none';

    const perSpeakerRows = accuracy.perSpeaker.map((row) => `
      <tr>
        <td>${esc(row.expectedSpeaker)}</td>
        <td>${esc(formatSeconds(row.expectedDurationS))}</td>
        <td>${esc(formatSeconds(row.matchedDurationS))}</td>
        <td>${esc(formatPct(row.recallPct))}</td>
      </tr>
    `).join('');

    return `
      <section class="accuracy-panel">
        <div class="accuracy-panel-head">
          <h4>${esc(label)}</h4>
          <div class="accuracy-score">${esc(formatPct(accuracy.overallPct))}</div>
        </div>
        <div class="accuracy-metrics">
          <div class="metric">
            <div class="metric-label">Attribution</div>
            <div class="metric-value">${esc(formatPct(accuracy.attribution.accuracyPct))}</div>
          </div>
          <div class="metric">
            <div class="metric-label">Sequence Order</div>
            <div class="metric-value">${esc(formatPct(accuracy.order.accuracyPct))}</div>
          </div>
          <div class="metric">
            <div class="metric-label">Boundary F1 @500ms</div>
            <div class="metric-value">${esc(formatPct(accuracy.boundary.f1500msPct))}</div>
          </div>
          <div class="metric">
            <div class="metric-label">Boundary MAE</div>
            <div class="metric-value">${esc(formatMs(accuracy.boundary.maeMs))}</div>
          </div>
        </div>
        <p class="meta">
          Coverage ${esc(formatPct(accuracy.attribution.coveragePct))} |
          Correctly attributed ${esc(formatSeconds(accuracy.attribution.correctDurationS))} /
          ${esc(formatSeconds(accuracy.attribution.expectedDurationS))} |
          Sequence edit distance ${esc(accuracy.order.editDistance)} (expected ${esc(accuracy.order.expectedTurns)} turns, predicted ${esc(accuracy.order.predictedTurns)})
        </p>
        <p class="meta">
          Boundary matches ${esc(accuracy.boundary.matched500ms)}/${esc(accuracy.boundary.expectedCount)} expected, precision ${esc(formatPct(accuracy.boundary.precision500msPct))}, recall ${esc(formatPct(accuracy.boundary.recall500msPct))}, within 250/500/1000ms: ${esc(formatPct(accuracy.boundary.within250msPct))} / ${esc(formatPct(accuracy.boundary.within500msPct))} / ${esc(formatPct(accuracy.boundary.within1000msPct))}
        </p>
        <p class="meta">Speaker label mapping: ${esc(mappingText)}</p>
        <div class="table-wrap">
          <table class="accuracy-table">
            <thead>
              <tr>
                <th>Expected speaker</th>
                <th>Expected duration</th>
                <th>Matched duration</th>
                <th>Attribution recall</th>
              </tr>
            </thead>
            <tbody>
              ${perSpeakerRows || '<tr><td colspan="4" class="muted">No speaker rows</td></tr>'}
            </tbody>
          </table>
        </div>
      </section>
    `;
  }

  function maxBoundaryEnd(report) {
    let max = 0;
    const scan = (b) => {
      const v = Number(b?.end_s);
      if (Number.isFinite(v) && v > max) max = v;
    };
    (report.expected_boundaries || []).forEach(scan);
    (report.results || []).forEach((r) => (r.boundaries || []).forEach(scan));
    return max > 0 ? max : 1;
  }

  function timelineGeometry(maxEnd) {
    const domainEnd = Math.max(1, Math.ceil(Number(maxEnd) || 1));
    const pxPerSecond = domainEnd <= 180 ? 24 : (domainEnd <= 600 ? 14 : 8);
    const widthPx = Math.max(760, domainEnd * pxPerSecond);
    const majorEvery = domainEnd <= 90 ? 5 : (domainEnd <= 300 ? 10 : 30);
    return { domainEnd, widthPx, majorEvery };
  }

  function rulerTicksHtml(domainEnd, majorEvery) {
    const ticks = [];
    for (let second = 0; second <= domainEnd; second += 1) {
      const left = (second / domainEnd) * 100;
      const isMajor = second === 0 || second === domainEnd || second % majorEvery === 0;
      ticks.push(
        `<span class="ruler-tick ${isMajor ? 'major' : ''}" style="left:${left}%">` +
        `<i></i>${isMajor ? `<em>${second}s</em>` : ''}</span>`
      );
    }
    return ticks.join('');
  }

  function laneHtml(label, boundaries, timeline, colorMap, evaluation = null) {
    const { domainEnd, widthPx, majorEvery } = timeline;
    const { merged: ordered, markers } = mergeContiguousSpeakerBoundariesWithMarkers(boundaries);
    const evaluationExpectedBoundaries = mergeContiguousSpeakerBoundaries(evaluation?.expectedBoundaries || []);
    const expectedStarts = dedupeSortedTimes(evaluationExpectedBoundaries.map((b) => Number(b.start_s)));
    const expectedEnds = dedupeSortedTimes(evaluationExpectedBoundaries.map((b) => Number(b.end_s)));
    const expectedSpeakerMeta = collectSpeakerMeta(evaluationExpectedBoundaries);
    const predictedToExpected = evaluation?.predictedToExpected && typeof evaluation.predictedToExpected === 'object'
      ? new Map(Object.entries(evaluation.predictedToExpected))
      : null;
    const timestampToleranceS = Number.isFinite(Number(evaluation?.timestampToleranceS))
      ? Number(evaluation.timestampToleranceS)
      : 1.0;
    const showIcons = Boolean(predictedToExpected && evaluationExpectedBoundaries.length);

    const segments = ordered.map((b) => {
      const start = Math.max(0, Number(b.start_s));
      const end = Math.max(start, Number(b.end_s));
      const left = (start / domainEnd) * 100;
      const width = Math.max(0.8, ((end - start) / domainEnd) * 100);
      const color = colorMap.get(b.speaker) || '#64748b';
      const title = `${b.speaker} ${start.toFixed(2)}s-${end.toFixed(2)}s`;

      let statusIcons = '';
      if (showIcons) {
        const leftStatus = timestampMatchStatus(start, expectedStarts, timestampToleranceS);
        const rightStatus = timestampMatchStatus(end, expectedEnds, timestampToleranceS);

        const predictedCanon = canonicalSpeakerLabel(b.speaker);
        const mappedExpectedCanon = predictedToExpected.get(predictedCanon) || null;
        const midpoint = start + ((end - start) / 2);
        const expectedAtMidpointCanon = expectedSpeakerAtTime(
          evaluationExpectedBoundaries,
          midpoint,
          timestampToleranceS
        );
        const attributionOk = Boolean(
          mappedExpectedCanon &&
          expectedAtMidpointCanon &&
          mappedExpectedCanon === expectedAtMidpointCanon
        );

        const mappedLabel = mappedExpectedCanon
          ? (expectedSpeakerMeta.displayByCanon.get(mappedExpectedCanon) || mappedExpectedCanon)
          : 'UNMAPPED';
        const expectedMidLabel = expectedAtMidpointCanon
          ? (expectedSpeakerMeta.displayByCanon.get(expectedAtMidpointCanon) || expectedAtMidpointCanon)
          : 'UNKNOWN';

        const leftTitle = Number.isFinite(leftStatus.deltaS)
          ? `L ${leftStatus.ok ? 'OK' : 'MISS'}: Δ${leftStatus.deltaS.toFixed(2)}s from nearest expected start (<= ${timestampToleranceS.toFixed(1)}s)`
          : 'L MISS: no expected start timestamp';
        const rightTitle = Number.isFinite(rightStatus.deltaS)
          ? `R ${rightStatus.ok ? 'OK' : 'MISS'}: Δ${rightStatus.deltaS.toFixed(2)}s from nearest expected end (<= ${timestampToleranceS.toFixed(1)}s)`
          : 'R MISS: no expected end timestamp';
        const attrTitle = `A ${attributionOk ? 'OK' : 'MISS'}: mapped=${mappedLabel}, expected@mid=${expectedMidLabel}`;

        statusIcons = `
          <span class="boundary-icon left ${leftStatus.ok ? 'ok' : 'bad'}" title="${esc(leftTitle)}">L${leftStatus.ok ? '&#10003;' : '&#10005;'}</span>
          <span class="boundary-icon mid ${attributionOk ? 'ok' : 'bad'}" title="${esc(attrTitle)}">A${attributionOk ? '&#10003;' : '&#10005;'}</span>
          <span class="boundary-icon right ${rightStatus.ok ? 'ok' : 'bad'}" title="${esc(rightTitle)}">R${rightStatus.ok ? '&#10003;' : '&#10005;'}</span>
        `;
      }

      return `<div class="segment" style="left:${left}%;width:${width}%;background:${color}" title="${esc(title)}">${statusIcons}<span class="segment-label">${esc(b.speaker)}</span></div>`;
    }).join('');

    const breaks = markers.map((m) => {
      const at = Math.max(0, Number(m.at_s));
      const left = Math.max(0.1, Math.min(99.9, (at / domainEnd) * 100));
      const title = `Merged same-speaker split: ${m.speaker} at ${at.toFixed(2)}s`;
      return `<span class="segment-break" style="left:${left}%" title="${esc(title)}"></span>`;
    }).join('');

    return `
      <article class="lane card">
        <div class="lane-head">
          <h3>${esc(label)}</h3>
          <span class="muted">${ordered.length} boundaries</span>
        </div>
        <div class="timeline-wrap">
          <div class="timeline-scroll">
            <div class="timeline-canvas" style="width:${widthPx}px">
              <div class="timeline-ruler">${rulerTicksHtml(domainEnd, majorEvery)}</div>
              <div class="timeline-track">${segments || '<div class="empty-track">No boundary data</div>'}${breaks}</div>
            </div>
          </div>
          <div class="timeline-axis">
            <span>0s</span>
            <span>${domainEnd}s</span>
          </div>
        </div>
      </article>
    `;
  }

  function chipsHtml(order) {
    const vals = Array.isArray(order) ? order : [];
    if (!vals.length) return '<p class="muted">No speaker order detected.</p>';
    return `<div class="chips">${vals.map((s) => `<span class="chip">${esc(s)}</span>`).join('')}</div>`;
  }

  function sortResults(results) {
    return [...(results || [])].sort((a, b) => {
      const rank = (s) => (s === 'api' ? 0 : s === 'deepgram' ? 1 : 2);
      return rank(a.source) - rank(b.source) || (a.server || '').localeCompare(b.server || '');
    });
  }

  function resolveAssetUrl(path) {
    if (!path) return '';
    if (/^https?:\/\//i.test(path) || path.startsWith('/')) return path;
    if (path.startsWith('s3://')) return '';
    return `/${path}`;
  }

  function detectStrategy(report, entry) {
    const command = `${report?.command || ''} ${entry?.command || ''}`.trim();
    if (/(^|\s)--strategy(?:=|\s+)deepgram-csv-compat(\s|$)/.test(command)) {
      return 'deepgram-csv-compat';
    }
    if (/(^|\s)--strategy(?:=|\s+)deepgram-compat(\s|$)/.test(command)) {
      return 'deepgram-compat';
    }
    if (/(^|\s)--strategy(?:=|\s+)turns(\s|$)/.test(command)) {
      return 'turns';
    }
    return 'unknown';
  }

  function setHeroCopy(strategy) {
    if (!heroTitle || !heroLede) return;
    if (strategy === 'deepgram-compat') {
      heroTitle.textContent = 'Deepgram Compatibility Comparison';
      heroLede.textContent = 'Deepgram speaker boundaries vs API outputs. Deepgram is treated as canonical for this strategy, even when it may be wrong. Transcript text is intentionally excluded.';
      return;
    }
    if (strategy === 'deepgram-csv-compat') {
      heroTitle.textContent = 'CSV Ground-Truth Compatibility Comparison';
      heroLede.textContent = 'Local CSV speaker boundaries vs API and Deepgram outputs. Transcript text is intentionally excluded.';
      return;
    }
    if (strategy === 'turns') {
      heroTitle.textContent = 'Turns Strategy Comparison';
      heroLede.textContent = 'Expected speaker boundaries vs API outputs. Transcript text is intentionally excluded.';
      return;
    }
    heroTitle.textContent = 'Speaker Boundary Comparison';
    heroLede.textContent = 'Expected speaker boundaries vs API outputs. Transcript text is intentionally excluded.';
  }

  function audioDownloadName(report, entry) {
    const raw = report?.timestamp || entry?.timestamp || 'run-audio';
    const base = String(raw)
      .trim()
      .replace(/[^a-zA-Z0-9._-]+/g, '-')
      .replace(/^-+|-+$/g, '') || 'run-audio';
    return base.toLowerCase().endsWith('.mp3') ? base : `${base}.mp3`;
  }

  function renderReport(report, entry, rawUrl) {
    setHeroCopy(detectStrategy(report, entry));
    indexView.classList.add('hidden');
    reportView.classList.remove('hidden');
    rawLink.classList.remove('hidden');
    rawLink.href = rawUrl;
    reportView.innerHTML = '';

    const results = sortResults(report.results || []);
    const expectedMergedBoundaries = mergeContiguousSpeakerBoundaries(report.expected_boundaries || []);
    const expectedSpeakerOrder = expectedMergedBoundaries.length
      ? expectedMergedBoundaries.map((b) => b.speaker)
      : report.expected_speaker_order;
    const reportRows = results.map((r) => {
      const mergedBoundaries = mergeContiguousSpeakerBoundaries(r.boundaries || []);
      const mergedSpeakerOrder = mergedBoundaries.map((b) => b.speaker);
      const accuracy = computeAccuracyMetrics(expectedMergedBoundaries, mergedBoundaries);
      return { ...r, mergedBoundaries, mergedSpeakerOrder, accuracy };
    });
    const colorMap = buildSpeakerColorMap(report);
    const maxEnd = maxBoundaryEnd(report);
    const timeline = timelineGeometry(maxEnd);

    const summary = document.createElement('article');
    summary.className = 'card';
    summary.innerHTML = `
      <div class="card-head">
        <div>
          <div class="eyebrow">Run</div>
          <h2>${esc(report.timestamp || entry?.timestamp || 'unknown')}</h2>
        </div>
        <div class="badge">seed ${esc(report.seed)}</div>
      </div>
      <p class="meta">turns=${esc(report.turns)} | turn_range=[${Number(report.turn_min_s || 0).toFixed(2)}s, ${Number(report.turn_max_s || 0).toFixed(2)}s]</p>
      <p class="mono">${esc(report.command || '')}</p>
      <div class="kpis">
        <div class="kpi"><div class="kpi-label">Expected speakers</div><div class="kpi-value">${esc(report.expected_speaker_count)}</div></div>
        ${reportRows.map((r) => `<div class="kpi"><div class="kpi-label">${esc(r.source)} (${esc(r.server)})</div><div class="kpi-value">${esc(r.speaker_count)}</div></div>`).join('')}
      </div>
    `;
    reportView.appendChild(summary);

    const audioUrl = resolveAssetUrl(report.audio_url);
    if (audioUrl) {
      const audioCard = document.createElement('article');
      audioCard.className = 'card audio-card';
      const dur = Number(report.audio_duration_s);
      const durationLabel = Number.isFinite(dur) && dur > 0 ? `${dur.toFixed(2)}s` : 'n/a';
      const downloadName = audioDownloadName(report, entry);
      audioCard.innerHTML = `
        <div class="card-head">
          <h3>Run Audio</h3>
          <span class="muted">duration ${esc(durationLabel)}</span>
        </div>
        <audio class="audio-player" controls preload="metadata">
          <source src="${esc(audioUrl)}" type="${esc(report.audio_mime_type || 'audio/mpeg')}">
          Your browser does not support inline audio playback.
        </audio>
        <p class="meta">
          <a class="audio-link" href="${esc(audioUrl)}" download="${esc(downloadName)}">Download MP3</a>
          <span class="muted"> | </span>
          <a class="audio-link" href="${esc(audioUrl)}" target="_blank" rel="noreferrer">Open audio in new tab</a>
        </p>
      `;
      reportView.appendChild(audioCard);
    }

    const orderCard = document.createElement('article');
    orderCard.className = 'card';
    orderCard.innerHTML = `
      <h3>Speaker Order</h3>
      <div class="order-grid">
        <div>
          <div class="order-label">Expected</div>
          ${chipsHtml(expectedSpeakerOrder)}
        </div>
        ${reportRows.map((r) => `
          <div>
            <div class="order-label">${esc(r.source)} (${esc(r.server)})</div>
            ${chipsHtml(r.mergedSpeakerOrder.length ? r.mergedSpeakerOrder : r.speaker_order)}
          </div>
        `).join('')}
      </div>
    `;
    reportView.appendChild(orderCard);

    const accuracyCard = document.createElement('article');
    accuracyCard.className = 'card';
    accuracyCard.innerHTML = `
      <div class="card-head">
        <h3>Accuracy Scorecard</h3>
        <span class="muted">Overall = 60% attribution + 20% sequence order + 20% boundary F1@500ms</span>
      </div>
      <p class="meta">Scores align predicted speaker labels to expected labels by maximizing overlap duration before evaluating attribution and boundary quality.</p>
      <div class="accuracy-grid">
        ${reportRows.map((r) => accuracyPanelHtml(`${r.source} (${r.server})`, r.accuracy)).join('')}
      </div>
    `;
    reportView.appendChild(accuracyCard);

    const timelineSection = document.createElement('section');
    timelineSection.className = 'stack';
    timelineSection.innerHTML = `
      <h3 class="section-title">Speaker Boundary Timeline</h3>
      <p class="muted timeline-note">Ruler ticks are in seconds. Adjacent segments with the same speaker are merged into one boundary; thin dashed markers show original same-speaker splits. For result lanes, badges show L/R timestamp match against expected (<=1.0s) and A midpoint attribution match. Scroll horizontally for long timelines.</p>
      ${laneHtml('Expected', report.expected_boundaries || [], timeline, colorMap)}
      ${reportRows.map((r) => laneHtml(
        `${r.source} (${r.server})`,
        r.boundaries || [],
        timeline,
        colorMap,
        {
          expectedBoundaries: expectedMergedBoundaries,
          predictedToExpected: r.accuracy?.predictedToExpected || null,
          timestampToleranceS: 1.0
        }
      )).join('')}
    `;
    reportView.appendChild(timelineSection);

    const legend = document.createElement('article');
    legend.className = 'card';
    const speakers = Array.from(colorMap.keys());
    legend.innerHTML = `
      <h3>Speaker Legend</h3>
      <div class="legend">${speakers.map((s) => `<span class="legend-item"><span class="swatch" style="background:${colorMap.get(s)}"></span>${esc(s)}</span>`).join('')}</div>
    `;
    reportView.appendChild(legend);
  }

  async function boot() {
    await loadManifest();
    const run = params.get('run');
    if (run) {
      await openRun(run);
    } else {
      renderIndex();
    }
  }

  boot();
})();
