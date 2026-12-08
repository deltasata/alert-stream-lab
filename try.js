/* Alert Stream Lab. Data: data/explore.json, timings.json, latest.json (made by the pipeline's last main run).
 * This file: the window picker (end T2 or "now", and a length), the instant counts from the hourly table, and
 * sections 3 to 5. The run itself (requests on Ably, the steps, Set B, light curves and stamps) is in run.js.
 * Last good copies of the files are kept in localStorage.
 */
(() => {
  const q = new URLSearchParams(location.search);
  const BASE = q.get('data') || 'data/';
  const ABLY = 'https://main.realtime.ably.net/channels/';
  const ABLY_KEY = 'xlh-2A.s5sX9g:drv94uAinztNiNUATA6vdo79web83N5AiLKvvD2QrbQ';   // public page key of this page's own Ably app (publish requests, read replies only); empty = not connected yet
  const REQ = 'run-req', STATUS = 'run-status';
  let ARCHIVE_START = '2026-02-12';   // first day in the alert archive (the worker's refusals may move it)
  const AH = { Authorization: 'Basic ' + btoa(ABLY_KEY || 'none'), 'X-Ably-ClientId': btoa('visitor') };
  const $ = (id) => document.getElementById(id);

  /* ---------- safe values ---------- */
  const ok = (x) => typeof x === 'number' && Number.isFinite(x) && x >= 0;
  const N = (x) => (ok(x) ? x : null);
  const fmt = (x) => (ok(x) ? Math.round(x).toLocaleString('en-US') : '–');
  const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  const D = (s) => new Date(s);
  const day = (d) => `${d.getUTCDate()} ${MON[d.getUTCMonth()]}`;
  const hm = (d) => `${String(d.getUTCHours()).padStart(2, '0')}:${String(d.getUTCMinutes()).padStart(2, '0')}`;
  const when = (d) => `${day(d)}, ${hm(d)} UTC`;
  const dur = (s) => {
    if (!ok(s)) return '–';
    if (s < 60) return `${s < 10 ? s.toFixed(1) : Math.round(s)} s`;
    const m = Math.floor(s / 60), r = Math.round(s % 60);
    return m < 60 ? `${m} min${r ? ` ${r} s` : ''}` : `${Math.floor(m / 60)} h ${m % 60} min`;
  };
  const short = (n) => (n >= 1e6 ? `${(n / 1e6).toFixed(1)}M` : n >= 1e3 ? `${Math.round(n / 1e3)}k` : String(n));

  /* ---------- fetch with last-good fallback ---------- */
  const store = {
    get(k) { try { return JSON.parse(localStorage.getItem('asl:' + k)); } catch { return null; } },
    set(k, v) { try { localStorage.setItem('asl:' + k, JSON.stringify(v)); } catch { /* private mode */ } },
  };
  async function getJSON(name, check) {
    try {
      const r = await fetch(BASE + name, { cache: 'no-store' });
      if (!r.ok) throw new Error(r.status);
      const d = await r.json();
      if (!check(d)) throw new Error('format');
      store.set(name, { at: Date.now(), d });
      return { d, old: null };
    } catch (e) {
      const c = store.get(name);
      return c && check(c.d) ? { d: c.d, old: c.at } : { d: null, old: null };
    }
  }

  /* ---------- 0. what LSST is doing now ---------- */
  function renderNow(ex) {
    const n = ex && ex.now;
    if (!n || !n.message) return;
    const pill = $('now-pill');
    const label = { observing: 'observing', daytime: 'daytime in Chile', twilight: 'twilight', off: 'LSST off' }[n.state] || n.state;
    pill.textContent = label; pill.className = 'now__pill is-' + esc(n.state);
    $('now-msg').textContent = `${n.message} (as of ${when(D(n.checked_utc || ex.generated_utc))})`;
    $('now').hidden = false;
  }

  /* ---------- 2. days ---------- */
  function renderDays(ex) {
    const b = ex && ex.box;
    if (!b || !Array.isArray(b.days) || !b.days.length) { $('days-chart').innerHTML = '<p class="note">No daily counts available right now.</p>'; return; }
    const max = Math.max(1, ...b.days.map((d) => N(d.alerts) || 0));
    $('days-chart').innerHTML = b.days.map((d) => {
      const a = N(d.alerts), h = a ? Math.max(1.5, (100 * a) / max) : 0;
      return `<div class="day ${d.enough ? 'is-ok' : ''}" title="${esc(day(D(d.date + 'T00:00:00Z')))}: ${a == null ? 'no alerts reported' : fmt(a) + ' alerts'}">
        <span class="day__n">${a == null ? '–' : short(a)}</span><span class="day__bar" style="height:${h}%"></span><span class="day__d">${esc(day(D(d.date + 'T00:00:00Z')))}</span></div>`;
    }).join('');
    if (b.note) { $('days-note').textContent = `Note: ${b.note}.`; $('days-note').hidden = false; }
    const t = ex.tonight;
    if (t && Array.isArray(t.bins) && t.bins.length && ok(t.alerts_received)) {
      $('tonight').innerHTML = `Tonight so far (Babamul's live count, updated ${esc(when(D(t.updated_utc)))}): <b>${fmt(t.alerts_received)}</b> alerts.`;
      $('tonight').hidden = false;
    }
  }

  /* ---------- 3. picker, instant counts, visitor run ---------- */
  let MAINW = '';
  let EX = null, hours = [], hourIndex = new Map(), classes = {};
  const sel = { now: true, day: null, hour: 0, len: 24 };
  const KINDS = ['asteroid', 'fainter_than_reference', 'dipole', 'satellite_glint'];
  const RELI = ['reliability_ge_0_9', 'reliability_0_5_to_0_9', 'reliability_lt_0_5'];
  const BANDS = ['band_u', 'band_g', 'band_r', 'band_i', 'band_z', 'band_y'];

  function endUTC() { return sel.now ? new Date() : new Date(Date.parse(sel.day + 'T00:00:00Z') + sel.hour * 3600e3); }
  function startUTC() { return new Date(endUTC().getTime() - sel.len * 3600e3); }

  let HR = { s: 0, e: 0 };   // what the hourly table covers
  function setupPicker(ex) {
    const wc = ex && ex.window_choice, hr = ex && ex.hourly;
    classes = (ex && ex.alert_classes) || {};
    hours = hr && Array.isArray(hr.hours) ? hr.hours.filter((h) => h && h.hour_utc && ok(h.alerts)) : [];
    hourIndex = new Map(hours.map((h) => [Date.parse(h.hour_utc), h]));
    if (hr && hr.start_utc && hr.end_utc) HR = { s: Date.parse(hr.start_utc), e: Date.parse(hr.end_utc) };
    const maxH = N(wc && wc.max_hours) || 360;
    $('pick-len').max = String(maxH);
    const today = new Date().toISOString().slice(0, 10);
    $('pick-day').max = today; $('pick-day').min = ARCHIVE_START;
    $('pick-hour').innerHTML = Array.from({ length: 24 }, (_, h) => `<option value="${h}">${String(h).padStart(2, '0')}:00</option>`).join('');
    sel.day = today; sel.hour = 0;
    $('pick-day').value = sel.day;
    const nowBox = $('pick-now');
    const syncNow = () => { sel.now = nowBox.checked; $('pick-day').disabled = sel.now; $('pick-hour').disabled = sel.now; };
    nowBox.addEventListener('change', () => { syncNow(); update(); }); syncNow();
    const pres = [[1, '1 h'], [6, '6 h'], [24, '1 day'], [72, '3 days'], [168, '7 days'], [maxH, '15 days']];
    $('presets').innerHTML = pres.map(([h, l]) => `<button type="button" data-h="${h}">${l}</button>`).join('');
    $('presets').addEventListener('click', (e) => { const h = Number(e.target.dataset.h); if (h) { sel.len = h; $('pick-len').value = h; update(); } });
    $('pick-day').addEventListener('change', (e) => { const v = e.target.value; if (/^\d{4}-\d{2}-\d{2}$/.test(v) && v <= today && v >= ARCHIVE_START) { sel.day = v; update(); } else e.target.value = sel.day; });
    $('pick-hour').addEventListener('change', (e) => { sel.hour = Number(e.target.value); update(); });
    $('pick-len').addEventListener('input', (e) => { sel.len = Number(e.target.value); update(); });
    if (hr && hours.length) drawTimeline(hr); else { $('timeline').hidden = true; $('timeline-axis').hidden = true; }
    update();
    return true;
  }

  // the whole hourly series as thin bars; the chosen window is outlined
  let tl = null;
  function drawTimeline(hr) {
    const t0 = Date.parse(hr.start_utc), last = Date.parse(hr.latest_alert_utc || hr.end_utc);
    const t1 = Math.ceil((Math.min(Date.parse(hr.end_utc), last + 24 * 3600e3)) / 3600e3) * 3600e3;
    const n = Math.max(1, Math.round((t1 - t0) / 3600e3));
    const max = Math.max(1, ...hours.map((h) => h.alerts));
    const bars = [];
    for (let i = 0; i < n; i++) { const h = hourIndex.get(t0 + i * 3600e3); bars.push(`<i style="height:${h ? Math.max(4, Math.sqrt(h.alerts / max) * 100) : 0}%"></i>`); }
    $('timeline').innerHTML = bars.join('') + '<span class="timeline__sel" id="tl-sel"></span>';
    $('timeline-axis').innerHTML = `<span>${esc(day(new Date(t0)))}</span><span>alerts per hour (square-root scale) · your window outlined</span><span>${esc(day(new Date(t1 - 1)))}</span>`;
    tl = { t0, t1, n };
  }

  function sumWindow() {
    const s = startUTC().getTime(), e = s + sel.len * 3600e3;
    const tot = { alerts: 0, visits: 0, hours: 0 };
    [...KINDS, ...RELI, ...BANDS].forEach((k) => (tot[k] = 0));
    for (const h of hours) {
      const t = Date.parse(h.hour_utc);
      if (t < s || t >= e) continue;
      tot.hours++; tot.alerts += h.alerts; tot.visits += N(h.visits) || 0;
      [...KINDS, ...RELI, ...BANDS].forEach((k) => { tot[k] += N(h[k]) || 0; });
    }
    return tot;
  }

  const rows = (keys, obj, total, cls = '') => `<ul class="rows ${cls}">${keys.filter((k) => obj[k] > 0 || !k.startsWith('band_')).map((k) => {
    const v = N(obj[k]) || 0, w = total ? (100 * v) / total : 0;
    return `<li><span>${esc(classes[k] || k)}</span><b>${fmt(v)}</b><span class="bar"><i style="--w:${w}%"></i></span></li>`;
  }).join('')}</ul>`;

  function update() {
    const dd = +(sel.len / 24).toFixed(1);
    $('pick-len-out').textContent = sel.len < 24 ? `${sel.len} h` : `${sel.len} h (${dd} day${dd === 1 ? '' : 's'})`;
    document.querySelectorAll('#presets button').forEach((b) => b.setAttribute('aria-pressed', String(Number(b.dataset.h) === sel.len)));
    const s = startUTC(), e = new Date(s.getTime() + sel.len * 3600e3);
    if (tl) {
      const a = Math.max(0, (s - tl.t0) / (tl.t1 - tl.t0)), b = Math.min(1, (e - tl.t0) / (tl.t1 - tl.t0));
      const el = $('tl-sel'); el.style.left = `${a * 100}%`; el.style.width = `${Math.max(0.4, (b - a) * 100)}%`;
      el.style.display = e <= tl.t0 || s >= tl.t1 ? 'none' : '';   // window outside the table: no outline
    }
    const t = sumWindow();
    const cs = Math.max(s.getTime(), HR.s), ce = Math.min(e.getTime(), HR.e);
    if (!(ce > cs)) {
      $('preview').innerHTML = `<div class="tile tile--wide"><h3>Alerts in your window</h3>
        <p class="big">?<small>counted by your run (step A00)</small></p>
        <p class="note">${esc(when(s))} → ${esc(when(e))}<br>The instant counts come from the main run's hourly table, which covers ${HR.e ? `${esc(when(new Date(HR.s)))} → ${esc(when(new Date(HR.e)))}` : 'no days right now'}. For your window, start a run: it counts the alerts from scratch.</p></div>`;
      runState(); return;
    }
    const part = cs > s.getTime() || ce < e.getTime();
    $('preview').innerHTML = `
      <div class="tile"><h3>Alerts in your window <span class="tag tag--m">measured</span></h3>
        <p class="big">${fmt(t.alerts)}<small>alerts</small></p>
        <p class="note">${esc(when(s))} → ${esc(when(e))}<br>${fmt(t.visits)} telescope visits in ${t.hours} hours with alerts. From the last main run's hourly counts (Pitt-Google).</p></div>
      <div class="tile"><h3>What kind of alerts</h3>${rows(KINDS, t, t.alerts)}${rows(RELI, t, t.alerts, 'teal')}</div>
      <div class="tile"><h3>Colour band</h3>${rows(BANDS, t, t.alerts)}</div>`;
    if (part) $('preview').insertAdjacentHTML('beforeend', `<p class="note">The hourly table covers only part of your window (${esc(when(new Date(cs)))} → ${esc(when(new Date(ce)))}); your run counts all of it.</p>`);
    if (!t.alerts && !part) $('preview').insertAdjacentHTML('beforeend', '<p class="note warn">No alerts in this window in the hourly table. You can still start a run, or pick another window.</p>');
    runState();
  }

  /* the run console (run.js) reads the window from here */
  window.ASL = Object.assign(window.ASL || {}, {
    ABLY, ABLY_KEY, REQ, STATUS, AH,
    window() { return { t2: sel.now ? 'now' : `${sel.day}T${String(sel.hour).padStart(2, '0')}`, hours: sel.len, start: startUTC(), end: endUTC() }; },
  });
  function runState() { if (window.ASL.changed) window.ASL.changed(); }

  /* ---------- 4. pairs ---------- */
  function setupPairs(ex) {
    const p = ex && ex.pairs;
    if (!p || !Array.isArray(p.pairs) || !Array.isArray(p.object_in_set_a) || !ok(p.set_a_objects)) { $('pairs-out').innerHTML = '<p class="note">No pairs available right now.</p>'; return; }
    const pairs = p.pairs.filter((r) => Array.isArray(r) && r.length >= 4 && ok(r[2]) && ok(r[3]));
    const inA = p.object_in_set_a;
    const draw = () => {
      const x = Number($('px').value), t = Number($('pt').value);
      $('px-out').textContent = `${x.toFixed(1)}″`; $('pt-out').textContent = `${t} d`;
      const kept = pairs.filter((r) => r[2] <= x && r[3] <= t);
      const extra = new Set(); kept.forEach((r) => { [r[0], r[1]].forEach((o) => { if (!inA[o]) extra.add(o); }); });
      const B = p.set_a_objects + extra.size;
      // a small sky sketch: each pair drawn at its real separation; circle = x
      const n = Math.max(1, pairs.length), cell = 92, W = cell * n, H = 128, sc = (cell / 2 - 8) / 10;
      const svg = pairs.map((r, i) => {
        const cx = cell * (i + 0.5), cy = 50, k = r[2] <= x && r[3] <= t, dx = r[2] * sc;
        return `<circle cx="${cx - dx / 2}" cy="${cy}" r="${Math.max(0.5, x * sc)}" fill="rgba(127,178,255,.06)" stroke="rgba(127,178,255,.4)" stroke-dasharray="3 3"/>
          <line x1="${cx - dx / 2}" y1="${cy}" x2="${cx + dx / 2}" y2="${cy}" stroke="${k ? '#7fb2ff' : 'rgba(255,255,255,.18)'}" stroke-width="1.5"/>
          <circle cx="${cx - dx / 2}" cy="${cy}" r="5" fill="#7fb2ff"/>
          <circle cx="${cx + dx / 2}" cy="${cy}" r="5" fill="${k ? '#ff9fcf' : 'rgba(255,159,207,.25)'}"/>
          <text x="${cx}" y="${cy + 64}" text-anchor="middle" fill="#8a93a9" font-size="10" font-family="JetBrains Mono, monospace">${r[2].toFixed(1)}″ · ${r[3].toFixed(1)} d</text>`;
      }).join('');
      $('pairs-out').innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${pairs.length} pairs, ${kept.length} kept">${svg}</svg>
        <div><p class="big">${fmt(B)}<small>objects in Set B</small></p>
        <p class="note">${fmt(p.set_a_objects)} new objects (Set A, teal) + ${extra.size} neighbour${extra.size === 1 ? '' : 's'} outside Set A (violet) within ${x.toFixed(1)}″ and ${t} days. ${kept.length} of ${pairs.length} pairs kept. ${pairs.length < 10 ? 'Few pairs tonight because LSST sent few alerts; on a full night there are thousands.' : ''} The main run uses 10″ and 100 days.</p></div>`;
    };
    $('px').addEventListener('input', draw); $('pt').addEventListener('input', draw); draw();
    if (MAINW) $('pairs-window').textContent = `for its time window, ${MAINW}`;
  }

  /* ---------- 5. timings and forecast ---------- */
  const STEP = { A: 'Part A · find new objects', B: 'Part B · link in space and time', 'C-lightcurves': 'Part C · light curves', 'C-stamps': 'Part C · full alerts with images', 'C-forced': 'Part C · forced photometry', stream: 'Stream mode · minutes after the exposure' };
  function renderSpeed(tm, latest) {
    const out = $('speed-out');
    if (!tm || !Array.isArray(tm.rows)) { out.innerHTML = '<p class="note">Timings are not available right now.</p>'; }
    else {
      if (tm.full_size) $('speed-sub').textContent = `Each broker can do each part; they differ in speed and limits. ${tm.full_size}.${tm.kind ? ' ' + tm.kind.charAt(0).toUpperCase() + tm.kind.slice(1) + '.' : ''}`;
      const groups = {};
      tm.rows.forEach((r) => { (groups[r.step] = groups[r.step] || []).push(r); });
      const maxLog = Math.log10(1 + Math.max(...tm.rows.map((r) => N(r.seconds) || 0)));
      out.innerHTML = Object.keys(groups).map((g) => {
        // "fastest" only among rows that did the same job (same input), never in stream mode
        const rs = groups[g], cnt = {};
        rs.forEach((r) => { cnt[r.input] = (cnt[r.input] || 0) + 1; });
        const common = Object.keys(cnt).sort((a, b) => cnt[b] - cnt[a])[0];
        const comparable = g === 'stream' ? [] : rs.filter((r) => ok(r.seconds) && r.input === common);
        const best = comparable.length > 1 ? comparable.reduce((a, b) => (b.seconds < a.seconds ? b : a)) : null;
        return `<div class="speed__group"><h3>${esc(STEP[g] || g)}</h3>${rs.map((r) => `
          <div class="speed__row ${r === best ? 'is-best' : ''}"><span class="r">${esc(r.route)}${r === best ? ' <em class="best">fastest</em>' : ''}<small>${esc([r.input, r.output].filter(Boolean).join(' → '))}${r.note ? ' · ' + esc(r.note) : ''}</small></span>
          <span class="track"><i style="--w:${ok(r.seconds) ? Math.max(1.5, (100 * Math.log10(1 + r.seconds)) / maxLog) : 0}%"></i></span>
          <span class="t">${ok(r.seconds) ? dur(r.seconds) : 'not timed'}</span></div>`).join('')}</div>`;
      }).join('') + '<p class="note">Bars on a log scale. One evening, one machine; broker speed varies from day to day.</p>';
    }
    const f = latest && latest.forecast_full_alerts, fb = tm && tm.full_alerts_best;
    let html = '';
    if (f && f.best && ok(f.alerts) && ok(f.best.seconds)) {
      html += `<p><span class="tag tag--f">forecast</span> Downloading the full alerts, with images, for the latest Set B (${fmt(f.alerts)} alerts) would take about <b>${dur(f.best.seconds)}</b> through ${esc(f.best.route)} (from ${esc(f.best.based_on)}). Not downloaded. ${f.note ? esc(f.note.charAt(0).toUpperCase() + f.note.slice(1)) + '.' : ''}</p>`;
    }
    if (fb && ok(fb.alerts) && ok(fb.seconds)) {
      html += `<p><span class="tag tag--m">measured</span> A full-size set: ${fmt(fb.alerts)} alerts in <b>${dur(fb.seconds)}</b> through ${esc(fb.route)} (${esc(fb.measured || '')}; ${esc(fb.how || '')}).</p>`;
    }
    $('forecast').innerHTML = html; $('forecast').hidden = !html;
  }

  /* ---------- explainer height (same origin only) ---------- */
  function fitExplainer() {
    const f = $('explainer');
    const fit = () => { try { const w = f.contentDocument.querySelector('.wrap'); const h = w ? Math.ceil(w.getBoundingClientRect().bottom) + 8 : 0; if (h > 200) f.style.height = h + 'px'; } catch { /* other origin: keep the CSS height */ } };
    f.addEventListener('load', () => { fit(); setTimeout(fit, 600); });
    window.addEventListener('resize', () => setTimeout(fit, 200));
  }

  /* ---------- go ---------- */
  async function main() {
    fitExplainer();
    const isEx = (d) => d && typeof d === 'object' && d.box && d.hourly;
    const [ex, tm, lt] = await Promise.all([
      getJSON('explore.json', isEx),
      getJSON('timings.json', (d) => d && Array.isArray(d.rows)),
      getJSON('latest.json', (d) => d && d.counts),
    ]);
    EX = ex.d;
    renderNow(EX); renderDays(EX);
    setupPicker(EX);  // the picker works without the hourly table too
    setupPairs(EX); renderSpeed(tm.d, lt.d);
    if (EX) {
      const stale = EX.stale && typeof EX.stale === 'object' ? Object.keys(EX.stale) : [];
      $('asof').textContent = `Statistics made by the last main run, ${when(D(EX.generated_utc))}${ex.old ? ` (shown from this browser's copy of ${when(new Date(ex.old))}: the latest file could not be read)` : ''}${stale.length ? `; kept from an earlier run: ${stale.join(', ')}` : ''}.`;
    } else {
      $('asof').textContent = 'The published statistics could not be read right now.';
    }
    if (lt.d && lt.d.window && lt.d.window.start_utc) {
      const ws = D(lt.d.window.start_utc), we = new Date(D(lt.d.window.end_utc) - 1);
      MAINW = day(ws) === day(we) ? `${day(ws)} ${ws.getUTCFullYear()} (UTC)` : `${day(ws)} to ${day(we)} ${we.getUTCFullYear()} (UTC)`;
      const c = lt.d.counts || {};
      $('main-run-text').textContent = `Sections 3 and 4 come from the last main science run: time window ${MAINW}, ${fmt(c.A0)} alerts → Set A ${fmt(c.A)} → Set B ${fmt(c.B)}. Your run above does not change them.`;
      $('pairs-window').textContent = `for its time window, ${MAINW}`;
    }
    if (lt.d && lt.d.counts) $('differ-note').textContent = `Example, the last main run: Set A ${fmt(lt.d.counts.A)} objects from ${fmt(lt.d.counts.A0)} alerts (Lasair + Sherlock). A quick run on the same day finds far more, because it skips the catalogue filter.`;
  }
  main();
})();
