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

  /* ---------- 4. pairs: the last main run by default; the visitor's run as soon as its Part B is done; any listed run on request ---------- */
  // one data shape for every source: {key, kind, label, pairs: [[i, j, sep, gap]], inA(i), setA, setB, total, truncated, window}
  const U = (s) => new Date(/Z$|[+-]\d\d:?\d\d$/.test(String(s)) ? s : s + 'Z');
  const PR = { cur: null, data: {}, list: [], own: [], load: {}, mainKey: 'main' };
  const winText = (w) => {
    if (!w || !w.t1_utc || !w.t2_utc) return '';
    const a = U(w.t1_utc), b = U(w.t2_utc);
    if (Number.isNaN(a.getTime()) || Number.isNaN(b.getTime())) return '';
    return day(a) === day(b) ? `${day(a)}, ${hm(a)} → ${hm(b)} UTC` : `${day(a)} ${hm(a)} → ${day(b)} ${hm(b)} UTC`;
  };
  function fromExplore(ex) {
    const p = ex && ex.pairs;
    if (!p || !Array.isArray(p.pairs) || !Array.isArray(p.object_in_set_a) || !ok(p.set_a_objects)) return null;
    const inA = p.object_in_set_a;
    const pairs = p.pairs.filter((r) => Array.isArray(r) && r.length >= 4 && ok(r[2]) && ok(r[3]));
    return { key: 'main', kind: 'main', pairs, inA: (i) => !!inA[i], setA: p.set_a_objects, setB: null, total: pairs.length, truncated: false };
  }
  function optionLabel(e, own) {
    const k = own ? 'Your run' : e.kind === 'daily' ? 'Main run' : 'Website run';
    return `${k} · ${winText(e.window) || e.run}${ok(e.set_b) ? ` · Set B ${fmt(e.set_b)}` : ''}`;
  }
  function renderWhich() {
    const sel = $('pairs-run');
    if (!sel) return;
    const opts = [`<option value="main">Last main run${MAINW ? ` · ${esc(MAINW)}` : ''} (default)</option>`];
    const listed = new Set(PR.list.map((e) => e.run));
    PR.own.filter((e) => !listed.has(e.run)).forEach((e) => opts.push(`<option value="${esc(e.run)}">${esc(optionLabel(e, true))}</option>`));
    PR.list.forEach((e) => opts.push(`<option value="${esc(e.run)}">${esc(optionLabel(e, PR.own.some((o) => o.run === e.run)))}</option>`));
    sel.innerHTML = opts.join('');
    sel.value = PR.cur && PR.cur.key ? PR.cur.key : 'main';
    $('pairs-which').hidden = opts.length < 2;
  }
  function choose(key) {
    if (key === 'main' || PR.data[key]) { PR.cur = key === 'main' ? PR.main : PR.data[key]; $('pairs-msg').textContent = ''; renderWhich(); drawPairs(); return; }
    if (!window.ASL.ask) return;
    $('pairs-msg').textContent = 'Fetching the pairs of that run…';
    PR.load[key] = { parts: {}, n: 0, head: null };
    window.ASL.ask('pairs', { run: key }).catch(() => { $('pairs-msg').textContent = 'Could not reach the request service. Please try again later.'; });
  }
  // replies for section 4, handed over by run.js: runs_list, pairs (in parts), not_found / refused / failed for a pairs request
  window.ASL.onPairs = (m, own) => {
    if (m.event === 'runs_list') { PR.list = (Array.isArray(m.items) ? m.items : []).filter((e) => e && typeof e.run === 'string' && /^[\w.:-]{1,80}$/.test(e.run)); renderWhich(); return; }
    if (m.event !== 'pairs') { $('pairs-msg').textContent = String(m.reason || 'Those pairs are not available.'); renderWhich(); return; }
    const key = String(m.pairs_of || '');
    if (!/^[\w.:-]{1,80}$/.test(key) || !Number.isInteger(m.part) || !Number.isInteger(m.parts) || m.parts < 1 || m.parts > 2000) return;
    const L = PR.load[key] = PR.load[key] || { parts: {}, n: 0, head: null };
    L.n = m.parts;
    if (m.part === 1) L.head = m; else if (Array.isArray(m.rows)) L.parts[m.part] = m.rows;
    if (own && m.part === 1 && m.entry) { PR.own = PR.own.filter((e) => e.run !== key); PR.own.unshift({ ...m.entry, run: key }); }
    if (!L.head || Object.keys(L.parts).length < L.n - 1) { if (PR.cur && PR.cur.key !== key) $('pairs-msg').textContent = `Pairs arriving: part ${Object.keys(L.parts).length + (L.head ? 1 : 0)} of ${L.n}…`; return; }
    const h = L.head, ia = typeof h.in_set_a === 'string' ? h.in_set_a : '';
    const rows = []; for (let k = 2; k <= L.n; k++) rows.push(...(L.parts[k] || []));
    const e = h.entry && typeof h.entry === 'object' ? h.entry : {};
    PR.data[key] = {
      key, kind: own ? 'own' : e.kind === 'daily' ? 'daily' : 'webA', window: e.window, how: e.how,
      pairs: rows.filter((r) => Array.isArray(r) && r.length >= 4 && Number.isInteger(r[0]) && Number.isInteger(r[1]) && ok(r[2]) && ok(r[3])),
      inA: (i) => ia[i] === '1', setA: N(h.set_a_objects), setB: N(h.set_b_objects), total: N(h.pairs_total), truncated: !!h.truncated,
    };
    delete PR.load[key];
    $('pairs-msg').textContent = '';
    PR.cur = PR.data[key]; renderWhich(); drawPairs();
    if (own) $('pairs-msg').textContent = 'Now showing your run. Choose another run above.';
  };
  const KIND = { main: ['kind--main', 'Main science run'], daily: ['kind--main', 'Main science run'], own: ['kind--demo', 'Your run'], webA: ['kind--demo', 'Website run'] };
  function drawPairs() {
    const d = PR.cur;
    const tag = $('pairs-kind'); const kk = KIND[d ? d.kind : 'main'];
    tag.className = `kind ${kk[0]}`; tag.textContent = kk[1];
    $('pairs-window').textContent = d && d.kind !== 'main' ? (winText(d.window) ? `for its time window, ${winText(d.window)}` : 'for its time window') : MAINW ? `for its time window, ${MAINW}` : 'for its time window';
    if (!d) { $('pairs-out').innerHTML = '<p class="note">No pairs available right now.</p>'; return; }
    const x = Number($('px').value), t = Number($('pt').value);
    $('px-out').textContent = `${x.toFixed(1)}″`; $('pt-out').textContent = `${t} d`;
    const pairs = d.pairs;
    let nk = 0; const extra = new Set();
    for (const r of pairs) { if (r[2] <= x && r[3] <= t) { nk++; if (!d.inA(r[0])) extra.add(r[0]); if (!d.inA(r[1])) extra.add(r[1]); } }
    const B = (d.setA || 0) + extra.size;
    const many = pairs.length > 12;
    const nums = `<div><p class="big">${ok(d.setA) ? fmt(B) : '–'}<small>objects in Set B</small></p>
        <p class="note">${fmt(d.setA)} new objects (Set A, blue) + ${fmt(extra.size)} neighbour${extra.size === 1 ? '' : 's'} outside Set A (pink) within ${x.toFixed(1)}″ and ${t} day${t === 1 ? '' : 's'}. ${fmt(nk)} of ${fmt(pairs.length)} pairs kept.${d.truncated && ok(d.total) ? ` This run has ${fmt(d.total)} pairs; the first ${fmt(pairs.length)} are shown, so the counts here are lower than the run's.` : ''}${d.kind === 'main' && pairs.length < 10 ? ' Few pairs tonight because LSST sent few alerts; on a full night there are thousands.' : ''}${d.kind === 'main' ? ' The main run uses 10″ and 100 days.' : ''}</p></div>`;
    const out = $('pairs-out');
    out.classList.toggle('is-many', many);
    if (!many) {
      // a small sky sketch: each pair drawn at its real separation; circle = x
      const n = Math.max(1, pairs.length), cell = 92, W = cell * n, H = 128, sc = (cell / 2 - 8) / 10;
      const svg = pairs.map((r, i) => {
        const cx = cell * (i + 0.5), cy = 50, k = r[2] <= x && r[3] <= t, dx = Math.min(r[2], 10) * sc;
        return `<circle cx="${cx - dx / 2}" cy="${cy}" r="${Math.max(0.5, x * sc)}" fill="rgba(127,178,255,.06)" stroke="rgba(127,178,255,.4)" stroke-dasharray="3 3"/>
          <line x1="${cx - dx / 2}" y1="${cy}" x2="${cx + dx / 2}" y2="${cy}" stroke="${k ? '#7fb2ff' : 'rgba(255,255,255,.18)'}" stroke-width="1.5"/>
          <circle cx="${cx - dx / 2}" cy="${cy}" r="5" fill="#7fb2ff"/>
          <circle cx="${cx + dx / 2}" cy="${cy}" r="5" fill="${k ? '#ff9fcf' : 'rgba(255,159,207,.25)'}"/>
          <text x="${cx}" y="${cy + 64}" text-anchor="middle" fill="#8a93a9" font-size="10" font-family="IBM Plex Mono, monospace">${r[2].toFixed(1)}″ · ${r[3].toFixed(1)} d</text>`;
      }).join('');
      out.innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${pairs.length} pairs, ${nk} kept">${svg}</svg>${nums}`;
      return;
    }
    // many pairs: every pair is a dot, separation against time gap; the box is the limits you set
    out.innerHTML = `<figure class="scatter"><canvas id="pairs-cv" role="img" aria-label="${fmt(pairs.length)} pairs by separation and time gap, ${fmt(nk)} inside your limits"></canvas>
      <figcaption class="lc__legend"><span><i style="background:#ff9fcf"></i>kept, adds a neighbour outside Set A</span><span><i style="background:#7fb2ff"></i>kept, both in Set A</span><span><i style="background:rgba(195,201,216,.35)"></i>outside your limits</span><span>time gap on a log scale</span></figcaption></figure>${nums}`;
    scatter(d, x, t, nk);
  }
  function scatter(d, x, t) {
    const cv = $('pairs-cv'); if (!cv) return;
    const Wc = Math.max(260, Math.round(cv.parentElement.clientWidth)), Hc = Wc < 520 ? 230 : 280;
    const dpr = Math.min(2, window.devicePixelRatio || 1);
    cv.style.width = `${Wc}px`; cv.style.height = `${Hc}px`; cv.width = Math.round(Wc * dpr); cv.height = Math.round(Hc * dpr);
    const g = cv.getContext('2d'); g.setTransform(dpr, 0, 0, dpr, 0, 0);
    const L = 50, R = 10, T = 10, Bm = 34;
    const xm = Math.max(Number($('px').max) || 10, ...d.pairs.map((r) => r[2])), tm = Math.max(Number($('pt').max) || 100, ...d.pairs.map((r) => r[3]));
    // time gap on a log-like scale (most gaps are minutes, a few are weeks): log10(1 + minutes)
    const tf = (v) => Math.log10(1 + v * 1440);
    const X = (v) => L + (v / xm) * (Wc - L - R), Y = (v) => T + (1 - tf(v) / tf(tm)) * (Hc - T - Bm);
    g.clearRect(0, 0, Wc, Hc);
    g.font = '10px "IBM Plex Mono", monospace'; g.fillStyle = '#8a93a9'; g.strokeStyle = 'rgba(255,255,255,.08)'; g.lineWidth = 1;
    for (let v = 0; v <= xm + 1e-9; v += xm > 20 ? 5 : 2) { g.beginPath(); g.moveTo(X(v), T); g.lineTo(X(v), Hc - Bm); g.stroke(); g.textAlign = 'center'; g.fillText(`${v}″`, X(v), Hc - Bm + 14); }
    [[0, '0'], [1 / 1440, '1 min'], [10 / 1440, '10 min'], [1 / 24, '1 h'], [1, '1 d'], [10, '10 d'], [100, '100 d'], [1000, '1000 d']].filter(([v, lab]) => v <= tm + 1e-9 && !(Wc < 520 && lab === '1 min')).forEach(([v, lab]) => { g.beginPath(); g.moveTo(L, Y(v)); g.lineTo(Wc - R, Y(v)); g.stroke(); g.textAlign = 'right'; g.fillText(lab, L - 6, Y(v) + 3.5); });
    g.textAlign = 'left'; g.fillText('separation on the sky →', L, Hc - 4);
    g.fillStyle = 'rgba(127,178,255,.07)'; g.fillRect(X(0), Y(t), X(x) - X(0), Y(0) - Y(t));
    g.strokeStyle = 'rgba(127,178,255,.7)'; g.setLineDash([4, 3]); g.strokeRect(X(0) + 0.5, Y(t) + 0.5, X(x) - X(0), Y(0) - Y(t)); g.setLineDash([]);
    const r0 = (d.pairs.length > 5000 ? 1.4 : d.pairs.length > 1000 ? 1.8 : 2.4) * (Wc < 520 ? 0.7 : 1);
    const layers = [[], [], []];
    for (const p of d.pairs) layers[p[2] <= x && p[3] <= t ? (d.inA(p[0]) && d.inA(p[1]) ? 1 : 2) : 0].push(p);
    [['rgba(195,201,216,.28)', layers[0]], ['rgba(127,178,255,.8)', layers[1]], ['rgba(255,159,207,.85)', layers[2]]].forEach(([c, ps]) => {
      g.fillStyle = c; g.beginPath();
      for (const p of ps) { const px = X(p[2]), py = Y(p[3]); g.moveTo(px + r0, py); g.arc(px, py, r0, 0, 6.2832); }
      g.fill();
    });
  }
  function setupPairs(ex) {
    PR.main = fromExplore(ex);
    PR.cur = PR.main;
    $('px').addEventListener('input', drawPairs); $('pt').addEventListener('input', drawPairs);
    $('pairs-run').addEventListener('change', (e) => choose(e.target.value));
    let rt = 0; window.addEventListener('resize', () => { clearTimeout(rt); rt = setTimeout(() => { if ($('pairs-cv')) drawPairs(); }, 150); });
    renderWhich(); drawPairs();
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
      $('main-run-text').textContent = `Section 3, and section 4 unless you choose another run there, come from the last main science run: time window ${MAINW}, ${fmt(c.A0)} alerts → Set A ${fmt(c.A)} → Set B ${fmt(c.B)}. Your run above does not change section 3.`;
      renderWhich(); drawPairs();
    }
    if (lt.d && lt.d.counts) $('differ-note').textContent = `Example, the last main run: Set A ${fmt(lt.d.counts.A)} objects from ${fmt(lt.d.counts.A0)} alerts (Lasair + Sherlock). A quick run on the same day finds far more, because it skips the catalogue filter.`;
  }
  main();
})();
