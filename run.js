/* Alert Stream Lab: the run console (section 2).
 * Requests go to the Ably channel run-req (REST, no open connection): options, start, rerun, proceed, show,
 * full_download, runs, pairs, each with its own id. Replies come on run-status; they are read from its history every 2 s while
 * something is running, from the time of the last message seen, and only replies with one of this page's ids are
 * used. Long lists (the Set B table, the stamps) arrive in parts. Replies are only shown: every number is checked
 * (finite, >= 0), ids must be digits, images must be plain base64 PNG.
 */
(() => {
  const A = window.ASL || {};
  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const ok = (x) => typeof x === 'number' && Number.isFinite(x) && x >= 0;
  const fmt = (x) => (ok(x) ? Math.round(x).toLocaleString('en-US') : '–');
  const gib = (x) => (ok(x) ? `${x < 1 ? x.toFixed(2) : x.toFixed(1)} GiB` : '–');
  const dur = (s) => {
    if (!ok(s)) return '–';
    if (s < 60) return `${s < 10 ? s.toFixed(1) : Math.round(s)} s`;
    const m = Math.floor(s / 60), r = Math.round(s % 60);
    return m < 60 ? `${m} min${r ? ` ${r} s` : ''}` : `${Math.floor(m / 60)} h ${m % 60} min`;
  };
  // an estimate is [low, high] seconds; step C sends {lightcurves_s, stamps_s}, added up here
  const sumEst = (e) => { if (Array.isArray(e) || !e || typeof e !== 'object') return e; const k = [e.lightcurves_s, e.stamps_s].filter((x) => Array.isArray(x) && ok(x[0]) && ok(x[1])); return k.length ? [k.reduce((a, x) => a + x[0], 0), k.reduce((a, x) => a + x[1], 0)] : null; };
  const range = (e0) => { const e = sumEst(e0); return Array.isArray(e) && ok(e[0]) && ok(e[1]) ? (Math.round(e[0]) === Math.round(e[1]) ? `about ${dur(e[1])}` : `${dur(e[0])} to ${dur(e[1])}`) : ''; };
  const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  const when = (d) => `${d.getUTCDate()} ${MON[d.getUTCMonth()]} ${d.getUTCFullYear()}, ${String(d.getUTCHours()).padStart(2, '0')}:${String(d.getUTCMinutes()).padStart(2, '0')} UTC`;
  const mjd2date = (m) => new Date((m - 40587) * 86400e3);
  const date2mjd = (d) => d.getTime() / 86400e3 + 40587;
  const isId = (s) => typeof s === 'string' && /^\d{1,20}$/.test(s);
  const isPng = (s) => typeof s === 'string' && s.length < 400000 && /^[A-Za-z0-9+/]+=*$/.test(s);

  const STEPS = ['A00', 'A0', 'A', 'B', 'C'];
  const STEP_NAME = { A00: 'Alerts in the window', A0: 'New objects', A: 'Set A · the filters', B: 'Set B · neighbours in space and time', C: 'Light curves and stamps', full: 'Full download' };
  const FIRST_STEP_OF = { t2: 'A00', window_hours: 'A00', lookback_days: 'A0', partb_broker: 'B', partb_method: 'B', lightcurve_broker: 'C', stamp_broker: 'C' };
  const BROKER = { pittgoogle: 'Pitt-Google', babamul: 'Babamul', alerce: 'ALeRCE', fink: 'Fink', fink_xmatch: 'Fink (cross-match)', lasair: 'Lasair', antares: 'ANTARES', ampel: 'AMPEL' };
  const bname = (k) => BROKER[k] || String(k);
  const BAND = { u: '#a78bfa', g: '#4ade80', r: '#f87171', i: '#fbbf24', z: '#7fb2ff', y: '#f0abfc' };
  const METHOD = { 1: 'Method 1 · object positions', 2: 'Method 2 · alert positions' };

  /* what the worker offers; replaced by its own "options" reply */
  let OPT = {
    defaults: { t2: 'now', window_hours: 24, lookback_days: 0, partb_broker: 'pittgoogle', partb_method: 1, lightcurve_broker: 'babamul', stamp_broker: 'lasair' },
    limits: { window_hours_max: 360, lookback_days_max: 100, pittgoogle_ask_above: 2000, group_shown_max: 4, stamps_shown_max: 6 },
    partb_brokers: {
      pittgoogle: { available: true, methods: [1, 2], note: 'reads BigQuery' }, babamul: { available: true, methods: [1, 2], note: 'Method 1 is approximate near the radius' },
      alerce: { available: true, methods: [1, 2], note: 'slow' }, fink: { available: true, methods: [1, 2], note: 'at most 10,000 Set A objects' },
    },
    lightcurve_brokers: { babamul: { available: true }, pittgoogle: { available: true, note: 'reads BigQuery' }, alerce: { available: true }, fink: { available: true } },
    stamp_brokers: { lasair: { available: true, note: 'gaps filled from ALeRCE' }, babamul: { available: true }, alerce: { available: true, note: 'slow; at most 2,000 alerts per run' } },
  };
  const cfg = { lookback_days: 0, partb_broker: 'pittgoogle', partb_method: 1, lightcurve_broker: 'babamul', stamp_broker: 'lasair' };

  /* ---------------------------------------------------------------- transport */
  const mine = new Map();          // request id sent from this page -> its action
  const side = new Set();          // ids of section 4 requests still waiting for their answer
  const seen = new Set();          // Ably message ids already handled
  let since = 0, offset = 0, timer = null, lastHeard = 0, upAt = 0, optWait = false;
  const rid = () => Array.from(crypto.getRandomValues(new Uint8Array(12)), (b) => 'abcdefghijklmnopqrstuvwxyz0123456789'[b % 36]).join('');
  const parse = (d) => { try { return typeof d === 'string' ? JSON.parse(d) : d; } catch { return null; } };

  async function serverTime() {
    try { const r = await fetch('https://main.realtime.ably.net/time', { cache: 'no-store' }); const t = await r.json(); if (Array.isArray(t) && ok(t[0])) offset = t[0] - Date.now(); } catch { /* keep the local clock */ }
  }
  async function look() {
    try {
      const r = await fetch(`${A.ABLY}${A.STATUS}/messages?direction=forwards&limit=1000&start=${Math.floor(since)}`, { headers: A.AH, cache: 'no-store' });
      if (!r.ok) return;
      const list = await r.json();
      if (!Array.isArray(list)) return;
      for (const m of list) {
        if (!m || seen.has(m.id)) continue;
        seen.add(m.id);
        if (ok(m.timestamp)) since = Math.max(since, m.timestamp - 1);
        const d = parse(m.data);
        if (d && typeof d === 'object' && mine.has(d.id)) { lastHeard = Date.now(); try { handle(d); } catch (e) { /* one bad reply never stops the page */ } }
      }
    } catch { /* again at the next look */ }
    watchdog();
  }
  function listen() { if (!timer) { timer = setInterval(look, 2000); } }
  // listen while anything is still expected from the server
  const needed = () => busy || optWait || side.size > 0 || (view && !view.done) || !!(run && run.full && run.full.state === 'run');
  function quiet() { if (timer && !needed()) { clearInterval(timer); timer = null; } }
  async function send(action, fields) {
    const id = rid();
    mine.set(id, action);
    if (!since) since = Date.now() + offset - 5000;
    const body = { action, id, ...fields };
    const r = await fetch(`${A.ABLY}${A.REQ}/messages`, { method: 'POST', headers: { ...A.AH, 'Content-Type': 'application/json' }, body: JSON.stringify({ name: action, data: body }) });
    if (!r.ok) throw new Error(String(r.status));
    lastHeard = Date.now();
    listen();
    return id;
  }

  /* ---------------------------------------------------------------- state */
  let run = null;          // {name, settings, window, steps: {A00: {...}}, from}
  let busy = false;        // a start, rerun or proceed is going on
  const tables = {};       // run name -> {parts: {}, n, columns, rows}
  let view = null;         // the object shown: {object_id, how, shown: [], objects: {id: {...}}}
  let page = 0, onlyX = false, findText = '';

  const blankSteps = () => Object.fromEntries(STEPS.map((s) => [s, { state: 'wait' }]));

  function status(text, kind = '') { const el = $('run-msg'); el.textContent = text; el.dataset.kind = kind; }
  function watchdog() {
    if (!needed()) return;
    const silent = Date.now() - lastHeard;
    if (silent > 600000) {   // 10 minutes without a word: stop waiting
      optWait = false;
      if (busy) busy = false;
      if (view && !view.done) view.done = true;
      if (run && run.full && run.full.state === 'run') run.full = { state: 'failed', reason: 'No answer from the server.' };
      renderAll(); status('No answer from the server for 10 minutes; the page stopped waiting. Please try again later.', 'warn'); quiet();
    } else if (silent > 75000 && optWait && !busy && !view) { optWait = false; quiet(); }
    else if (silent > 75000 && !optWait) status('No word from the server for over a minute. It may be offline or very busy; the page keeps listening.', 'warn');
  }

  /* ---------------------------------------------------------------- settings form */
  function selectHTML(id, table, value) {
    return Object.entries(table).map(([k, v]) => `<option value="${esc(k)}" ${k === value ? 'selected' : ''} ${v && v.available ? '' : 'disabled'}>${esc(bname(k))}${v && v.available ? '' : ' (not available)'}</option>`).join('');
  }
  function renderForm() {
    const L = OPT.limits || {};
    $('cfg-l').max = String(ok(L.lookback_days_max) ? L.lookback_days_max : 100);
    $('cfg-b').innerHTML = selectHTML('cfg-b', OPT.partb_brokers || {}, cfg.partb_broker);
    $('cfg-lc').innerHTML = selectHTML('cfg-lc', OPT.lightcurve_brokers || {}, cfg.lightcurve_broker);
    $('cfg-st').innerHTML = selectHTML('cfg-st', OPT.stamp_brokers || {}, cfg.stamp_broker);
    $('cfg-l').value = String(cfg.lookback_days);
    renderMethods(); notes();
  }
  function renderMethods() {
    const b = (OPT.partb_brokers || {})[cfg.partb_broker] || {};
    const ms = Array.isArray(b.methods) ? b.methods : [];
    if (!ms.includes(cfg.partb_method) && ms.length) cfg.partb_method = ms[0];
    $('cfg-m').innerHTML = [1, 2].map((m) => `<label class="seg ${ms.includes(m) ? '' : 'is-off'}"><input type="radio" name="cfg-m" value="${m}" ${cfg.partb_method === m ? 'checked' : ''} ${ms.includes(m) ? '' : 'disabled'}><span>${esc(METHOD[m])}</span></label>`).join('');
  }
  function notes() {
    const n = (t, k) => { const v = (OPT[t] || {})[k]; return v && v.note ? v.note : ''; };
    $('cfg-b-note').textContent = n('partb_brokers', cfg.partb_broker);
    $('cfg-lc-note').textContent = n('lightcurve_brokers', cfg.lightcurve_broker);
    $('cfg-st-note').textContent = n('stamp_brokers', cfg.stamp_broker);
    const unavailable = Object.entries(OPT.partb_brokers || {}).filter(([, v]) => v && !v.available).map(([k, v]) => `${bname(k)} (${v.note || 'not available'})`);
    $('cfg-off').textContent = unavailable.length ? `Not available for Part B: ${unavailable.join(', ')}.` : '';
  }
  function wireForm() {
    $('cfg-l').addEventListener('input', (e) => { const v = Number(e.target.value); if (Number.isFinite(v) && v >= 0) cfg.lookback_days = Math.min(v, Number($('cfg-l').max)); changed(); });
    $('cfg-b').addEventListener('change', (e) => { cfg.partb_broker = e.target.value; renderMethods(); notes(); changed(); });
    $('cfg-m').addEventListener('change', (e) => { if (e.target.name === 'cfg-m') { cfg.partb_method = Number(e.target.value); changed(); } });
    $('cfg-lc').addEventListener('change', (e) => { cfg.lightcurve_broker = e.target.value; notes(); changed(); });
    $('cfg-st').addEventListener('change', (e) => { cfg.stamp_broker = e.target.value; notes(); changed(); });
    $('run').addEventListener('click', () => start());
    $('rerun').addEventListener('click', () => rerun());
  }
  function settingsNow() {
    const w = A.window ? A.window() : { t2: 'now', hours: 24 };
    return { t2: w.t2, window_hours: w.hours, lookback_days: cfg.lookback_days, partb_broker: cfg.partb_broker, partb_method: cfg.partb_method, lightcurve_broker: cfg.lightcurve_broker, stamp_broker: cfg.stamp_broker };
  }
  // the first step a re-run would start at; null = nothing changed
  function rerunFrom() {
    if (!run || !run.settings) return null;
    const now = settingsNow(), before = run.settings;
    const ch = Object.keys(FIRST_STEP_OF).filter((k) => String(now[k]) !== String(before[k]));
    if (!ch.length) return null;
    // "now" means a new window every time: the window changed only if the user moved it
    return STEPS[Math.min(...ch.map((k) => STEPS.indexOf(FIRST_STEP_OF[k])))];
  }
  function changed() {
    const keyless = !A.ABLY_KEY;
    const from = rerunFrom();
    const canRe = run && run.name && from && from !== 'A00' && !busy;
    $('run').disabled = keyless || upAt === -1 || busy;
    $('rerun').hidden = !canRe;
    if (canRe) $('rerun').lastChild.textContent = `Re-run from step ${from}`;
    if (keyless) status('Live runs are not connected yet.');
    else if (upAt === -1 && !busy) status('The pipeline is offline right now; please try again later.', 'warn');
  }

  /* ---------------------------------------------------------------- actions */
  async function start() {
    if (busy) return;
    const s = settingsNow();
    busy = true; changed();
    run = { name: null, settings: s, steps: blankSteps(), window: null, from: null, pending: true };
    view = null; renderAll();
    status('Request sent…');
    try { await send('start', { settings: s }); } catch { busy = false; run = null; renderAll(); status('Could not reach the request service. Please try again later.', 'warn'); changed(); }
  }
  async function rerun() {
    if (busy || !run || !run.name) return;
    const from = rerunFrom();
    const s = settingsNow(), ch = {};
    Object.keys(FIRST_STEP_OF).forEach((k) => { if (String(s[k]) !== String(run.settings[k])) ch[k] = s[k]; });
    busy = true; changed();
    status(`Re-run from step ${from} sent…`);
    try { await send('rerun', { run: run.name, settings: ch }); } catch { busy = false; status('Could not reach the request service. Please try again later.', 'warn'); changed(); }
  }
  async function proceed() {
    if (!run || !run.name) return;
    busy = true; run.confirm = null; renderSteps(); changed();
    status('Going on with step B…');
    try { await send('proceed', { run: run.name }); } catch { busy = false; status('Could not reach the request service. Please try again later.', 'warn'); changed(); }
  }
  async function show(fields) {
    if (!run || !run.name || (view && !view.done)) return;
    view = { pending: true, objects: {}, shown: [], done: false };
    renderView();
    try { await send('show', { run: run.name, ...fields }); } catch { view = null; renderView(); status('Could not reach the request service. Please try again later.', 'warn'); }
  }
  async function fullDownload() {
    if (!run || !run.name || (run.full && run.full.state === 'run')) return;
    run.full = { state: 'run', est: null, t0: Date.now() };
    renderFull();
    try { await send('full_download', { run: run.name }); } catch { run.full = null; renderFull(); status('Could not reach the request service. Please try again later.', 'warn'); }
  }
  function endBusy() { busy = false; changed(); quiet(); }
  // section 4 (try.js) asks for the list of runs and for one run's pairs; the answers go to A.onPairs
  A.ask = async (action, fields) => { const id = await send(action, fields); side.add(id); setTimeout(() => { side.delete(id); quiet(); }, 120000); return id; };
  function toPairs(m, own) { if (A.onPairs) { try { A.onPairs(m, own); } catch { /* section 4 only */ } } }

  /* ---------------------------------------------------------------- replies */
  function handle(m) {
    const ev = m.event, act = mine.get(m.id);
    // section 4: the run list and pairs; a run's own pairs come with its start/rerun/proceed id, right after its Set B
    if (act === 'runs' || act === 'pairs') {
      if (ev === 'pairs' && !(Number.isInteger(m.part) && m.part < m.parts)) side.delete(m.id);
      if (ev !== 'pairs') side.delete(m.id);
      toPairs(m, false); quiet(); return;
    }
    if (ev === 'pairs') { toPairs(m, true); return; }
    if (ev === 'options') { if (m.partb_brokers && m.defaults) { OPT = m; const d = m.defaults; ['lookback_days', 'partb_broker', 'partb_method', 'lightcurve_broker', 'stamp_broker'].forEach((k) => { if (d[k] != null && !run) cfg[k] = k === 'partb_method' || k === 'lookback_days' ? Number(d[k]) : d[k]; }); renderForm(); } optWait = false; quiet(); return; }
    if (ev === 'run_started') {
      const prev = run && run.name ? run : null;
      const from = STEPS.includes(m.from_step) ? m.from_step : 'A00';
      const steps = blankSteps();
      if (prev && m.from_run === prev.name) STEPS.slice(0, STEPS.indexOf(from)).forEach((s) => { steps[s] = { ...prev.steps[s], state: prev.steps[s].state === 'done' ? 'reused' : prev.steps[s].state }; });
      run = { name: String(m.run || ''), settings: m.settings || settingsNow(), steps, window: prev && from !== 'A00' ? prev.window : null, from: m.from_run ? from : null, t0: Date.now() };
      if (prev && from === 'C' && tables[prev.name]) tables[run.name] = tables[prev.name];   // Set B unchanged: the worker does not send it again
      view = null; page = 0;
      status(m.from_run ? `Re-run started from step ${from}.` : 'Run started.');
      renderAll(); return;
    }
    if (!run || (m.run && run.name && m.run !== run.name && ev !== 'refused')) return;
    const st = run.steps[m.step];
    if (ev === 'step_started') {
      if (m.step === 'full') { run.full = { ...(run.full || {}), state: 'run', est: m.estimate_s, t0: Date.now() }; renderFull(); return; }
      if (st) { Object.assign(st, { state: 'run', est: m.estimate_s, t0: Date.now(), elapsed: 0 }); renderSteps(); }
      status(`Step ${m.step}: ${STEP_NAME[m.step] || ''}…`);
      return;
    }
    if (ev === 'step_progress') {
      if (m.step === 'full' && run.full) { if (m.estimate_s) run.full.est = m.estimate_s; renderFull(); return; }
      if (st) { st.elapsed = m.elapsed_s; if (m.estimate_s) st.est = m.estimate_s; renderSteps(); } return;
    }
    if (ev === 'step_done') {
      if (st) { Object.assign(st, { state: 'done', summary: m.summary || {} }); }
      if (m.step === 'A00' && m.window) run.window = m.window;
      renderSteps(); return;
    }
    if (ev === 'needs_confirmation') { if (st) st.state = 'ask'; run.confirm = m; endBusy(); status('Step B needs your go-ahead.', 'warn'); renderSteps(); return; }
    if ((ev === 'refused' || ev === 'failed') && act === 'show') {
      if (view) { view.done = true; if (!view.object_id) view = null; renderView(); }
      if (run.steps.C && run.steps.C.state === 'run') run.steps.C = { state: 'wait' };
      $('setb-msg').textContent = ev === 'failed' ? 'The object could not be fetched. Please try again later.' : String(m.reason || 'Not shown.');
      renderSteps(); quiet(); return;
    }
    if ((ev === 'refused' || ev === 'failed') && act === 'full_download') { run.full = { state: ev, reason: ev === 'failed' ? 'The download stopped with an error. Please try again later.' : m.reason }; renderFull(); quiet(); return; }
    if (ev === 'refused') {
      if (m.step === 'show') { if (view) { view = null; renderView(); } $('setb-msg').textContent = String(m.reason || 'Not shown.'); quiet(); return; }
      if (m.step === 'full') { run.full = { state: 'refused', reason: m.reason }; renderFull(); quiet(); return; }
      if (st) { st.state = 'refused'; st.reason = m.reason; st.hint = m.hint; }
      if (m.step === 'settings' || m.step === 'request' || m.step === 'proceed') { if (run && !run.name) run = null; renderAll(); }
      status(`Not run: ${String(m.reason || 'refused')}.`, 'warn');
      endBusy(); renderSteps(); return;
    }
    if (ev === 'failed') {
      if (m.step === 'full') { run.full = { state: 'failed', reason: m.reason }; renderFull(); quiet(); return; }
      if (st) { st.state = 'failed'; st.reason = m.reason; }
      if (m.step === 'C' && view && !view.done) { view.done = true; renderView(); }
      status('The run stopped with an error. Please try again later, or change a setting.', 'warn');
      endBusy(); renderSteps(); return;
    }
    if (ev === 'setb_table') {
      const t = tables[run.name] = tables[run.name] || { parts: {}, n: 0 };
      if (Number.isInteger(m.part) && Number.isInteger(m.parts) && m.parts > 0 && m.parts < 500 && Array.isArray(m.items)) {
        t.parts[m.part] = m.items; t.n = m.parts; t.columns = m.columns;
        const have = Object.keys(t.parts).length;
        if (have === t.n) { t.rows = []; for (let k = 1; k <= t.n; k++) t.rows.push(...t.parts[k]); t.rows = t.rows.filter((r) => Array.isArray(r) && r.length >= 9 && isId(r[1])); }
        renderTable();
      }
      return;
    }
    if (ev === 'show_started') {
      if (!view) view = { objects: {}, shown: [], done: false };
      Object.assign(view, { pending: false, object_id: m.object_id, how: m.how, group_size: m.group_size, companions: m.companions, shown: (Array.isArray(m.shown) ? m.shown : []).filter(isId), t0: Date.now() });
      run.steps.C = { state: 'run', t0: Date.now() };
      renderSteps(); renderView(); listen(); return;
    }
    if (ev === 'object_lightcurve') {
      if (!view || !isId(m.object_id)) return;
      const o = view.objects[m.object_id] = view.objects[m.object_id] || { stamps: {} };
      Object.assign(o, { in_set_a: !!m.in_set_a, set_tag: m.set_tag, companions: m.companions, ra: m.ra, dec: m.dec, note: m.note, points: (Array.isArray(m.points) ? m.points : []).filter((p) => Array.isArray(p) && Number.isFinite(p[0]) && typeof p[1] === 'string') });
      renderView(); return;
    }
    if (ev === 'object_stamps') {
      if (!view || !isId(m.object_id)) return;
      const o = view.objects[m.object_id] = view.objects[m.object_id] || { stamps: {} };
      o.alerts_total = m.alerts_total; o.alerts_shown = m.alerts_shown; if (m.note) o.stamp_note = m.note;
      if (Number.isInteger(m.part) && Array.isArray(m.items)) o.stamps[m.part] = m.items;
      renderView(); return;
    }
    if (ev === 'show_done') {
      if (view) { view.done = true; view.seconds = m.seconds; }
      run.steps.C = { state: 'done', summary: { seconds: m.seconds, objects: Array.isArray(m.shown) ? m.shown.length : null } };
      renderSteps(); renderView(); quiet(); return;
    }
    if (ev === 'not_found' && act !== 'show') return;
    if (ev === 'not_found') { if (view && !view.object_id) { view = null; renderView(); } $('setb-msg').textContent = String(m.reason || 'Not in Set B.'); quiet(); return; }
    if (ev === 'offer_full_download') {
      run.offer = { objects: m.objects, estimate: m.estimate || {} };
      run.total_s = (Date.now() - run.t0) / 1000;
      status(`Done: all five steps in ${dur(run.total_s)}.`, 'ok');
      endBusy(); renderFull(); return;
    }
    if (ev === 'full_download_done') { run.full = { state: 'done', summary: m.summary || {} }; renderFull(); quiet(); return; }
  }

  /* ---------------------------------------------------------------- drawing: steps */
  const tile = (title, big, sub, body = '') => `<div class="tile"><h3>${title}</h3>${big ? `<p class="big">${big}</p>` : ''}${sub ? `<p class="note">${sub}</p>` : ''}${body}</div>`;
  const cap = (t) => { const x = String(t || ''); return x.charAt(0).toUpperCase() + x.slice(1); };
  const bars = (pairs, total, cls = '') => `<ul class="rows ${cls}">${pairs.map(([k, v]) => `<li><span>${esc(k)}</span><b>${fmt(v)}</b><span class="bar"><i style="--w:${total ? (100 * v) / total : 0}%"></i></span></li>`).join('')}</ul>`;

  function stepBody(s, x) {
    const u = x.summary || {};
    if (s === 'A00') {
      const w = run.window, off = u.available === false;
      return `<div class="steps__tiles">${off ? tile('Alerts in the window', 'not available', esc(u.note || 'Pitt-Google could not answer; the run goes on without these totals.')) : tile('Alerts in the window', fmt(u.alerts), `${fmt(u.objects)} objects · ${fmt(u.visits)} visits${ok(u.asteroid_alerts) ? ` · ${fmt(u.asteroid_alerts)} asteroid alerts` : ''}`)}
        ${tile('Window', '', w ? `${esc(when(new Date(w.t1_utc + 'Z')))} → ${esc(when(new Date(w.t2_utc + 'Z')))}` : '', off ? '' : `<p class="note">Read from Pitt-Google's archive in ${dur(u.seconds)} (${gib(u.bigquery_gib)}).${u.bigquery_month && ok(u.bigquery_month.left_gib) ? ` This month's query allowance: ${gib(u.bigquery_month.left_gib)} of ${gib(u.bigquery_month.limit_gib)} left.` : ''}${u.note ? ` ${esc(cap(u.note))}${/[.!?]$/.test(u.note) ? '' : '.'}` : ''}</p>`)}</div>`;
    }
    if (s === 'A0') {
      const c = u.by_sherlock_class && typeof u.by_sherlock_class === 'object' ? Object.entries(u.by_sherlock_class).filter(([, v]) => ok(v)).sort((a, b) => b[1] - a[1]) : [];
      const cn = u.count && typeof u.count === 'object' ? u.count : null;
      return `<div class="steps__tiles">${tile('New objects (A0)', fmt(u.objects), `first detected in the window${ok(u.lookback_days) && u.lookback_days > 0 ? `, or up to ${fmt(u.lookback_days)} days before it` : ''}.${ok(u.a00_not_in_a0) ? ` ${fmt(u.a00_not_in_a0)} objects of A00 were first seen earlier.` : ''} From ${esc(u.broker || 'Lasair')}, ${dur(u.seconds)}.${cn && cn.broker ? ` Alerts per object counted by ${esc(cn.broker)}${ok(cn.seconds) ? ` in ${dur(cn.seconds)}` : ''}${cn.rule ? `: ${esc(cn.rule)}` : ''}.${cn.note ? ` ${esc(cap(cn.note))}.` : ''}` : ''}`)}
        <div class="tile"><h3>By Sherlock class</h3>${bars(c, Math.max(1, ...c.map((r) => r[1])))}</div></div>`;
    }
    if (s === 'A') {
      const rm = Array.isArray(u.removed_by_filter) ? u.removed_by_filter.filter((r) => r && ok(r.removed)) : [];
      const fl = Array.isArray(u.filters) ? u.filters : [];
      return `<div class="steps__tiles">${tile('Set A', fmt(u.objects), `${esc(u.made_by || '')}.${ok(u.kept_without_sherlock_row) ? ` ${fmt(u.kept_without_sherlock_row)} of them have no Sherlock row yet and are kept as "no class".` : ok(u.not_seen_no_sherlock_row) ? ` ${fmt(u.not_seen_no_sherlock_row)} objects of A0 have no Sherlock row yet and are not in Set A.` : ''}`)}
        <div class="tile"><h3>The filters</h3><ul class="plain">${fl.map((f) => `<li>${esc(f)}</li>`).join('')}</ul>${rm.length ? `<h3 class="mt">Removed by each filter</h3>${bars(rm.map((r) => [r.filter, r.removed]), Math.max(1, ...rm.map((r) => r.removed)), 'teal')}` : ''}</div></div>`;
    }
    if (s === 'B') {
      return `<div class="steps__tiles">${tile('Set B', fmt(u.objects), `${fmt(u.pairs)} pairs within ${ok(u.radius_arcsec) ? u.radius_arcsec : '–'}″ and ${ok(u.time_gap_days) ? u.time_gap_days : '–'} days. ${esc(bname(u.broker))}, ${esc(u.method || '')}; ${dur(u.seconds)}.`)}
        ${tile('Set A objects', `${fmt(u.set_a_with_companions)} <small>with neighbours</small>`, `${fmt(u.set_a_without_companions)} without; ${fmt(u.companions_outside_set_a)} neighbours outside Set A; ${fmt(u.groups_with_companions)} groups, the largest with ${fmt(u.largest_group)} objects.`)}</div>`;
    }
    if (s === 'C') return ok(u.seconds) ? `<p class="note">${fmt(u.objects)} objects shown below, fetched in ${dur(u.seconds)}.</p>` : '';
    return '';
  }
  function renderSteps() {
    const el = $('steps');
    if (!run) { el.innerHTML = ''; el.hidden = true; return; }
    el.hidden = false;
    el.innerHTML = STEPS.map((s, i) => {
      const x = run.steps[s] || { state: 'wait' };
      const label = { wait: 'waiting', run: 'running', done: 'done', reused: 'kept from the last run', ask: 'needs your go-ahead', refused: 'not run', failed: 'error' }[x.state] || x.state;
      const time = x.state === 'run' ? `${dur(ok(x.elapsed) && x.elapsed > (Date.now() - x.t0) / 1000 ? x.elapsed : (Date.now() - x.t0) / 1000)}${range(x.est) ? ` · expected ${range(x.est)}` : ''}` : x.state === 'done' && x.summary && ok(x.summary.seconds) ? dur(x.summary.seconds) : '';
      let extra = '';
      if (x.state === 'done' || x.state === 'reused') extra = stepBody(s, x);
      if (x.state === 'refused' || x.state === 'failed') extra = `<p class="note warn">${esc(x.reason || '')}${x.hint ? ` Choose another Part B broker or method above, then re-run from step B.` : ''}</p>`;
      if (x.state === 'ask' && run.confirm) {
        const c = run.confirm, bm = c.bigquery_month || {};
        extra = `<div class="ask"><p>${esc(c.reason || '')}</p><p class="note">BigQuery's own estimate for this step: <b>${gib(c.estimated_gib)}</b>. Left this month: ${gib(bm.left_gib)} of ${gib(bm.limit_gib)}.${range(c.estimate_s) ? ` Expected time: ${range(c.estimate_s)}.` : ''}</p>
          <p class="ask__btns"><button type="button" class="btn" id="go-on">Proceed with Pitt-Google</button><span class="note">or choose another Part B broker above and re-run from step B.</span></p></div>`;
      }
      return `<li class="step is-${esc(x.state)}"><div class="step__head"><span class="step__n">${s}</span><span class="step__name">${esc(STEP_NAME[s])}</span><span class="step__pill">${esc(label)}</span><span class="step__t">${time}</span></div>${extra}</li>${i < STEPS.length - 1 ? '' : ''}`;
    }).join('');
    const g = $('go-on'); if (g) g.addEventListener('click', proceed);
  }
  setInterval(() => { if (run && STEPS.some((s) => run.steps[s] && run.steps[s].state === 'run')) renderSteps(); if (run && run.full && run.full.state === 'run') renderFull(); }, 1000);

  /* ---------------------------------------------------------------- drawing: Set B table */
  const PER = 25;
  function renderTable() {
    const box = $('setb');
    const t = run && run.name ? tables[run.name] : null;
    if (!t) { box.hidden = true; return; }
    box.hidden = false;
    if (!t.rows) { $('setb-table').innerHTML = `<p class="note">Set B is arriving: part ${Object.keys(t.parts).length} of ${t.n}…</p>`; $('setb-pager').innerHTML = ''; return; }
    const q = findText.trim();
    const rows = t.rows.filter((r) => (!onlyX || r[2] === 'X') && (!q || r[1].includes(q) || String(r[0]) === q));
    const pages = Math.max(1, Math.ceil(rows.length / PER));
    page = Math.min(page, pages - 1);
    const slice = rows.slice(page * PER, page * PER + PER);
    $('setb-count').textContent = `${fmt(t.rows.length)} objects${rows.length !== t.rows.length ? ` · ${fmt(rows.length)} match` : ''}`;
    $('setb-table').innerHTML = `<table class="tbl tbl--b"><thead><tr><th>Row</th><th>Object</th><th>In Set A</th><th>Neighbours</th><th>Group</th><th>Group size</th><th>RA</th><th>Dec</th><th></th></tr></thead><tbody>${slice.map((r) => `
      <tr class="${view && view.shown && view.shown.includes(r[1]) ? 'is-shown' : ''}"><td>${fmt(r[0])}</td><td class="mono">${esc(r[1])}</td><td>${r[3] ? '<span class="dot dot--a" title="in Set A"></span>yes' : '<span class="dot dot--b" title="neighbour only"></span>no'}</td><td>${fmt(r[4])}</td><td>${fmt(r[5])}</td><td>${fmt(r[6])}</td><td class="mono">${ok(Math.abs(r[7])) ? r[7].toFixed(5) : '–'}</td><td class="mono">${Number.isFinite(r[8]) ? r[8].toFixed(5) : '–'}</td>
      <td><button type="button" class="linkbtn" data-row="${fmt(r[0])}" data-oid="${esc(r[1])}" ${view && !view.done ? 'disabled' : ''}>Show</button></td></tr>`).join('')}</tbody></table>`;
    $('setb-pager').innerHTML = pages > 1 ? `<button type="button" data-p="${page - 1}" ${page === 0 ? 'disabled' : ''}>‹ Previous</button><span>Page ${page + 1} of ${pages}</span><button type="button" data-p="${page + 1}" ${page >= pages - 1 ? 'disabled' : ''}>Next ›</button>` : '';
  }
  function wireTable() {
    $('setb-pager').addEventListener('click', (e) => { const p = e.target.dataset.p; if (p != null) { page = Number(p); renderTable(); } });
    $('setb-table').addEventListener('click', (e) => { const b = e.target.closest('button[data-oid]'); if (b && !b.disabled) { $('setb-msg').textContent = ''; show({ object_id: String(b.dataset.oid) }); } });
    $('setb-x').addEventListener('change', (e) => { onlyX = e.target.checked; page = 0; renderTable(); });
    $('setb-find').addEventListener('input', (e) => { findText = e.target.value.replace(/[^\d]/g, ''); page = 0; renderTable(); });
    $('setb-random').addEventListener('click', () => {
      const t = run && tables[run.name]; if (!t || !t.rows || !t.rows.length) return;
      const pool = t.rows.filter((r) => r[2] === 'X'); const list = pool.length ? pool : t.rows;
      const r = list[crypto.getRandomValues(new Uint32Array(1))[0] % list.length];
      $('setb-msg').textContent = ''; show({ object_id: String(r[1]) });
    });
  }

  /* ---------------------------------------------------------------- drawing: objects */
  function lightCurve(o, stampTimes) {
    const pts = o.points.filter((p) => Number.isFinite(p[2]));
    if (!pts.length) return `<p class="note">${esc(o.note || 'No light curve for this object.')}</p>`;
    const narrow = ($('objects').clientWidth || 600) < 520;   // phones: a narrower drawing, so the text stays readable
    const W = narrow ? 340 : 560, H = narrow ? 200 : 210, L = 50, R = 10, T = 12, B = 34;
    const w = run.window;
    const t1 = w ? date2mjd(new Date(w.t1_utc + 'Z')) : null, t2 = w ? date2mjd(new Date(w.t2_utc + 'Z')) : null;
    // the axis follows the points (at least 2 hours wide); the window is shaded where it overlaps
    let x0 = Math.min(...pts.map((p) => p[0])), x1 = Math.max(...pts.map((p) => p[0]));
    const pad = Math.max((x1 - x0) * 0.08, (2 / 24 - (x1 - x0)) / 2, 0.01); x0 -= pad; x1 += pad;
    const inView = t1 != null && t2 > x0 && t1 < x1;
    const lo = Math.min(0, ...pts.map((p) => p[2] - (Number.isFinite(p[3]) ? p[3] : 0)));
    const hi = Math.max(...pts.map((p) => p[2] + (Number.isFinite(p[3]) ? p[3] : 0)));
    const y0 = lo - (hi - lo) * 0.06, y1 = hi + (hi - lo) * 0.08 || 1;
    const X = (t) => L + ((t - x0) / (x1 - x0)) * (W - L - R), Y = (f) => T + (1 - (f - y0) / (y1 - y0)) * (H - T - B);
    const span = x1 - x0, step = [0.005, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 50, 100, 200].find((s) => span / s <= (narrow ? 4 : 6)) || 500;
    const ticks = []; for (let t = Math.ceil(x0 / step) * step; t <= x1; t += step) ticks.push(t);
    const ystep = (() => { const r = (y1 - y0) / 4, p = 10 ** Math.floor(Math.log10(r)); return [1, 2, 5, 10].map((k) => k * p).find((s) => s >= r) || r; })();
    const yt = []; for (let f = Math.ceil(y0 / ystep) * ystep; f <= y1; f += ystep) yt.push(f);
    const bands = [...new Set(pts.map((p) => p[1]))];
    const dec = step < 0.01 ? 3 : step < 0.1 ? 2 : step < 1 ? 1 : 0;
    return `<svg class="lc" viewBox="0 0 ${W} ${H}" role="img" aria-label="Light curve of ${esc(o.id)}: ${pts.length} points in ${bands.join(', ')}">
      ${inView ? `<rect x="${X(Math.max(t1, x0))}" y="${T}" width="${Math.max(1, X(Math.min(t2, x1)) - X(Math.max(t1, x0)))}" height="${H - T - B}" fill="rgba(127,178,255,.08)"/>${X(Math.max(t1, x0)) > W - R - 110 ? `<text x="${X(Math.max(t1, x0)) - 4}" y="${T + 11}" text-anchor="end" class="lc__lab">your window →</text>` : `<text x="${X(Math.max(t1, x0)) + 4}" y="${T + 11}" class="lc__lab">${t1 >= x0 ? 'your window' : t2 <= x1 ? '← your window' : 'all in your window'}</text>`}` : ''}
      ${yt.map((f) => `<line x1="${L}" x2="${W - R}" y1="${Y(f)}" y2="${Y(f)}" class="lc__grid"/><text x="${L - 6}" y="${Y(f) + 3.5}" text-anchor="end" class="lc__ax">${(f < 0 ? '−' : '') + Math.round(Math.abs(f)).toLocaleString('en-US')}</text>`).join('')}
      ${ticks.filter((t) => X(t) > L + 16 && X(t) < W - R - 22).map((t) => `<line x1="${X(t)}" x2="${X(t)}" y1="${H - B}" y2="${H - B + 4}" class="lc__axl"/><text x="${X(t)}" y="${H - B + 16}" text-anchor="middle" class="lc__ax">${t.toFixed(dec)}</text>`).join('')}
      <line x1="${L}" x2="${W - R}" y1="${H - B}" y2="${H - B}" class="lc__axl"/>
      ${stampTimes.map((t) => `<path d="M${X(t)} ${H - B - 1} l-4 -7 h8z" class="lc__stamp"><title>stamp shown below</title></path>`).join('')}
      ${pts.map((p) => { const c = BAND[p[1]] || '#ccc', e = Number.isFinite(p[3]) ? p[3] : 0; return `<line x1="${X(p[0])}" x2="${X(p[0])}" y1="${Y(p[2] - e)}" y2="${Y(p[2] + e)}" stroke="${c}" stroke-opacity=".55"/><circle cx="${X(p[0])}" cy="${Y(p[2])}" r="3.2" fill="${c}"><title>${esc(p[1])} band, MJD ${p[0].toFixed(4)}: ${Math.round(p[2]).toLocaleString('en-US')} ± ${Math.round(e).toLocaleString('en-US')} nJy</title></circle>`; }).join('')}
      <text x="${L}" y="${H - 4}" class="lc__ax">MJD (TAI)</text><text x="14" y="${T + (H - T - B) / 2}" transform="rotate(-90 14 ${T + (H - T - B) / 2})" text-anchor="middle" class="lc__ax">PSF flux (nJy)</text>
    </svg><p class="lc__legend">${bands.map((b) => `<span><i style="background:${BAND[b] || '#ccc'}"></i>${esc(b)}</span>`).join('')}<span><i class="tri"></i>stamp shown</span></p>`;
  }
  function stampsHTML(o) {
    const parts = Object.keys(o.stamps).map(Number).sort((a, b) => a - b);
    const items = parts.flatMap((k) => o.stamps[k]).filter((s) => s && typeof s === 'object');
    if (!items.length) return o.alerts_total != null || o.stamp_note ? `<p class="note">${esc(o.stamp_note || 'No stamps for this object.')}</p>` : '<p class="note">Stamps are on their way…</p>';
    return `<p class="note">${fmt(o.alerts_shown)} of ${fmt(o.alerts_total)} alerts${o.alerts_total > o.alerts_shown ? ': the first detection and the most recent ones' : ''}. Each strip: science · template · difference, north up.</p>
      <div class="stamps">${items.map((s) => {
        const t = Number.isFinite(s.mjd_tai) ? mjd2date(s.mjd_tai) : null;
        const lab = `${t ? esc(when(t)) : ''} · ${esc(s.band || '')}${s.in_window ? ' · <b>in window</b>' : ''}`;
        if (!isPng(s.png_b64)) return `<figure class="stamp is-missing"><div class="stamp__none">${esc(s.missing || 'no stamps')}</div><figcaption>${lab}</figcaption></figure>`;
        return `<figure class="stamp ${s.in_window ? 'is-in' : ''}"><img src="data:image/png;base64,${s.png_b64}" alt="Science, template and difference stamps, ${esc(s.band || '')} band"><figcaption>${lab}</figcaption></figure>`;
      }).join('')}</div>`;
  }
  function renderView() {
    const box = $('objects');
    if (!view) { box.hidden = true; box.innerHTML = ''; renderTable(); return; }
    box.hidden = false;
    if (view.pending) { box.innerHTML = '<p class="note">Fetching the object, its neighbours, light curves and stamps…</p>'; renderTable(); return; }
    const ids = view.shown.length ? view.shown : Object.keys(view.objects);
    const head = `<div class="objects__head"><h3 class="res">Object ${esc(view.object_id)}${ok(view.group_size) && view.group_size > 1 ? ` and its group (${fmt(view.group_size)} objects${view.group_size > ids.length ? `, ${ids.length} shown` : ''})` : ''}</h3>
      <p class="sub">${esc(view.how || '')}${view.done ? ` · fetched in ${dur(view.seconds)}` : ' · fetching…'}. Light curves from ${esc(bname((run.settings || {}).lightcurve_broker))}, stamps from ${esc(bname((run.settings || {}).stamp_broker))}.</p></div>`;
    box.innerHTML = head + ids.map((id, k) => {
      const o = view.objects[id];
      const role = k === 0 ? (view.how && /random/.test(view.how) ? 'picked at random' : 'your pick') : 'same group';
      if (!o) return `<article class="obj"><h4><span class="mono">${esc(id)}</span> <span class="tag tag--s">${role}</span></h4><p class="note">${view.done ? 'Nothing came back for this object.' : 'Waiting…'}</p></article>`;
      o.id = id;
      const st = Object.values(o.stamps).flat().filter((s) => s && Number.isFinite(s.mjd_tai)).map((s) => s.mjd_tai);
      return `<article class="obj"><h4><span class="mono">${esc(id)}</span> <span class="tag ${o.in_set_a ? 'tag--m' : 'tag--f'}">${o.in_set_a ? 'in Set A' : 'not in Set A'}</span> <span class="tag tag--s">${role}</span></h4>
        <p class="note">RA ${Number.isFinite(o.ra) ? o.ra.toFixed(5) : '–'}°, Dec ${Number.isFinite(o.dec) ? o.dec.toFixed(5) : '–'}° · ${fmt(o.companions)} neighbour${o.companions === 1 ? '' : 's'}</p>
        <div class="obj__body"><div>${o.points ? lightCurve(o, st) : '<p class="note">Light curve on its way…</p>'}</div><div>${stampsHTML(o)}</div></div></article>`;
    }).join('');
    renderTable();
  }

  /* ---------------------------------------------------------------- drawing: full download */
  function renderFull() {
    const box = $('full');
    if (!run || !run.offer) { box.hidden = true; return; }
    box.hidden = false;
    const e = run.offer.estimate || {}, f = run.full;
    const est = [range(e.lightcurves_s) && `light curves ${range(e.lightcurves_s)}`, range(e.stamps_s) && `stamps ${range(e.stamps_s)}`].filter(Boolean).join(', ');
    let body = `<p>Light curves and stamps of all <b>${fmt(run.offer.objects)}</b> Set B objects${ok(e.alerts_about) ? ` (about ${fmt(e.alerts_about)} alerts)` : ''} can be downloaded and kept on the server.${est ? ` Expected: ${est}.` : ''}</p>`;
    if (!f) body += '<p><button type="button" class="btn" id="full-go">Download everything</button></p>';
    else if (f.state === 'run') body += `<p class="note">Downloading… ${dur((Date.now() - f.t0) / 1000)}${range(f.est) ? ` · expected ${range(f.est)}` : ''}</p>`;
    else if (f.state === 'done') { const s = f.summary || {}, sp = s.stamps || {}; body += `<p class="note"><span class="tag tag--m">done</span> ${fmt(s.alerts)} alerts with light curves in ${dur(s.lightcurve_seconds)}${ok(sp.written) ? `; ${fmt(sp.written)} stamp files` : ''}; ${dur(s.seconds)} in all. Saved on the server with this run.</p>`; }
    else body += `<p class="note warn">${esc(f.reason || 'The download did not finish.')}</p>`;
    box.innerHTML = `<h3>Full download</h3>${body}`;
    const g = $('full-go'); if (g) g.addEventListener('click', fullDownload);
  }

  function renderAll() { renderSteps(); renderTable(); renderView(); renderFull(); changed(); }

  /* ---------------------------------------------------------------- start */
  async function main() {
    renderForm(); wireForm(); wireTable(); A.changed = changed; changed();
    if (!A.ABLY_KEY) return;
    await serverTime();
    // up = the worker is in the presence list of the status channel
    try {
      const r = await fetch(`${A.ABLY}${A.STATUS}/presence`, { headers: A.AH, cache: 'no-store' });
      const l = await r.json();
      upAt = Array.isArray(l) && l.some((p) => p && p.clientId === 'worker') ? 1 : -1;
    } catch { upAt = 0; }
    changed();
    if (upAt === 1) { optWait = true; try { await send('options', {}); } catch { optWait = false; } try { await A.ask('runs', {}); } catch { /* section 4 keeps the main run */ } }
  }
  main();
})();
