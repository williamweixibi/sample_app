/*  Lithia Variable Calculator App -- frontend (vanilla JS).
 *
 *  Two pages, both fully driven by /api endpoints on the FastAPI backend:
 *    Page 1  Job Trigger          -- catalog/schema/table picker + Databricks Job picker + run
 *    Page 2  Lakebase Worksheet   -- connect, browse schema/table/columns/rows, build a final
 *                                    table, generate a server-side PDF
 *
 *  No build step on purpose -- this loads as a normal <script> beside Tailwind's
 *  JIT CDN. State is kept in a single `state` object; rendering is imperative
 *  but small enough that it stays readable without a framework.
 */

(() => {
  'use strict';

  // ---------------------------------------------------------------------
  // DOM helpers
  // ---------------------------------------------------------------------

  const $ = (sel, root) => (root || document).querySelector(sel);
  const $$ = (sel, root) => Array.from((root || document).querySelectorAll(sel));

  function el(tag, attrs, children) {
    const node = document.createElement(tag);
    if (attrs) {
      for (const [k, v] of Object.entries(attrs)) {
        if (v == null || v === false) continue;
        if (k === 'class' || k === 'className') node.className = v;
        else if (k === 'dataset') Object.assign(node.dataset, v);
        else if (k.startsWith('on') && typeof v === 'function') node.addEventListener(k.slice(2), v);
        else if (k === 'html') node.innerHTML = v;
        else node.setAttribute(k, v);
      }
    }
    for (const c of [].concat(children || [])) {
      if (c == null || c === false) continue;
      node.appendChild(typeof c === 'string' ? document.createTextNode(c) : c);
    }
    return node;
  }

  // Safe DOM setters -- a missing element NEVER breaks the page. This is
  // important because the static assets are served separately from the
  // backend, and a stale browser cache can hand us an old app.js (or vice
  // versa) where some IDs don't exist. Without these guards, the very
  // first `.textContent = ...` on a null element kills the rest of boot()
  // and Page 2 silently stops initializing.
  function setText(sel, text) {
    const n = typeof sel === 'string' ? $(sel) : sel;
    if (n) n.textContent = text;
    else console.warn('[lvca] setText: missing element', sel);
    return n;
  }
  function setHTML(sel, html) {
    const n = typeof sel === 'string' ? $(sel) : sel;
    if (n) n.innerHTML = html;
    else console.warn('[lvca] setHTML: missing element', sel);
    return n;
  }
  function toggleClass(sel, cls, on) {
    const n = typeof sel === 'string' ? $(sel) : sel;
    if (n) n.classList.toggle(cls, !!on);
    return n;
  }

  function toast(msg, kind = 'info') {
    const root = $('#toasts');
    const cls = { ok: 'toast-ok', error: 'toast-error', warn: 'toast-warn', info: '' }[kind] || '';
    const t = el('div', { class: `toast ${cls}` }, msg);
    root.appendChild(t);
    setTimeout(() => {
      t.style.opacity = '0';
      t.style.transition = 'opacity 200ms';
      setTimeout(() => t.remove(), 220);
    }, 4500);
  }

  async function api(path, opts) {
    opts = opts || {};
    const init = {
      method: opts.method || 'GET',
      headers: { 'Accept': 'application/json' },
    };
    if (opts.body != null) {
      init.headers['Content-Type'] = 'application/json';
      init.body = typeof opts.body === 'string' ? opts.body : JSON.stringify(opts.body);
    }
    const resp = await fetch(path, init);
    let body = null;
    const text = await resp.text();
    try { body = text ? JSON.parse(text) : null; } catch { body = { raw: text }; }
    if (!resp.ok) {
      const msg = (body && (body.detail || body.error || body.message)) || resp.statusText || `HTTP ${resp.status}`;
      const err = new Error(typeof msg === 'string' ? msg : JSON.stringify(msg));
      err.status = resp.status; err.body = body;
      // Look for "Databricks API 403" or "/...catalogs.*403" markers in the message
      // so renderCatalogsError() can route to the right banner without parsing
      // status off the wrapper HTTPException specifically.
      err.upstreamStatus = (msg.match(/Databricks API (\d+)/) || [])[1];
      throw err;
    }
    return body;
  }

  function humanBytes(n) {
    if (n == null) return '';
    const u = ['B', 'KB', 'MB', 'GB', 'TB'];
    let i = 0; let x = Number(n);
    while (x >= 1024 && i < u.length - 1) { x /= 1024; i++; }
    return `${x.toFixed(x < 10 && i > 0 ? 1 : 0)} ${u[i]}`;
  }

  function fmtCell(v) {
    if (v === null || v === undefined) return '';
    if (typeof v === 'object') return JSON.stringify(v);
    return String(v);
  }

  // ---------------------------------------------------------------------
  // State
  // ---------------------------------------------------------------------

  const state = {
    route: 'pipeline',
    health: null,

    // Page 1 -- SQL warehouse-driven UC browser
    warehouses: [],
    warehouseId: '',
    warehouseMeta: null,
    boundWarehouseId: '',     // from app.yaml resource binding
    ucCatalog: '', ucSchema: '', ucTable: '',
    ucTableMeta: null,
    // Page 1 -- jobs (ALL workspace jobs the app SP can see)
    jobs: [],
    jobFilter: '',
    selectedJob: null,

    // Page 2 (unchanged)
    lbConnected: false,
    lbSchema: '', lbTable: '',
    lbColumns: [],
    lbSelectedCols: new Set(),
    lbRows: [],
    lbSelectedRowIdx: new Set(),
    finalCols: [],
    finalRows: [],

    // Page 3 -- BM Monthly Bonus Summary
    bnInit: false,
    bnSchema: '', bnTable: '',
    bnLoaded: false,
    bnApprovals: { finance: null, audit: null, hr: null },

    // Page 4 -- Bulk Approvals
    bkInit: false,
    bkSchema: '', bkTable: '',
    bkRows: [],  // [{ employee, found, totalPaymentDue, status, selected }]
  };

  // ---------------------------------------------------------------------
  // Routing (two pages, top-nav driven)
  // ---------------------------------------------------------------------

  function goto(route) {
    state.route = route;
    $$('#topNav .nav-btn, #topNavMobile .nav-btn').forEach(b => {
      b.classList.toggle('nav-active', b.dataset.route === route);
    });
    $$('.page').forEach(p => p.classList.add('hidden'));
    const target = $(`#page-${route}`);
    if (target) target.classList.remove('hidden');
    else console.warn('[lvca] goto: missing #page-' + route);
    if (route === 'lakebase' && !state.lbConnected) ensureLakebaseHealth();
    if (route === 'bonus') ensureBonusInit();
    if (route === 'bulk') ensureBulkInit();
  }

  document.addEventListener('click', (e) => {
    const t = e.target.closest('[data-route]');
    if (!t) return;
    goto(t.dataset.route);
  });

  // ---------------------------------------------------------------------
  // Auth / health badge
  // ---------------------------------------------------------------------

  async function refreshHealth() {
    const badge = $('#healthBadge');
    let h;
    try {
      h = await api('/api/health');
    } catch (e) {
      // Network / backend failure -- the badge already conveys this; we
      // don't need to throw an additional banner at the user.
      if (badge) {
        badge.dataset.state = 'error';
        badge.innerHTML = `<span class="inline-block w-2 h-2 rounded-full"></span><span>health: ${e.message || 'error'}</span>`;
        badge.classList.remove('hidden');
      }
      console.error('[lvca] /api/health failed:', e);
      return;
    }

    // From here on, every DOM update is guarded so one missing/renamed
    // element can't break the whole boot sequence (which would in turn
    // leave Page 2 in an uninitialized state).
    try {
      state.health = h;
      const mode = h.activeAuthMode || 'none';
      const who_email =
        (h.userIdentity && h.userIdentity.email) ||
        (h.userIdentity && h.userIdentity.user) ||
        '';
      setText('#whoami', who_email ? `Signed in as ${who_email}` : '');
      if (badge) badge.classList.remove('hidden');

      const badgeHtml = (label) =>
        `<span class="inline-block w-2 h-2 rounded-full"></span><span>${label}</span>`;
      if (badge) {
        if (mode === 'user') {
          badge.dataset.state = 'ok';
          badge.innerHTML = badgeHtml('Native auth &mdash; user identity');
        } else if (mode === 'sp') {
          badge.dataset.state = 'warn';
          badge.innerHTML = badgeHtml('Native auth &mdash; service principal');
        } else if (mode === 'pat') {
          badge.dataset.state = 'warn';
          badge.innerHTML = badgeHtml('Local dev (PAT)');
        } else {
          badge.dataset.state = 'error';
          badge.innerHTML = badgeHtml('No auth detected');
        }
      }

      // Lakebase binding panel on page 2 ------------------------------
      const binding = h.lakebaseBinding;
      const pill = $('#lbModePill');
      if (binding && binding.present) {
        if (pill) { pill.textContent = 'binding ready'; pill.className = 'pill pill-ok'; }
        setText('#lb-host', binding.pgHost || '—');
        setText('#lb-db',   binding.pgDatabase || '—');
        setText('#lb-ssl',  binding.pgSslMode || '—');
        // Pre-parenthesized so operator precedence is obvious: PG user
        // shows the user's email if OBO is active, otherwise we tell the
        // user the binding will use the auto-injected SP.
        const lbUser = (mode === 'user' && who_email)
          ? who_email
          : (binding.pgHost ? '(auto-injected SP)' : '—');
        setText('#lb-user', lbUser);
        toggleClass('#lbBindingHelp', 'hidden', true);
      } else {
        if (pill) { pill.textContent = 'no binding'; pill.className = 'pill pill-warn'; }
        toggleClass('#lbBindingHelp', 'hidden', false);
      }
    } catch (e) {
      // A DOM error here is a frontend bug -- log it but don't show a
      // "Health check failed" banner, because /api/health actually
      // succeeded. The user can still use the app.
      console.error('[lvca] refreshHealth post-fetch error:', e);
    }
  }

  // ---------------------------------------------------------------------
  // PAGE 1 -- SQL-warehouse-driven UC browser + Databricks Job trigger
  // ---------------------------------------------------------------------

  function fillSelect(sel, options, placeholder) {
    sel.innerHTML = '';
    sel.appendChild(el('option', { value: '' }, placeholder || 'Select…'));
    for (const o of options) {
      const opt = el('option', { value: o.value }, o.label);
      if (o.title) opt.title = o.title;
      sel.appendChild(opt);
    }
    sel.disabled = options.length === 0;
  }

  // -- Step 1: SQL warehouse picker --------------------------------------

  async function loadWarehouses() {
    const sel = $('#ucWarehouse');
    fillSelect(sel, [], 'Loading…');
    $('#whStatus').textContent = '';
    try {
      const r = await api('/api/sql/warehouses');
      state.warehouses = r.warehouses || [];
      state.boundWarehouseId = r.boundWarehouseId || '';
      if (!state.warehouses.length) {
        fillSelect(sel, [], 'No SQL warehouses visible to the app');
        toast('No SQL warehouses visible to the app SP -- bind one in Apps -> Edit -> Resources.', 'warn');
        return;
      }
      const opts = state.warehouses.map(w => ({
        value: w.id,
        label: `${w.name} -- ${w.state || 'unknown'}${w.size ? ' -- ' + w.size : ''}${w.id === state.boundWarehouseId ? '  (bound)' : ''}`,
      }));
      fillSelect(sel, opts, 'Select a warehouse…');
      // Auto-pick: bound warehouse wins (guaranteed CAN USE for the SP),
      // then any RUNNING warehouse, then the first one.
      const auto =
        (state.boundWarehouseId && state.warehouses.find(w => w.id === state.boundWarehouseId)) ||
        state.warehouses.find(w => w.state === 'RUNNING') ||
        state.warehouses[0];
      if (auto) {
        sel.value = auto.id;
        sel.dispatchEvent(new Event('change'));
      }
    } catch (e) {
      fillSelect(sel, [], 'Failed to load warehouses');
      $('#whStatus').innerHTML = `<span class="text-rose-700">${e.message}</span>`;
      toast(`Warehouses: ${e.message}`, 'error');
    }
  }

  function renderWarehouseMeta() {
    const w = state.warehouseMeta;
    const panel = $('#whMeta');
    if (!w) { panel.classList.add('hidden'); return; }
    panel.classList.remove('hidden');
    $('#wh-state').textContent = w.state || '—';
    $('#wh-size').textContent = w.size || '—';
    $('#wh-type').textContent = w.type || '—';
    $('#wh-autostop').textContent = w.autoStopMins ? `${w.autoStopMins} min` : '—';
    if (w.state && w.state !== 'RUNNING') {
      $('#whStatus').innerHTML =
        `<span class="text-amber-700">Warehouse is <b>${w.state}</b> &mdash; the first query will start it and may take 30-60s.</span>`;
    } else {
      $('#whStatus').textContent = '';
    }
  }

  $('#ucWarehouse').addEventListener('change', (e) => {
    state.warehouseId = e.target.value;
    state.warehouseMeta = state.warehouses.find(w => w.id === state.warehouseId) || null;
    state.ucCatalog = ''; state.ucSchema = ''; state.ucTable = '';
    fillSelect($('#ucSchema'), [], 'Pick a catalog first');
    fillSelect($('#ucTable'), [], 'Pick a schema first');
    $('#previewCard').classList.add('hidden');
    updateUcSubmitState();
    renderWarehouseMeta();
    if (state.warehouseId) loadCatalogs();
    else fillSelect($('#ucCatalog'), [], 'Pick a warehouse first');
  });

  $('#whRefresh').addEventListener('click', loadWarehouses);

  // -- Step 2: catalog -> schema -> volume -------------------------------

  async function loadCatalogs() {
    const sel = $('#ucCatalog');
    fillSelect(sel, [], 'Loading…');
    if (!state.warehouseId) { fillSelect(sel, [], 'Pick a warehouse first'); return; }
    try {
      const r = await api(`/api/sql/catalogs?warehouse_id=${encodeURIComponent(state.warehouseId)}`);
      const opts = (r.catalogs || []).map(c => ({ value: c.name, label: c.name }));
      fillSelect(sel, opts, opts.length ? 'Select a catalog…' : 'No catalogs visible to the app SP');
    } catch (e) {
      fillSelect(sel, [], 'Failed to load catalogs');
      toast(`Catalogs: ${e.message}`, 'error');
    }
  }

  async function loadSchemas() {
    const sel = $('#ucSchema');
    fillSelect(sel, [], 'Loading…');
    if (!state.warehouseId || !state.ucCatalog) {
      fillSelect(sel, [], 'Pick a catalog first');
      return;
    }
    try {
      const r = await api(
        `/api/sql/schemas?warehouse_id=${encodeURIComponent(state.warehouseId)}&catalog=${encodeURIComponent(state.ucCatalog)}`
      );
      const opts = (r.schemas || []).map(s => ({ value: s.name, label: s.name }));
      fillSelect(sel, opts, opts.length ? 'Select a schema…' : 'No schemas visible');
    } catch (e) {
      fillSelect(sel, [], 'Failed to load schemas');
      toast(`Schemas: ${e.message}`, 'error');
    }
  }

  async function loadTables() {
    const sel = $('#ucTable');
    fillSelect(sel, [], 'Loading…');
    if (!state.warehouseId || !state.ucCatalog || !state.ucSchema) {
      fillSelect(sel, [], 'Pick a schema first');
      return;
    }
    try {
      const r = await api(
        `/api/sql/tables?warehouse_id=${encodeURIComponent(state.warehouseId)}&catalog=${encodeURIComponent(state.ucCatalog)}&schema=${encodeURIComponent(state.ucSchema)}`
      );
      const opts = (r.tables || []).map(t => ({
        value: t.fullName,
        label: `${t.name}${t.tableType ? ' (' + t.tableType + ')' : ''}`,
        title: t.fullName,
      }));
      fillSelect(sel, opts, opts.length ? 'Select a table…' : 'No tables in this schema');
      state._ucTablesMeta = Object.fromEntries((r.tables || []).map(t => [t.fullName, t]));
    } catch (e) {
      fillSelect(sel, [], 'Failed to load tables');
      toast(`Tables: ${e.message}`, 'error');
    }
  }

  function ucCanSubmit() {
    return !!(state.warehouseId && state.ucCatalog && state.ucSchema && state.ucTable);
  }
  function updateUcSubmitState() {
    $('#ucSubmit').disabled = !ucCanSubmit();
  }

  $('#ucCatalog').addEventListener('change', (e) => {
    state.ucCatalog = e.target.value;
    state.ucSchema = ''; state.ucTable = '';
    fillSelect($('#ucTable'), [], 'Pick a schema first');
    $('#previewCard').classList.add('hidden');
    updateUcSubmitState();
    loadSchemas();
  });
  $('#ucSchema').addEventListener('change', (e) => {
    state.ucSchema = e.target.value;
    state.ucTable = '';
    $('#previewCard').classList.add('hidden');
    updateUcSubmitState();
    loadTables();
  });
  $('#ucTable').addEventListener('change', (e) => {
    state.ucTable = e.target.value;
    $('#previewCard').classList.add('hidden');
    updateUcSubmitState();
  });

  // -- Step 3: table preview ---------------------------------------------

  $('#ucSubmit').addEventListener('click', async () => {
    if (!ucCanSubmit()) return;
    state.ucTableMeta = (state._ucTablesMeta && state._ucTablesMeta[state.ucTable]) || null;
    $('#ucStatus').textContent = `Table locked in: ${state.ucTable}.`;
    $('#previewCard').classList.remove('hidden');
    await loadTablePreview();
  });

  $('#previewRefresh').addEventListener('click', () => {
    if (state.ucTable) loadTablePreview();
  });
  $('#previewLimit').addEventListener('change', () => {
    if (state.ucTable) loadTablePreview();
  });

  function clearPreview(headerText) {
    $('#previewHead').innerHTML = `<th class="px-3 py-2 text-left">${headerText}</th>`;
    $('#previewBody').innerHTML = '';
    $('#previewMeta').textContent = '—';
    $('#previewNote').classList.add('hidden');
  }

  async function loadTablePreview() {
    if (!state.ucTable) return;
    const meta = state.ucTableMeta || {};
    const limit = parseInt($('#previewLimit').value, 10) || 50;
    $('#previewHint').innerHTML =
      `<code class="font-mono">${state.ucTable}</code>` +
      (meta.tableType ? ` &middot; ${meta.tableType}` : '');
    clearPreview('Loading…');
    $('#previewMeta').textContent = `Running SELECT * FROM ${state.ucTable} LIMIT ${limit}…`;
    try {
      const r = await api(
        `/api/sql/table/preview?warehouse_id=${encodeURIComponent(state.warehouseId)}&table_full_name=${encodeURIComponent(state.ucTable)}&limit=${limit}`
      );
      renderPreview(r);
    } catch (e) {
      clearPreview('Preview failed');
      $('#previewMeta').textContent = '';
      $('#previewNote').innerHTML = `<span class="text-rose-700">${e.message}</span>`;
      $('#previewNote').classList.remove('hidden');
    }
  }

  function renderPreview(r) {
    const cols = r.columns || [];
    const rows = r.rows || [];
    $('#previewMeta').textContent =
      `${rows.length} row${rows.length === 1 ? '' : 's'} -- ${cols.length} column${cols.length === 1 ? '' : 's'}`;

    // IMPORTANT: #previewHead is the <tr>, not the <thead>. We must
    // append <th> children directly -- appending a *new* <tr> here would
    // nest <tr> inside <tr>, which is invalid HTML and the browser will
    // render the inner row with its own column widths, completely
    // disjoined from the <tbody> rows below.
    const headTr = $('#previewHead');
    headTr.innerHTML = '';
    cols.forEach((c, i) => {
      const t = (r.columnTypes || [])[i] || '';
      headTr.appendChild(el('th', {}, [
        el('span', { class: 'text-ink-900' }, c),
        t ? el('span', { class: 'font-mono text-[10px] text-ink-400 ml-1' }, t) : null,
      ]));
    });

    const body = $('#previewBody'); body.innerHTML = '';
    if (!rows.length) {
      body.appendChild(el('tr', {}, el('td', {
        class: 'px-3 py-6 text-center text-ink-400 text-xs',
        colspan: Math.max(cols.length, 1),
      }, 'Table is empty (or LIMIT returned 0 rows).')));
      return;
    }
    for (const row of rows) {
      const tr2 = el('tr');
      for (let i = 0; i < cols.length; i++) {
        tr2.appendChild(el('td', { class: 'text-ink-800' }, fmtCell(row[i])));
      }
      body.appendChild(tr2);
    }
    $('#previewNote').classList.add('hidden');
  }

  // -- Step 4: jobs (ALL workspace jobs the app SP can see) --------------

  async function loadJobs() {
    const sel = $('#jobSelect');
    fillSelect(sel, [], 'Loading…');
    $('#jobRun').disabled = true;
    $('#jobMeta').innerHTML = '';
    try {
      const r = await api('/api/jobs/list');
      state.jobs = r.jobs || [];
      renderJobSelect();
    } catch (e) {
      fillSelect(sel, [], 'Failed to load jobs');
      toast(`Jobs: ${e.message}`, 'error');
    }
  }

  function renderJobSelect() {
    const sel = $('#jobSelect');
    const q = (state.jobFilter || '').toLowerCase().trim();
    const filtered = !q
      ? state.jobs
      : state.jobs.filter(j =>
          (j.name || '').toLowerCase().includes(q) ||
          (j.creator || '').toLowerCase().includes(q) ||
          String(j.jobId || '').toLowerCase().includes(q));
    if (!filtered.length) {
      fillSelect(sel, [], q ? `No jobs match "${q}"` : 'No jobs visible');
      return;
    }
    const opts = filtered.map(j => ({
      value: String(j.jobId),
      label: `${j.name || '(unnamed)'} -- ${j.creator || 'unknown'}${j.format ? ' -- ' + j.format : ''}`,
      title: String(j.jobId),
    }));
    fillSelect(sel, opts, `Select a job -- ${filtered.length}/${state.jobs.length}`);
  }

  $('#jobRefresh').addEventListener('click', loadJobs);
  $('#jobSearch').addEventListener('input', (e) => {
    state.jobFilter = e.target.value;
    renderJobSelect();
  });

  $('#jobSelect').addEventListener('change', (e) => {
    const j = state.jobs.find(x => String(x.jobId) === e.target.value);
    state.selectedJob = j || null;
    const meta = $('#jobMeta'); meta.innerHTML = '';
    if (j) {
      const items = [
        ['Job ID', String(j.jobId)],
        ['Creator', j.creator || '—'],
        ['Format', j.format || '—'],
      ];
      if (j.description) items.push(['Description', j.description]);
      items.forEach(([k, v]) => {
        meta.appendChild(el('div', {}, [
          el('div', { class: 'text-ink-500' }, k),
          el('div', { class: 'font-mono text-ink-900 truncate' }, v),
        ]));
      });
      $('#jobRun').disabled = false;
    } else {
      $('#jobRun').disabled = true;
    }
  });

  $('#jobRun').addEventListener('click', async () => {
    const j = state.selectedJob;
    if (!j) return;
    $('#jobRun').disabled = true;
    $('#jobRunStatus').textContent = 'Submitting run…';
    try {
      const r = await api('/api/jobs/run', {
        method: 'POST',
        body: { jobId: j.jobId, table: state.ucTable },
      });
      const runLink = r.runPageUrl
        ? ` &mdash; <a href="${r.runPageUrl}" target="_blank" rel="noopener" class="text-brand-700 underline">open run</a>`
        : '';
      $('#jobRunStatus').innerHTML =
        `Started run <code class="font-mono">${r.runId || ''}</code> &mdash; job <code class="font-mono">${j.jobId}</code>` +
        (state.ucTable ? ` &mdash; table <code class="font-mono">${state.ucTable}</code>` : '') +
        runLink;
      toast(`Job run kicked off: ${r.runId || 'queued'}`, 'ok');
    } catch (e) {
      $('#jobRunStatus').textContent = `Failed: ${e.message}`;
      toast(`Run failed: ${e.message}`, 'error');
    } finally {
      $('#jobRun').disabled = false;
    }
  });

  // ---------------------------------------------------------------------
  // PAGE 2 -- Lakebase worksheet
  // ---------------------------------------------------------------------

  async function ensureLakebaseHealth() {
    // health is already polled in refreshHealth; this just ensures it's done.
    if (!state.health) await refreshHealth();
  }

  $('#lbConnect').addEventListener('click', async () => {
    $('#lbConnect').disabled = true;
    $('#lbConnStatus').textContent = 'Connecting…';
    $('#lbConnError').classList.add('hidden');
    try {
      const r = await api('/api/lakebase/connect');
      if (!r.ok) {
        $('#lbConnError').classList.remove('hidden');
        $('#lbConnError').textContent = r.error || 'Unknown error.';
        $('#lbConnStatus').textContent = '';
        return;
      }
      state.lbConnected = true;
      $('#lbConnStatus').innerHTML =
        `Connected in ${r.totalMs}ms &mdash; <code class="font-mono">${r.pgUser}</code>@<code class="font-mono">${r.pgDatabase}</code> (PG ${r.pgVersion || ''})`;
      $('#lbWorkspace').classList.remove('hidden');
      await loadLbSchemas();
      $('#lbModePill').textContent = 'connected';
      $('#lbModePill').className = 'pill pill-ok';
    } catch (e) {
      $('#lbConnError').classList.remove('hidden');
      $('#lbConnError').textContent = e.message;
      $('#lbConnStatus').textContent = '';
    } finally {
      $('#lbConnect').disabled = false;
    }
  });

  async function loadLbSchemas() {
    const sel = $('#lbSchema');
    fillSelect(sel, [], 'Loading…');
    try {
      const r = await api('/api/lakebase/schemas');
      const opts = (r.schemas || []).map(s => ({ value: s.name, label: `${s.name}  (${s.tableCount} tables)` }));
      fillSelect(sel, opts, opts.length ? 'Select a schema…' : 'No schemas');
    } catch (e) {
      fillSelect(sel, [], 'Failed to load schemas');
      toast(`Schemas: ${e.message}`, 'error');
    }
  }

  $('#lbSchema').addEventListener('change', async (e) => {
    state.lbSchema = e.target.value;
    state.lbTable = '';
    const sel = $('#lbTable');
    fillSelect(sel, [], 'Loading…');
    $('#lbBrowser').classList.add('hidden');
    if (!state.lbSchema) { fillSelect(sel, [], 'Pick a schema first'); return; }
    try {
      const r = await api(`/api/lakebase/tables?schema=${encodeURIComponent(state.lbSchema)}`);
      const opts = (r.tables || []).map(t => {
        const tag = t.kind === 'v' ? 'view' : (t.kind === 'm' ? 'matview' : t.kind === 'f' ? 'foreign' : 'table');
        return { value: t.table, label: `${t.table}  · ${tag} · ~${(t.rowEstimate || 0).toLocaleString()} rows · ${humanBytes(t.sizeBytes)}` };
      });
      fillSelect(sel, opts, opts.length ? 'Select a table…' : 'No tables');
    } catch (err) {
      fillSelect(sel, [], 'Failed to load tables');
      toast(`Tables: ${err.message}`, 'error');
    }
  });

  $('#lbTable').addEventListener('change', async (e) => {
    state.lbTable = e.target.value;
    if (!state.lbTable) { $('#lbBrowser').classList.add('hidden'); return; }
    await loadColumnsAndRows();
  });

  $('#lbReload').addEventListener('click', () => {
    if (state.lbTable) loadColumnsAndRows();
  });
  $('#lbLimit').addEventListener('change', () => { if (state.lbTable) loadColumnsAndRows(); });

  async function loadColumnsAndRows() {
    const schema = state.lbSchema, table = state.lbTable;
    if (!schema || !table) return;
    $('#lbBrowser').classList.remove('hidden');
    $('#lbBrowserHint').textContent = `${schema}.${table}`;

    // Reset selection so changing tables doesn't leave a stale chip set.
    state.lbSelectedCols = new Set();
    state.lbSelectedRowIdx = new Set();
    $('#lbColumnChips').innerHTML = '<div class="text-xs text-ink-500">Loading columns…</div>';
    $('#lbDataHead').innerHTML = '<th class="px-3 py-2 text-left">Loading…</th>';
    $('#lbDataBody').innerHTML = '';
    $('#lbAddSelected').disabled = true;

    try {
      const [colsR, rowsR] = await Promise.all([
        api(`/api/lakebase/columns?schema=${encodeURIComponent(schema)}&table=${encodeURIComponent(table)}`),
        api(`/api/lakebase/rows?schema=${encodeURIComponent(schema)}&table=${encodeURIComponent(table)}&limit=${$('#lbLimit').value}`),
      ]);
      state.lbColumns = colsR.columns || [];
      state.lbRows = rowsR.rows || [];
      renderColumnChips();
      renderDataGrid();
      $('#lbRowCount').textContent = `${state.lbRows.length} row${state.lbRows.length === 1 ? '' : 's'} loaded`;
    } catch (e) {
      $('#lbColumnChips').innerHTML = `<div class="text-xs text-rose-700">${e.message}</div>`;
      $('#lbDataHead').innerHTML = '<th class="px-3 py-2 text-left">—</th>';
      $('#lbDataBody').innerHTML = '';
    }
  }

  function renderColumnChips() {
    const root = $('#lbColumnChips');
    root.innerHTML = '';
    if (!state.lbColumns.length) {
      root.innerHTML = '<div class="text-xs text-ink-500">No columns.</div>'; return;
    }
    for (const c of state.lbColumns) {
      const chip = el('button', {
        class: 'col-chip',
        type: 'button',
        onclick: () => {
          if (state.lbSelectedCols.has(c.name)) state.lbSelectedCols.delete(c.name);
          else state.lbSelectedCols.add(c.name);
          chip.classList.toggle('active');
          renderDataGrid();
          updateAddSelectedState();
        }
      }, [
        c.name,
        el('span', { class: 'col-type' }, c.type),
      ]);
      root.appendChild(chip);
    }
  }

  function visibleColumns() {
    // If the user has picked specific columns, show those (in declared order).
    // Otherwise show all columns by default so they can browse.
    if (state.lbSelectedCols.size > 0) {
      return state.lbColumns.filter(c => state.lbSelectedCols.has(c.name)).map(c => c.name);
    }
    return state.lbColumns.map(c => c.name);
  }

  function renderDataGrid() {
    const cols = visibleColumns();
    const head = $('#lbDataHead'); head.innerHTML = '';
    head.appendChild(el('th', { class: 'px-3 py-2 text-left w-10' },
      el('input', {
        type: 'checkbox', class: 'rounded',
        onchange: (ev) => {
          state.lbSelectedRowIdx = new Set();
          if (ev.target.checked) state.lbRows.forEach((_, i) => state.lbSelectedRowIdx.add(i));
          renderDataGrid();
          updateAddSelectedState();
        }
      })
    ));
    for (const c of cols) head.appendChild(el('th', { class: 'px-3 py-2 text-left' }, c));

    const body = $('#lbDataBody'); body.innerHTML = '';
    if (!state.lbRows.length) {
      body.appendChild(el('tr', {}, el('td', {
        class: 'px-3 py-6 text-center text-ink-400 text-xs',
        colspan: cols.length + 1
      }, 'No rows.')));
      return;
    }
    state.lbRows.forEach((row, idx) => {
      const selected = state.lbSelectedRowIdx.has(idx);
      const tr = el('tr', { class: selected ? 'row-selected' : '' });
      tr.appendChild(el('td', {}, el('input', {
        type: 'checkbox', class: 'rounded',
        ...(selected ? { checked: 'checked' } : {}),
        onchange: (ev) => {
          if (ev.target.checked) state.lbSelectedRowIdx.add(idx);
          else state.lbSelectedRowIdx.delete(idx);
          tr.classList.toggle('row-selected', ev.target.checked);
          updateAddSelectedState();
        }
      })));
      for (const c of cols) tr.appendChild(el('td', { class: 'text-ink-800' }, fmtCell(row[c])));
      body.appendChild(tr);
    });
  }

  function updateAddSelectedState() {
    const hasRows = state.lbSelectedRowIdx.size > 0;
    const hasCols = state.lbSelectedCols.size > 0 || state.lbColumns.length > 0;
    $('#lbAddSelected').disabled = !(hasRows && hasCols);
  }

  $('#lbAddSelected').addEventListener('click', () => {
    const cols = visibleColumns();
    if (!cols.length || !state.lbSelectedRowIdx.size) return;

    // Establish the worksheet's column schema on first add. After that, we
    // keep the columns stable; new columns from later tables get appended.
    if (!state.finalCols.length) state.finalCols = cols.slice();
    else {
      for (const c of cols) if (!state.finalCols.includes(c)) state.finalCols.push(c);
    }

    const idxs = Array.from(state.lbSelectedRowIdx).sort((a, b) => a - b);
    for (const i of idxs) {
      const src = state.lbRows[i];
      state.finalRows.push(state.finalCols.map(c => fmtCell(src[c])));
    }

    // Clear the source selection after copying.
    state.lbSelectedRowIdx = new Set();
    renderDataGrid();
    updateAddSelectedState();
    renderFinal();
    toast(`Added ${idxs.length} row${idxs.length === 1 ? '' : 's'} to worksheet.`, 'ok');
  });

  function renderFinal() {
    const head = $('#finalHead'); head.innerHTML = '';
    const body = $('#finalBody'); body.innerHTML = '';
    if (!state.finalCols.length || !state.finalRows.length) {
      head.appendChild(el('tr', {}, el('th', { class: 'px-3 py-2 text-left' }, 'No columns yet')));
      body.appendChild(el('tr', {}, el('td', {
        class: 'px-3 py-6 text-center text-ink-400 text-xs', colspan: 1
      }, 'Pick columns and add rows to start the worksheet.')));
      $('#finalHint').textContent = 'Rows you add appear here.';
      $('#genPdf').disabled = true;
      $('#finalClear').disabled = true;
      return;
    }
    const tr = el('tr');
    for (const c of state.finalCols) tr.appendChild(el('th', { class: 'px-3 py-2 text-left' }, c));
    tr.appendChild(el('th', { class: 'px-3 py-2 text-left w-10' }, ''));
    head.appendChild(tr);

    state.finalRows.forEach((row, i) => {
      const tr2 = el('tr');
      for (let j = 0; j < state.finalCols.length; j++) {
        tr2.appendChild(el('td', { class: 'truncate max-w-[260px]' }, row[j] ?? ''));
      }
      const removeBtn = el('button', {
        class: 'btn btn-ghost btn-icon', title: 'Remove row', 'aria-label': 'Remove row',
        onclick: () => { state.finalRows.splice(i, 1); renderFinal(); }
      });
      // Inline X icon (matches the other inline SVGs in the page).
      removeBtn.innerHTML = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><path d="M18 6 6 18"/><path d="m6 6 12 12"/></svg>';
      tr2.appendChild(el('td', { class: 'text-right' }, removeBtn));
      body.appendChild(tr2);
    });
    $('#finalHint').textContent = `${state.finalRows.length} row${state.finalRows.length === 1 ? '' : 's'} -- ${state.finalCols.length} columns`;
    $('#genPdf').disabled = false;
    $('#finalClear').disabled = false;
  }

  $('#finalClear').addEventListener('click', () => {
    state.finalCols = []; state.finalRows = []; renderFinal();
  });

  // -- PDF -----------------------------------------------------------

  $('#genPdf').addEventListener('click', async () => {
    if (!state.finalCols.length || !state.finalRows.length) return;
    const btn = $('#genPdf');
    btn.disabled = true;
    $('#genPdfStatus').textContent = 'Rendering PDF…';
    try {
      const resp = await fetch('/api/pdf', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          title: $('#pdfTitle').value || 'Lithia Variable Calculator App',
          subtitle: $('#pdfSubtitle').value || 'Variable Cost Worksheet',
          columns: state.finalCols,
          rows: state.finalRows,
          meta: {
            'Lakebase source': state.lbSchema && state.lbTable ? `${state.lbSchema}.${state.lbTable}` : '—',
            'UC table': state.ucTable || '—',
          },
        }),
      });
      if (!resp.ok) {
        const txt = await resp.text();
        throw new Error(`HTTP ${resp.status}: ${txt.slice(0, 200)}`);
      }
      const blob = await resp.blob();
      // Trigger a browser download with a sensible filename.
      const url = URL.createObjectURL(blob);
      const a = el('a', { href: url, download: 'lithia-variable-calculator.pdf' });
      document.body.appendChild(a); a.click(); a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 1500);
      $('#genPdfStatus').textContent = 'Downloaded.';
      toast('PDF generated and downloaded.', 'ok');
    } catch (e) {
      $('#genPdfStatus').textContent = `Failed: ${e.message}`;
      toast(`PDF failed: ${e.message}`, 'error');
    } finally {
      btn.disabled = false;
    }
  });

  // ---------------------------------------------------------------------
  // PAGE 3 -- BM Monthly Bonus Summary
  // ---------------------------------------------------------------------

  async function ensureBonusInit() {
    // Reflect the Lakebase binding state on the pill / help banner.
    if (!state.health) await refreshHealth();
    const bound = !!(state.health && state.health.lakebaseBinding && state.health.lakebaseBinding.present);
    const pill = $('#bnBindingPill');
    if (pill) {
      pill.textContent = bound ? 'binding ready' : 'no binding';
      pill.className = bound ? 'pill pill-ok' : 'pill pill-warn';
    }
    toggleClass('#bnBindingHelp', 'hidden', bound);
    if (state.bnInit) return;
    state.bnInit = true;
    await loadBonusSchemas();
  }

  async function loadBonusSchemas() {
    const sel = $('#bnSchema');
    fillSelect(sel, [], 'Loading…');
    try {
      const r = await api('/api/lakebase/schemas');
      const opts = (r.schemas || []).map(s => ({ value: s.name, label: `${s.name}  (${s.tableCount} tables)` }));
      fillSelect(sel, opts, opts.length ? 'Select a schema…' : 'No schemas');
      // Convenience: auto-pick 'public' when present.
      const pub = (r.schemas || []).find(s => s.name === 'public');
      if (pub) { sel.value = 'public'; sel.dispatchEvent(new Event('change')); }
    } catch (e) {
      fillSelect(sel, [], 'Failed to load schemas');
      toast(`Schemas: ${e.message}`, 'error');
    }
  }

  async function loadBonusTables() {
    const sel = $('#bnTable');
    fillSelect(sel, [], 'Loading…');
    if (!state.bnSchema) { fillSelect(sel, [], 'Pick a schema first'); return; }
    try {
      const r = await api(`/api/lakebase/tables?schema=${encodeURIComponent(state.bnSchema)}`);
      const opts = (r.tables || []).map(t => ({ value: t.table, label: t.table }));
      fillSelect(sel, opts, opts.length ? 'Select a table…' : 'No tables');
      // Convenience: auto-pick a table that looks like the bonus table.
      const guess = (r.tables || []).find(t => /bonus|bm_/i.test(t.table));
      if (guess) { sel.value = guess.table; sel.dispatchEvent(new Event('change')); }
    } catch (e) {
      fillSelect(sel, [], 'Failed to load tables');
      toast(`Tables: ${e.message}`, 'error');
    }
  }

  function bonusReady() {
    return !!(state.bnSchema && state.bnTable && $('#bnEmployee').value.trim());
  }
  function updateBonusLoadState() {
    $('#bnLoad').disabled = !bonusReady();
  }

  function setBonusValue(field, value) {
    $$(`#bmSheet [data-field="${field}"]`).forEach(cell => {
      cell.innerHTML = '';
      if (value == null || String(value).trim() === '') {
        const warn = el('span', { class: 'bm-warn', title: 'No value' }, '\u26A0');
        cell.appendChild(warn);
      } else {
        cell.textContent = String(value);
      }
    });
  }

  function clearBonusSheet() {
    $$('#bmSheet [data-field]').forEach(cell => { cell.innerHTML = ''; });
  }

  function bonusQuery() {
    return `employee=${encodeURIComponent($('#bnEmployee').value.trim())}` +
      `&schema=${encodeURIComponent(state.bnSchema)}` +
      `&table=${encodeURIComponent(state.bnTable)}`;
  }

  async function loadBonusSummary() {
    const emp = $('#bnEmployee').value.trim();
    if (!emp) { toast('Enter an employee number.', 'warn'); return; }
    const btn = $('#bnLoad');
    btn.disabled = true;
    $('#bmSheet').setAttribute('aria-busy', 'true');
    $('#bnStatus').textContent = 'Loading…';
    try {
      const r = await api(`/api/bonus/summary?${bonusQuery()}`);
      clearBonusSheet();
      const values = r.values || {};
      Object.keys(values).forEach(k => setBonusValue(k, values[k]));
      if (!values.employee_number) setBonusValue('employee_number', emp);
      $('#bnCsv').disabled = false;
      // Approvals only apply to a real, found row; reset the chain on each load.
      state.bnLoaded = !!r.found;
      resetBonusApprovals();
      if (!r.found) {
        toast(`No row for employee ${emp} in ${r.schema}.${r.table}.`, 'warn');
        $('#bnStatus').textContent = `No row found for employee ${emp}.`;
      } else {
        const miss = (r.missingColumns || []).length;
        const matchedN = Object.keys(r.matched || {}).length;
        toast(`Loaded employee ${emp}.`, 'ok');
        $('#bnStatus').textContent =
          `Matched ${matchedN} of ${Object.keys(values).length} fields` +
          (miss ? ` — ${miss} field(s) have no matching column in ${r.schema}.${r.table}.` : '.');
      }
    } catch (e) {
      $('#bnStatus').innerHTML = `<span class="text-rose-700">Lookup failed: ${e.message}</span>`;
      toast(`Lookup failed: ${e.message}`, 'error');
    } finally {
      btn.disabled = false;
      $('#bmSheet').setAttribute('aria-busy', 'false');
      updateBonusLoadState();
    }
  }

  function downloadBonusCsv() {
    const emp = $('#bnEmployee').value.trim();
    if (!emp || !state.bnTable) return;
    const url = `/api/bonus/export.csv?${bonusQuery()}`;
    const a = el('a', { href: url, download: `bm-monthly-bonus-${emp}.csv` });
    document.body.appendChild(a); a.click(); a.remove();
    toast('CSV downloading…', 'ok');
  }

  // ---- Approval workflow (sequential: Finance Manager -> Audit Manager -> HR)
  const BONUS_APPROVAL_STEPS = [
    { key: 'finance', label: 'Finance Manager' },
    { key: 'audit', label: 'Audit Manager' },
    { key: 'hr', label: 'HR' },
  ];

  function defaultApprover() {
    const h = state.health;
    return (h && h.userIdentity && (h.userIdentity.email || h.userIdentity.user)) || '';
  }

  function bonusAllApproved() {
    return BONUS_APPROVAL_STEPS.every(s => state.bnApprovals[s.key]);
  }

  // Reset every step. Called whenever the underlying data changes (new load,
  // schema/table/employee edit) so approvals can never apply to stale figures.
  function resetBonusApprovals() {
    state.bnApprovals = { finance: null, audit: null, hr: null };
    renderBonusApprovals();
  }

  function approveBonusStep(key, name) {
    state.bnApprovals[key] = {
      name: name || defaultApprover() || 'Approver',
      at: new Date().toISOString(),
    };
    renderBonusApprovals();
  }

  // Revoking a step also clears every step after it -- the chain stays valid.
  function revokeBonusStep(key) {
    let hit = false;
    BONUS_APPROVAL_STEPS.forEach(s => {
      if (s.key === key) hit = true;
      if (hit) state.bnApprovals[s.key] = null;
    });
    renderBonusApprovals();
  }

  function renderBonusApprovals() {
    const host = $('#bnApprovalSteps');
    if (!host) return;
    host.innerHTML = '';
    const loaded = state.bnLoaded;
    let prevApproved = true;

    BONUS_APPROVAL_STEPS.forEach((step, i) => {
      const appr = state.bnApprovals[step.key];
      const isApproved = !!appr;
      const isActive = loaded && !isApproved && prevApproved;
      const stateCls = isApproved ? 'is-approved' : (isActive ? 'is-active' : 'is-locked');

      const num = el('div', { class: 'bm-approval-num' }, isApproved ? '\u2713' : String(i + 1));
      const role = el('div', { class: 'bm-approval-role' }, step.label);

      let metaText;
      if (isApproved) metaText = `Approved by ${appr.name} \u00b7 ${new Date(appr.at).toLocaleString()}`;
      else if (isActive) metaText = 'Awaiting approval';
      else if (!loaded) metaText = 'Load a summary to begin';
      else metaText = `Waiting for ${BONUS_APPROVAL_STEPS[i - 1].label}`;
      const meta = el('div', { class: 'bm-approval-meta' }, metaText);
      const main = el('div', { class: 'bm-approval-main' }, [role, meta]);

      let control;
      if (isApproved) {
        control = el('button', {
          class: 'btn btn-outline bm-approval-btn',
          onclick: () => revokeBonusStep(step.key),
        }, 'Undo');
      } else {
        const nameInput = el('input', {
          class: 'input bm-approval-name', type: 'text', placeholder: 'Approver name',
          value: isActive ? (defaultApprover() || '') : '',
        });
        nameInput.disabled = !isActive;
        const btn = el('button', {
          class: 'btn btn-primary bm-approval-btn',
          onclick: () => approveBonusStep(step.key, nameInput.value.trim()),
        }, 'Approve');
        btn.disabled = !isActive;
        control = el('div', { class: 'bm-approval-control' }, [nameInput, btn]);
      }

      host.appendChild(el('div', { class: `bm-approval-step ${stateCls}` }, [num, main, control]));
      prevApproved = isApproved;
    });

    const ready = loaded && bonusAllApproved();
    const pdfBtn = $('#bnPdf');
    if (pdfBtn) pdfBtn.disabled = !ready;
    const hint = $('#bnApprovalHint');
    if (hint) {
      hint.textContent = !loaded
        ? 'Load an employee summary to begin the approval workflow.'
        : (ready
            ? 'All approvals complete \u2014 you can download the signed PDF.'
            : 'Each approver unlocks the next step. HR approval enables the PDF download.');
    }
  }

  // The PDF is an EXACT screenshot of the on-screen sheet -- html2canvas
  // rasterizes #bmSheet as it's rendered, jsPDF wraps that image. Nothing is
  // re-formatted server-side and no rows are written back to the table.
  async function downloadBonusPdf() {
    const emp = $('#bnEmployee').value.trim();
    if (!emp || !state.bnTable || !state.bnLoaded) return;
    if (!bonusAllApproved()) { toast('Complete all approvals first.', 'warn'); return; }
    if (typeof html2canvas === 'undefined' || !(window.jspdf && window.jspdf.jsPDF)) {
      toast('PDF libraries are still loading — try again in a moment.', 'warn');
      return;
    }

    const sheet = $('#bmSheet');
    if (!sheet) return;
    const btn = $('#bnPdf');
    const prevHTML = btn.innerHTML;
    btn.disabled = true;
    btn.textContent = 'Rendering…';
    // The sheet dims itself while aria-busy; force it opaque for a clean capture.
    const prevBusy = sheet.getAttribute('aria-busy');
    sheet.setAttribute('aria-busy', 'false');
    try {
      const canvas = await html2canvas(sheet, {
        scale: 2, backgroundColor: '#ffffff', useCORS: true, logging: false,
      });
      const img = canvas.toDataURL('image/png');
      const { jsPDF } = window.jspdf;
      const orientation = canvas.width >= canvas.height ? 'landscape' : 'portrait';
      const pdf = new jsPDF({ orientation, unit: 'pt', format: 'a4' });
      const pageW = pdf.internal.pageSize.getWidth();
      const pageH = pdf.internal.pageSize.getHeight();
      const margin = 24;
      const ratio = Math.min((pageW - margin * 2) / canvas.width, (pageH - margin * 2) / canvas.height);
      const w = canvas.width * ratio;
      const h = canvas.height * ratio;
      pdf.addImage(img, 'PNG', (pageW - w) / 2, margin, w, h, undefined, 'FAST');
      pdf.save(`bm-monthly-bonus-${emp}.pdf`);
      toast('PDF downloading…', 'ok');
    } catch (e) {
      toast(`PDF failed: ${e.message}`, 'error');
    } finally {
      if (prevBusy != null) sheet.setAttribute('aria-busy', prevBusy);
      btn.innerHTML = prevHTML;
      renderBonusApprovals();
    }
  }

  // Any change to the query inputs invalidates the loaded figures, so the
  // approval chain (and PDF) must reset until a fresh summary is loaded.
  function invalidateBonusLoad() {
    state.bnLoaded = false;
    resetBonusApprovals();
  }

  $('#bnSchema').addEventListener('change', (e) => {
    state.bnSchema = e.target.value;
    state.bnTable = '';
    $('#bnCsv').disabled = true;
    invalidateBonusLoad();
    updateBonusLoadState();
    if (state.bnSchema) loadBonusTables();
    else fillSelect($('#bnTable'), [], 'Pick a schema first');
  });
  $('#bnTable').addEventListener('change', (e) => {
    state.bnTable = e.target.value;
    $('#bnCsv').disabled = true;
    invalidateBonusLoad();
    updateBonusLoadState();
  });
  $('#bnEmployee').addEventListener('input', () => {
    invalidateBonusLoad();
    updateBonusLoadState();
  });
  $('#bnEmployee').addEventListener('keydown', (e) => {
    if (e.key === 'Enter' && bonusReady()) loadBonusSummary();
  });
  $('#bnLoad').addEventListener('click', loadBonusSummary);
  $('#bnCsv').addEventListener('click', downloadBonusCsv);
  $('#bnPdf').addEventListener('click', downloadBonusPdf);
  renderBonusApprovals();

  // ---------------------------------------------------------------------
  // PAGE 4 -- Bulk Approvals
  // ---------------------------------------------------------------------

  async function ensureBulkInit() {
    if (!state.health) await refreshHealth();
    const bound = !!(state.health && state.health.lakebaseBinding && state.health.lakebaseBinding.present);
    const pill = $('#bkBindingPill');
    if (pill) {
      pill.textContent = bound ? 'binding ready' : 'no binding';
      pill.className = bound ? 'pill pill-ok' : 'pill pill-warn';
    }
    toggleClass('#bkBindingHelp', 'hidden', bound);
    if (state.bkInit) return;
    state.bkInit = true;
    await loadBulkSchemas();
  }

  async function loadBulkSchemas() {
    const sel = $('#bkSchema');
    fillSelect(sel, [], 'Loading…');
    try {
      const r = await api('/api/lakebase/schemas');
      const opts = (r.schemas || []).map(s => ({ value: s.name, label: `${s.name}  (${s.tableCount} tables)` }));
      fillSelect(sel, opts, opts.length ? 'Select a schema…' : 'No schemas');
      const pub = (r.schemas || []).find(s => s.name === 'public');
      if (pub) { sel.value = 'public'; sel.dispatchEvent(new Event('change')); }
    } catch (e) {
      fillSelect(sel, [], 'Failed to load schemas');
      toast(`Schemas: ${e.message}`, 'error');
    }
  }

  async function loadBulkTables() {
    const sel = $('#bkTable');
    fillSelect(sel, [], 'Loading…');
    if (!state.bkSchema) { fillSelect(sel, [], 'Pick a schema first'); return; }
    try {
      const r = await api(`/api/lakebase/tables?schema=${encodeURIComponent(state.bkSchema)}`);
      const opts = (r.tables || []).map(t => ({ value: t.table, label: t.table }));
      fillSelect(sel, opts, opts.length ? 'Select a table…' : 'No tables');
      const guess = (r.tables || []).find(t => /bonus|bm_/i.test(t.table));
      if (guess) { sel.value = guess.table; sel.dispatchEvent(new Event('change')); }
    } catch (e) {
      fillSelect(sel, [], 'Failed to load tables');
      toast(`Tables: ${e.message}`, 'error');
    }
  }

  function parseBulkEmployees() {
    return ($('#bkEmployees').value || '')
      .split(/[\s,;]+/).map(s => s.trim()).filter(Boolean);
  }
  function bulkReady() {
    return !!(state.bkSchema && state.bkTable && parseBulkEmployees().length);
  }
  function updateBulkLoadState() {
    $('#bkLoad').disabled = !bulkReady();
  }

  async function bulkLookup() {
    const employees = parseBulkEmployees();
    if (!employees.length) { toast('Enter at least one employee number.', 'warn'); return; }
    const btn = $('#bkLoad');
    btn.disabled = true;
    $('#bkStatus').textContent = 'Looking up…';
    try {
      const r = await api('/api/bonus/bulk', {
        method: 'POST',
        body: { employees, schema: state.bkSchema, table: state.bkTable },
      });
      const results = r.results || [];
      state.bkRows = results.map(x => ({
        employee: x.employee,
        found: !!x.found,
        totalPaymentDue: x.totalPaymentDue,
        status: 'pending',
        selected: true,
      }));
      $('#bkResultsCard').classList.remove('hidden');
      renderBulkRows();
      const missing = results.filter(x => !x.found).length;
      $('#bkStatus').textContent =
        `Loaded ${results.length} employee(s)` +
        (missing ? ` — ${missing} not found in ${r.schema}.${r.table}.` : '.');
      toast(`Loaded ${results.length} employee(s).`, 'ok');
    } catch (e) {
      $('#bkStatus').innerHTML = `<span class="text-rose-700">Lookup failed: ${e.message}</span>`;
      toast(`Lookup failed: ${e.message}`, 'error');
    } finally {
      updateBulkLoadState();
    }
  }

  function bulkStatusPill(status) {
    if (status === 'approved') return el('span', { class: 'pill pill-ok' }, 'Approved');
    if (status === 'rejected') return el('span', { class: 'pill pill-error' }, 'Rejected');
    return el('span', { class: 'pill pill-muted' }, 'Pending');
  }

  function bulkFormatTpd(v) {
    const s = (v == null) ? '' : String(v).trim();
    if (!s) return '';
    return /[£$€]/.test(s) ? s : `£${s}`;
  }

  function renderBulkRows() {
    const host = $('#bkRows');
    if (!host) return;
    host.innerHTML = '';

    state.bkRows.forEach((row, idx) => {
      const cls = ['bulk-row'];
      if (!row.selected) cls.push('is-deselected');
      if (row.status === 'approved') cls.push('is-approved');
      if (row.status === 'rejected') cls.push('is-rejected');

      const cb = el('input', { type: 'checkbox', class: 'bulk-check' });
      cb.checked = row.selected;
      cb.addEventListener('change', () => { state.bkRows[idx].selected = cb.checked; renderBulkRows(); });

      const emp = el('div', { class: 'bulk-emp' }, `#${row.employee}`);

      const tpdText = bulkFormatTpd(row.totalPaymentDue);
      const tpdVal = (row.found && tpdText)
        ? el('div', { class: 'bulk-tpd' }, tpdText)
        : el('div', { class: 'bulk-tpd bulk-tpd-missing' }, row.found ? 'No value' : 'Not found');
      const tpd = el('div', { class: 'bulk-tpd-wrap' }, [
        el('div', { class: 'bulk-tpd-label' }, 'Total Payment Due'),
        tpdVal,
      ]);

      const approve = el('button', {
        class: 'btn btn-success btn-sm',
        onclick: () => { state.bkRows[idx].status = 'approved'; renderBulkRows(); },
      }, 'Approve');
      const reject = el('button', {
        class: 'btn btn-danger btn-sm',
        onclick: () => { state.bkRows[idx].status = 'rejected'; renderBulkRows(); },
      }, 'Reject');

      const actions = el('div', { class: 'bulk-actions' }, [bulkStatusPill(row.status), approve, reject]);
      host.appendChild(el('div', { class: cls.join(' ') }, [cb, emp, tpd, actions]));
    });

    const total = state.bkRows.length;
    const sel = state.bkRows.filter(r => r.selected).length;
    const master = $('#bkSelectAll');
    if (master) {
      master.checked = total > 0 && sel === total;
      master.indeterminate = sel > 0 && sel < total;
    }
    const a = state.bkRows.filter(r => r.status === 'approved').length;
    const rj = state.bkRows.filter(r => r.status === 'rejected').length;
    setText('#bkSummary', `${a} approved · ${rj} rejected · ${total - a - rj} pending · ${sel} selected`);

    const pdfBtn = $('#bkPdf');
    if (pdfBtn) pdfBtn.disabled = a === 0;
    setText('#bkPdfCount', a ? ` (${a})` : '');
  }

  function bulkSetSelected(status) {
    const sel = state.bkRows.filter(r => r.selected);
    if (!sel.length) { toast('Select at least one employee.', 'warn'); return; }
    state.bkRows.forEach(r => { if (r.selected) r.status = status; });
    renderBulkRows();
    toast(`${sel.length} employee(s) ${status}.`, status === 'approved' ? 'ok' : 'warn');
  }

  // Populate a (cloned) bonus sheet's data-field cells, mirroring the page-3
  // renderer including the red warning marker for empty values.
  function applySheetValues(root, values, emp) {
    root.querySelectorAll('[data-field]').forEach(cell => { cell.innerHTML = ''; });
    Object.keys(values || {}).forEach(k => {
      const v = values[k];
      root.querySelectorAll(`[data-field="${k}"]`).forEach(cell => {
        cell.innerHTML = '';
        if (v == null || String(v).trim() === '') {
          cell.appendChild(el('span', { class: 'bm-warn', title: 'No value' }, '\u26A0'));
        } else {
          cell.textContent = String(v);
        }
      });
    });
    if (!values || !values.employee_number) {
      root.querySelectorAll('[data-field="employee_number"]').forEach(cell => { cell.textContent = String(emp); });
    }
    // Any field with no incoming value still gets the warning marker.
    root.querySelectorAll('[data-field]').forEach(cell => {
      if (cell.innerHTML === '') cell.appendChild(el('span', { class: 'bm-warn', title: 'No value' }, '\u26A0'));
    });
  }

  // Build ONE PDF with a full-page sheet (exactly like page 3) per approved
  // employee, by cloning the sheet template, filling each employee's values
  // off-screen, and screenshotting it into successive PDF pages.
  async function downloadApprovedPdfs() {
    const approved = state.bkRows.filter(r => r.status === 'approved');
    if (!approved.length) { toast('Approve at least one employee first.', 'warn'); return; }
    if (typeof html2canvas === 'undefined' || !(window.jspdf && window.jspdf.jsPDF)) {
      toast('PDF libraries are still loading — try again in a moment.', 'warn');
      return;
    }
    const tmpl = $('#bmSheet');
    if (!tmpl) { toast('Bonus sheet template unavailable.', 'error'); return; }

    const btn = $('#bkPdf');
    const prevHTML = btn.innerHTML;
    btn.disabled = true;

    const host = el('div', { class: 'pdf-render-host' });
    const sheet = tmpl.cloneNode(true);
    sheet.removeAttribute('id');
    sheet.setAttribute('aria-busy', 'false');
    host.appendChild(sheet);
    document.body.appendChild(host);

    const { jsPDF } = window.jspdf;
    let pdf = null;
    let done = 0;
    try {
      for (const row of approved) {
        btn.textContent = `Rendering ${done + 1}/${approved.length}…`;
        let values = {};
        try {
          const r = await api(
            `/api/bonus/summary?employee=${encodeURIComponent(row.employee)}` +
            `&schema=${encodeURIComponent(state.bkSchema)}` +
            `&table=${encodeURIComponent(state.bkTable)}`
          );
          values = r.values || {};
          if (!values.employee_number) values.employee_number = row.employee;
        } catch (e) {
          toast(`Skipped ${row.employee}: ${e.message}`, 'warn');
          continue;
        }
        applySheetValues(sheet, values, row.employee);
        await new Promise(res => requestAnimationFrame(() => res()));
        const canvas = await html2canvas(sheet, {
          scale: 2, backgroundColor: '#ffffff', useCORS: true, logging: false,
        });
        const img = canvas.toDataURL('image/png');
        const orientation = canvas.width >= canvas.height ? 'landscape' : 'portrait';
        if (!pdf) pdf = new jsPDF({ orientation, unit: 'pt', format: 'a4' });
        else pdf.addPage('a4', orientation);
        const pageW = pdf.internal.pageSize.getWidth();
        const pageH = pdf.internal.pageSize.getHeight();
        const margin = 24;
        const ratio = Math.min((pageW - margin * 2) / canvas.width, (pageH - margin * 2) / canvas.height);
        const w = canvas.width * ratio;
        const h = canvas.height * ratio;
        pdf.addImage(img, 'PNG', (pageW - w) / 2, margin, w, h, undefined, 'FAST');
        done++;
      }
      if (!pdf || done === 0) { toast('Nothing to export.', 'warn'); return; }
      pdf.save('bm-monthly-bonus-approved.pdf');
      toast(`Downloaded PDF with ${done} approved employee(s).`, 'ok');
    } catch (e) {
      toast(`PDF failed: ${e.message}`, 'error');
    } finally {
      host.remove();
      btn.innerHTML = prevHTML;
      renderBulkRows();
    }
  }

  $('#bkSchema').addEventListener('change', (e) => {
    state.bkSchema = e.target.value;
    state.bkTable = '';
    updateBulkLoadState();
    if (state.bkSchema) loadBulkTables();
    else fillSelect($('#bkTable'), [], 'Pick a schema first');
  });
  $('#bkTable').addEventListener('change', (e) => {
    state.bkTable = e.target.value;
    updateBulkLoadState();
  });
  $('#bkEmployees').addEventListener('input', updateBulkLoadState);
  $('#bkLoad').addEventListener('click', bulkLookup);
  $('#bkSelectAll').addEventListener('change', (e) => {
    const c = e.target.checked;
    state.bkRows.forEach(r => { r.selected = c; });
    renderBulkRows();
  });
  $('#bkApproveAll').addEventListener('click', () => bulkSetSelected('approved'));
  $('#bkRejectAll').addEventListener('click', () => bulkSetSelected('rejected'));
  $('#bkPdf').addEventListener('click', downloadApprovedPdfs);

  // ---------------------------------------------------------------------
  // Boot
  // ---------------------------------------------------------------------

  async function boot() {
    goto('pipeline');
    await refreshHealth();
    // The warehouse picker and job trigger are independent surfaces on
    // page 1, so we kick them off in parallel. loadWarehouses auto-
    // selects a RUNNING warehouse which in turn triggers loadCatalogs().
    loadWarehouses();
    loadJobs();
  }

  document.addEventListener('DOMContentLoaded', boot);
})();
