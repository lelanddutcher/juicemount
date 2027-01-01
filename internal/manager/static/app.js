// JuiceMount Manager — vanilla JS UI. No frameworks, no build step.
// Embedded mode: served from /manager/ inside juicemount-server, so
// all API paths must be relative to the page's base path.
//
// SLICE 0 layout: a sidebar selects one of several <section
// data-tab="..."> panes via hash-routes (#/overview, #/migrations,
// #/trash, ...). The Migrations pane is the only functional one in
// this slice; every other entry shows a "Coming soon" placeholder.

(() => {
  'use strict';

  const $ = (sel) => document.querySelector(sel);
  const $$ = (sel) => Array.from(document.querySelectorAll(sel));

  // Base path = the dir part of the current URL (e.g. /manager/ → /manager).
  // All /api/... calls are prefixed with this so the same JS works under
  // any deployment prefix.
  const BASE = (() => {
    const p = location.pathname;
    const trimmed = p.endsWith('/') ? p.slice(0, -1) : p.replace(/\/[^/]*$/, '');
    return trimmed || '';
  })();
  const apiURL = (p) => BASE + '/api' + p;

  // ---------------------------------------------------------------
  // Hash routing
  // ---------------------------------------------------------------
  // The sidebar entries are plain anchors with href="#/<name>"; the
  // browser updates location.hash on click and fires the hashchange
  // event we listen for. Default route is #/migrations because it's
  // the only functional tab in SLICE 0 — landing the user anywhere
  // else would be confusing.
  //
  // Trade-off (per §3.3 of the manager roadmap): hash-routes vs.
  // History API. Hash-routes win because the static handler in Go
  // doesn't need to know about every route — every URL still resolves
  // to the same index.html and the JS picks the section.
  const TABS = [
    'overview',
    'farm',
    'migrations',
    'trash',
    'history',
    'branches',
    'destinations',
    'backups',
    'maintenance',
    'permissions',
    'settings',
    'link',
  ];
  const DEFAULT_TAB = 'migrations';

  // route reads location.hash, normalizes it, and shows the matching
  // tab. Unknown / empty / malformed hashes fall back to DEFAULT_TAB.
  // Also rewrites location.hash so the URL bar reflects the resolved
  // route (so a bookmark of #/ becomes #/migrations).
  function route() {
    const raw = (location.hash || '').replace(/^#\/?/, '').split('?')[0];
    const name = TABS.includes(raw) ? raw : DEFAULT_TAB;
    if (location.hash !== '#/' + name) {
      // Use replaceState so this normalization doesn't pollute the
      // back-button history with an extra entry.
      history.replaceState(null, '', '#/' + name);
    }
    showTab(name);
  }

  // showTab swaps which <section data-tab="X"> is visible and marks
  // the corresponding sidebar link as active. Also runs the lazy-init
  // hook for Migrations on first activation — subsequent activations
  // are cheap (just unhiding the same DOM).
  function showTab(name) {
    $$('.tab-pane').forEach((el) => {
      el.hidden = el.dataset.tab !== name;
    });
    $$('.sidebar a[data-tab-link]').forEach((a) => {
      const active = a.dataset.tabLink === name;
      a.classList.toggle('active', active);
      // The active route was previously communicated by color alone. Keep the
      // visual state and expose the same single-current-page contract to screen
      // readers and other assistive technology.
      if (active) {
        a.setAttribute('aria-current', 'page');
      } else {
        a.removeAttribute('aria-current');
      }
    });
    if (name === 'migrations') {
      initMigrationsOnce();
    }
    // SLICE 2: lifecycle the overview poller so it only runs while
    // the tab is actually visible to the user. startOverviewPolling
    // is idempotent — repeated start calls just refresh the cached
    // tab-active flag. The visibilitychange listener (set up in
    // initOverviewOnce) handles tab-hidden pauses orthogonally.
    if (name === 'overview') {
      initOverviewOnce();
      startOverviewPolling();
    } else {
      stopOverviewPolling();
    }
    // Farm tab (read-only): poll /api/farm while visible.
    if (name === 'farm') {
      startFarmPolling();
    } else {
      stopFarmPolling();
    }
    // JuiceMount Link tab
		if (name === 'link') {
			initLinkOnce();
			startLinkPolling();
		} else {
			stopLinkPolling();
		}
    // SLICE 3: lazy-init Trash on first activation. Subsequent
    // activations call refreshTrash() so the list reflects any
    // out-of-band deletions/restores since the user last viewed it.
    if (name === 'trash') {
      initTrashOnce();
      refreshTrash();
    }
    if (name === 'history') {
      initHistoryOnce();
      refreshHistory();
    }
    if (name === 'branches') {
      initBranchesOnce();
      refreshBranches();
    } else {
      clearTimeout(branchPoll);
    }
    // SLICE 6: lazy-init Maintenance. Wires the per-card Run buttons
    // and resumes any SSE stream that was open when the user
    // navigated away — handled by re-reading active op state via
    // GET /api/maintenance/{kind}.
    if (name === 'maintenance') {
      initMaintenanceOnce();
    }
    // Permissions tab: lazy-init the handlers once, then refresh the
    // default-owner field each activation so it reflects any out-of-band change.
    if (name === 'permissions') {
      initPermissionsOnce();
      refreshPermissions();
    }
    // SLICE 4: lazy-init Destinations. Loads the saved-destinations
    // list and wires the kind-picker → dynamic-fields swap. Returning
    // to the tab refreshes the list so any out-of-band CRUD (from
    // another browser, jmctl, etc.) is reflected.
    if (name === 'destinations') {
      initDestinationsOnce();
      refreshDestinations();
    }
    // SLICE 5: lazy-init Backups. The Backups tab depends on the
    // destinations list (the dropdown lists profile names), so the
    // first activation triggers a destinations refresh too. Returning
    // to the tab re-fetches schedules so any out-of-band CRUD or
    // recently-fired runs are reflected.
    if (name === 'backups') {
      initBackupsOnce();
      refreshBackups();
    }
    // SLICE 8: lazy-init Settings. Loads current settings from the
    // server + applies the persisted theme on first activation; the
    // form populates each time the tab is shown so out-of-band edits
    // (jmctl, another browser) are reflected.
    if (name === 'settings') {
      initSettingsOnce();
      refreshSettings();
    }
  }

  window.addEventListener('hashchange', route);

  // -------- State --------
  const state = {
    sourceRoots: [],
    destMount: '/jfs',
    activeRoot: null,
    cwd: null,
    selectedPath: null,
    jobs: new Map(),
    adminKey: localStorage.getItem('jm-admin-key') || '',
    previewAbort: null,
    destPreviewAbort: null,
    destPreviewTimer: null,
    // SLICE 1: which Direction the user has picked. Drives which
    // browse endpoint the source picker hits, what the dest input
    // placeholder shows, and which Direction value goes on the
    // POST /api/migrate body. Default "in" matches the pre-SLICE-1
    // behavior so the page boots into the familiar workflow.
    direction: 'in',
    // Last computed source-preview totals for the current selection.
    // Passed into the job on submit so the progress bar can show real %
    // instead of an indeterminate placeholder.
    previewTotals: { bytes: 0, files: 0, truncated: false },
  };

  let authPromptDeclined = false;
  let authRequestPromise = null;

  function updateAuthState(message) {
    const el = $('#auth-state');
    if (el) el.textContent = message;
  }

  updateAuthState(state.adminKey
    ? 'Admin key stored · verification pending'
    : 'Authentication not yet verified');

  function storeAdminKey(key) {
    state.adminKey = key;
    localStorage.setItem('jm-admin-key', key);
    authPromptDeclined = false;
    updateAuthState('Admin key stored · verification pending');
  }

  function clearAdminKey(key) {
    // A newer key may have arrived from the shared dialog while this request
    // was in flight. Never erase it in response to an older request's 401.
    if (key !== undefined && state.adminKey !== key) return;
    state.adminKey = '';
    localStorage.removeItem('jm-admin-key');
  }

  // All concurrent 401 responses await one in-page dialog. Native modal
  // prompts are unavailable in embedded browsers and can also multiply when Farm,
  // Overview and Link poll at the same time. Cancelling suppresses background
  // re-opening until the operator explicitly uses the footer recovery button.
  function requestAdminKey({ message = '', force = false } = {}) {
    if (authRequestPromise) return authRequestPromise;
    if (authPromptDeclined && !force) return Promise.resolve(null);

    const dialog = $('#auth-dialog');
    const form = $('#auth-form');
    const input = $('#auth-key-input');
    const status = $('#auth-dialog-status');
    const cancelButton = $('#auth-dialog-cancel');
    if (!dialog || !form || !input || !status || !cancelButton || typeof dialog.showModal !== 'function') {
      authPromptDeclined = true;
      updateAuthState('Authentication required · use a supported browser');
      return Promise.resolve(null);
    }

    authPromptDeclined = false;
    status.textContent = message;
    status.hidden = !message;
    input.value = '';

    authRequestPromise = new Promise((resolve) => {
      let settled = false;

      const cleanup = () => {
        form.removeEventListener('submit', onSubmit);
        cancelButton.removeEventListener('click', onCancel);
        dialog.removeEventListener('cancel', onDialogCancel);
        dialog.removeEventListener('close', onUnexpectedClose);
      };
      const finish = (key) => {
        if (settled) return;
        settled = true;
        cleanup();
        if (dialog.open) dialog.close();
        input.value = '';
        authRequestPromise = null;
        resolve(key);
      };
      const onSubmit = (event) => {
        event.preventDefault();
        const key = input.value.trim();
        if (!key) {
          status.textContent = 'Enter the admin key to continue.';
          status.hidden = false;
          input.focus();
          return;
        }
        finish(key);
      };
      const onCancel = () => {
        authPromptDeclined = true;
        updateAuthState('Authentication required · key entry cancelled');
        finish(null);
      };
      const onDialogCancel = (event) => {
        event.preventDefault();
        onCancel();
      };
      const onUnexpectedClose = () => {
        if (!settled) onCancel();
      };

      form.addEventListener('submit', onSubmit);
      cancelButton.addEventListener('click', onCancel);
      dialog.addEventListener('cancel', onDialogCancel);
      dialog.addEventListener('close', onUnexpectedClose);
      // Defer opening until authRequestPromise has been assigned, so another
      // 401 arriving in the same turn observes and reuses this request.
      queueMicrotask(() => {
        try {
          if (!dialog.open) dialog.showModal();
          input.focus();
        } catch {
          authPromptDeclined = true;
          updateAuthState('Authentication required · dialog unavailable');
          finish(null);
        }
      });
    });
    return authRequestPromise;
  }

  // -------- Fetch helpers --------
  function authHeaders() {
    const h = { 'Content-Type': 'application/json' };
    if (state.adminKey) h['X-JuiceMount-Admin-Key'] = state.adminKey;
    return h;
  }

  function compactHTTPError(raw, contentType) {
    let detail = String(raw || '');
    if ((contentType || '').includes('application/json')) {
      try {
        const parsed = JSON.parse(detail);
        detail = parsed.error || parsed.message || parsed.detail || detail;
      } catch { /* retain the bounded raw response */ }
    } else if ((contentType || '').includes('text/html') || /<\/?[a-z][\s\S]*>/i.test(detail)) {
      // Reverse proxies and static preview servers return complete HTML error
      // documents. Render one useful sentence, never the markup dump.
      const message = detail.match(/<p[^>]*>\s*Message:\s*([^<]+)<\/p>/i);
      detail = message ? message[1] : detail.replace(/<script[\s\S]*?<\/script>/gi, ' ')
        .replace(/<style[\s\S]*?<\/style>/gi, ' ')
        .replace(/<[^>]+>/g, ' ');
    }
    detail = detail.replace(/\s+/g, ' ').trim();
    if (detail.length > 240) detail = detail.slice(0, 237) + '…';
    return detail;
  }

  async function api(method, path, body, authRetry = false) {
    const opts = { method, headers: authHeaders() };
    if (body) opts.body = JSON.stringify(body);
    // path is "/api/..." with no base; rewrite to BASE-relative.
    const url = path.startsWith('/api') ? BASE + path : path;
    const sentKey = state.adminKey;
    const r = await fetch(url, opts);
    if (r.status === 401) {
      updateAuthState('Authentication required');
      // Another concurrent request may already have collected a key while
      // this request was in flight. Retry with it instead of opening a
      // second native prompt.
      if (!authRetry && state.adminKey && state.adminKey !== sentKey) {
        return api(method, path, body, true);
      }
      if (authRetry) {
        clearAdminKey(sentKey);
        authPromptDeclined = true;
        updateAuthState('Admin key rejected · enter the correct key to retry');
        throw new Error('authentication failed');
      }
      const rejectedStoredKey = Boolean(sentKey && state.adminKey === sentKey);
      if (rejectedStoredKey) clearAdminKey(sentKey);
      // Background Farm/Overview polls often fail together. Once the user
      // declines, suppress the dialog until they explicitly reopen it instead
      // of nagging on every interval tick.
      if (authPromptDeclined) throw new Error('authentication required');
      const key = await requestAdminKey({
        message: rejectedStoredKey ? 'The saved admin key was rejected. Enter the current server key.' : '',
      });
      if (key) {
        storeAdminKey(key);
        return api(method, path, body, true); // retry once
      }
      throw new Error('authentication required');
    }
    if (!r.ok) {
      const detail = compactHTTPError(await r.text(), r.headers.get('content-type'));
      throw new Error(`${r.status} ${r.statusText}${detail ? ' — ' + detail : ''}`);
    }
    updateAuthState(state.adminKey ? 'Admin key verified' : 'Authentication disabled');
    if (r.status === 204) return null;
    return r.json();
  }

  // -------- Source roots --------
  async function loadSources() {
    const data = await api('GET', '/api/sources');
    state.sourceRoots = data.sources || [];
    state.destMount = data.destination || '/jfs';
    renderSourceRoots();
  }

  // sourceRootsForDirection returns the list of root paths the
  // source-picker should surface for the active Direction. For
  // DirectionIn that's the configured /sources/... mounts; for
  // DirectionOut / DirectionBetween it's a single entry — the
  // JuiceFS volume root (/jfs). Keeps the UI flow identical across
  // directions: pick a root, then browse into it.
  function sourceRootsForDirection() {
    if (state.direction === 'in') return state.sourceRoots;
    // Out / Between: the only valid source root is the JuiceFS volume.
    return [state.destMount];
  }

  // browseEndpointForPath returns the right /api/browse... endpoint
  // for a path. /jfs/... paths hit the SLICE-1 /api/browse-jfs handler;
  // everything else hits the original /api/browse. The split keeps the
  // backend's pathAllowed checks tight (each handler validates against
  // exactly one root).
  function browseEndpointForPath(path) {
    if (path === state.destMount || path.startsWith(state.destMount + '/')) {
      return '/api/browse-jfs';
    }
    return '/api/browse';
  }

  function renderSourceRoots() {
    const wrap = $('#source-roots');
    wrap.innerHTML = '';
    const roots = sourceRootsForDirection();
    if (roots.length === 0) {
      wrap.textContent = '(no source roots configured)';
      return;
    }
    for (const root of roots) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'source-root-btn';
      btn.textContent = root;
      btn.addEventListener('click', () => browseInto(root, btn));
      wrap.appendChild(btn);
    }
  }

  // -------- Browser --------
  async function browseInto(path, btn) {
    $$('.source-root-btn').forEach((b) => b.classList.toggle('active', b === btn));
    const roots = sourceRootsForDirection();
    state.activeRoot = roots.find((r) => path === r || path.startsWith(r + '/')) || path;
    await listDir(path);
  }

  async function listDir(path) {
    const endpoint = browseEndpointForPath(path);
    const data = await api('GET', `${endpoint}?path=${encodeURIComponent(path)}`);
    state.cwd = data.path;
    state.selectedPath = path;
    updateSelectedDisplay();
    suggestDefaultDestination(path);

    $('#browser').hidden = false;
    $('#cwd').textContent = state.cwd;
    $('#up-btn').disabled = state.cwd === state.activeRoot;

    const ul = $('#entries');
    ul.innerHTML = '';

    for (const e of (data.entries || [])) {
      const li = document.createElement('li');
      li.dataset.name = e.name;
      li.dataset.isDir = String(e.is_dir);

      const icon = document.createElement('span');
      icon.className = 'entry-icon';
      icon.textContent = e.is_dir ? '📁' : '📄';
      li.appendChild(icon);

      const name = document.createElement('span');
      name.className = 'entry-name';
      name.textContent = e.name;
      li.appendChild(name);

      if (!e.is_dir) {
        const sz = document.createElement('span');
        sz.className = 'entry-size';
        sz.textContent = formatBytes(e.size);
        li.appendChild(sz);
      }

      li.addEventListener('click', () => onEntryClick(e, li));
      li.addEventListener('dblclick', () => {
        if (e.is_dir) listDir(state.cwd + '/' + e.name);
      });
      ul.appendChild(li);
    }
  }

  function onEntryClick(entry, li) {
    $$('#entries li').forEach((x) => x.classList.toggle('selected', x === li));
    state.selectedPath = state.cwd + '/' + entry.name;
    updateSelectedDisplay();
    suggestDefaultDestination(state.selectedPath);
  }

  function updateSelectedDisplay() {
    $('#selected-source').textContent = state.selectedPath || '(nothing selected yet)';
    $('#start-btn').disabled = !state.selectedPath;
    if (state.selectedPath) {
      fetchPreview(state.selectedPath);
    } else {
      $('#preview').hidden = true;
    }
  }

  function suggestDefaultDestination(source) {
    const input = $('#dest-input');
    if (input.value && input.dataset.userEdited === 'true') {
      updateDestPreview();
      return;
    }
    // SLICE 1: destination shape depends on Direction:
    //   - In: strip source-root prefix, prepend destMount (/jfs/...)
    //   - Out: strip destMount prefix from source, prepend the first
    //     configured source-root (so /jfs/Film → /sources/.../Film).
    //     The user can still edit.
    //   - Between: stub — leave blank; the validation flow surfaces
    //     the Destinations-tab message when they hit Start.
    if (state.direction === 'in') {
      let rel = source;
      let match = '';
      for (const root of state.sourceRoots) {
        if ((source === root || source.startsWith(root + '/')) && root.length > match.length) {
          match = root;
        }
      }
      if (match) {
        rel = source.slice(match.length);
        if (source === match) {
          rel = '/' + (match.split('/').filter(Boolean).pop() || 'imported');
        }
      }
      if (!rel.startsWith('/')) rel = '/' + rel;
      input.value = state.destMount + rel;
    } else if (state.direction === 'out') {
      let rel = source;
      if (source === state.destMount) {
        rel = '/exported';
      } else if (source.startsWith(state.destMount + '/')) {
        rel = source.slice(state.destMount.length);
      }
      if (!rel.startsWith('/')) rel = '/' + rel;
      const firstHostRoot = state.sourceRoots[0] || '/external';
      input.value = firstHostRoot + rel;
    } else {
      // direction === 'between' — placeholder only; submission will
      // surface the SLICE-4 message.
      input.value = '';
    }
    updateDestPreview();
  }

  $('#dest-input').addEventListener('input', (e) => {
    e.target.dataset.userEdited = 'true';
    updateDestPreview();
  });

  $('#up-btn').addEventListener('click', () => {
    const idx = state.cwd.lastIndexOf('/');
    if (idx <= 0) return;
    const parent = state.cwd.slice(0, idx) || '/';
    listDir(parent);
  });

  // -------- Direction --------
  // SLICE 1: hash-route stays on Migrations; the Direction picker
  // is a sub-control of the Migrations tab. Changing it resets the
  // active selection (source roots differ between In/Out) and
  // rerenders the picker. Submit-time the Direction value goes on
  // the POST body so handleMigrate can apply the right shape rules.
  function onDirectionChange() {
    const sel = document.querySelector('input[name="direction"]:checked');
    if (!sel) return;
    state.direction = sel.value;
    // Adjust the source-pane hint so users know which root the
    // picker is browsing.
    const hint = $('#source-hint');
    if (state.direction === 'in') {
      hint.textContent = 'Browse a source root and pick a directory to import into JuiceFS.';
    } else if (state.direction === 'out') {
      hint.textContent = 'Pick a directory inside /jfs to export to a host path.';
    } else {
      hint.textContent = 'Pick a directory inside /jfs to copy to a second JuiceFS volume (Destinations tab, slice-4).';
    }
    // Clear the current selection; the previous source root may not
    // even be visible under the new Direction.
    state.activeRoot = null;
    state.cwd = null;
    state.selectedPath = null;
    $('#browser').hidden = true;
    $('#preview').hidden = true;
    $('#dest-preview').hidden = true;
    $('#dest-input').value = '';
    $('#dest-input').dataset.userEdited = 'false';
    $('#start-btn').disabled = true;
    updateSelectedDisplay();
    renderSourceRoots();
  }
  $$('input[name="direction"]').forEach((r) => r.addEventListener('change', onDirectionChange));

  // -------- Migrate --------
  $('#start-btn').addEventListener('click', async () => {
    const dest = $('#dest-input').value.trim();
    if (!state.selectedPath || !dest) return;
    $('#error').hidden = true;
    try {
      const job = await api('POST', '/api/migrate', {
        source: state.selectedPath,
        destination: dest,
        direction: state.direction,
        options: collectOptions(),
        // Pass the preview's scanned bytes total. If the scan was
        // truncated we still send it — the bar will overshoot 100%
        // and clamp visually, which is better UX than no bar at all.
        total_bytes: state.previewTotals.bytes,
      });
      $('#dest-input').dataset.userEdited = 'false';
      addJob(job);
    } catch (err) {
      $('#error').textContent = err.message;
      $('#error').hidden = false;
    }
  });

  // -------- Options form → JSON --------
  function collectOptions() {
    const linesOf = (id) => $(id).value.split('\n').map(s => s.trim()).filter(Boolean);
    return {
      preserve_structure: $('#opt-preserve-structure').checked,
      preserve_times:     $('#opt-preserve-times').checked,
      dry_run:            $('#opt-dry-run').checked,
      skip_junk:          $('#opt-skip-junk').checked,
      verify:             $('#opt-verify').checked,
      bw_limit:           Math.max(0, parseInt($('#opt-bwlimit').value, 10) || 0),
      threads:            Math.max(1, parseInt($('#opt-threads').value, 10) || 10),
      excludes:           linesOf('#opt-excludes'),
      includes:           linesOf('#opt-includes'),
    };
  }

  // -------- Destination preview --------
  // Calls /api/resolve-destination with the current source + dest +
  // preserve toggle, displays the resolved URLs and 3 example file
  // mappings so users can sanity-check where files will land BEFORE
  // hitting Start. Debounced 150ms to absorb keystrokes.
  function updateDestPreview() {
    if (state.destPreviewTimer) clearTimeout(state.destPreviewTimer);
    state.destPreviewTimer = setTimeout(updateDestPreviewNow, 150);
  }

  async function updateDestPreviewNow() {
    const dest = $('#dest-input').value.trim();
    const previewEl = $('#dest-preview');
    if (!state.selectedPath || !dest) {
      previewEl.hidden = true;
      return;
    }
    previewEl.hidden = false;
    const errEl = $('#dest-preview-error');
    errEl.hidden = true;

    if (state.destPreviewAbort) state.destPreviewAbort.abort();
    state.destPreviewAbort = new AbortController();

    try {
      const r = await fetch(apiURL('/resolve-destination'), {
        method: 'POST',
        headers: authHeaders(),
        body: JSON.stringify({
          source: state.selectedPath,
          destination: dest,
          direction: state.direction,
          preserve_structure: $('#opt-preserve-structure').checked,
        }),
        signal: state.destPreviewAbort.signal,
      });
      if (!r.ok) {
        const msg = await r.text();
        errEl.textContent = msg.trim() || `${r.status} ${r.statusText}`;
        errEl.hidden = false;
        $('#dest-preview-source-url').textContent = '—';
        $('#dest-preview-dest-url').textContent = '—';
        $('#dest-preview-examples').innerHTML = '';
        $('#dest-preview-info').textContent = '';
        return;
      }
      const data = await r.json();
      $('#dest-preview-info').textContent = data.info || '';
      $('#dest-preview-source-url').textContent = data.source_url || '—';
      $('#dest-preview-dest-url').textContent = data.destination_url || '—';
      const ul = $('#dest-preview-examples');
      ul.innerHTML = '';
      const mappings = (data.example_mappings || []).slice(0, 3);
      if (mappings.length === 0) {
        const li = document.createElement('li');
        li.className = 'src';
        li.textContent = '(no sample files found in selection)';
        ul.appendChild(li);
      }
      for (const m of mappings) {
        const li = document.createElement('li');
        li.innerHTML = `<span class="src">${escapeHtml(m.source)}</span>` +
                       `<span class="arrow">→</span>` +
                       `<span class="dst">${escapeHtml(m.destination)}</span>`;
        ul.appendChild(li);
      }
    } catch (err) {
      if (err.name === 'AbortError') return;
      errEl.textContent = 'Preview failed: ' + err.message;
      errEl.hidden = false;
    }
  }

  // Preserve-structure toggle directly affects destination semantics,
  // so re-run the preview when it flips.
  $('#opt-preserve-structure').addEventListener('change', updateDestPreview);

  // -------- Source preview --------
  async function fetchPreview(path) {
    if (state.previewAbort) state.previewAbort.abort();
    state.previewAbort = new AbortController();
    const previewEl = $('#preview');
    previewEl.hidden = false;
    $('#preview-files').textContent = '…';
    $('#preview-size').textContent = '…';
    $('#preview-dirs').textContent = '…';
    $('#preview-types').textContent = 'scanning…';
    try {
      const url = `${BASE}/api/preview?path=${encodeURIComponent(path)}`;
      const r = await fetch(url, { headers: authHeaders(), signal: state.previewAbort.signal });
      if (!r.ok) throw new Error(`${r.status} ${r.statusText}`);
      const data = await r.json();
      // When the walker hit the entry cap, every number is a lower
      // bound, not a final value. Prefix with "≥" and add a "still
      // scanning" note so users don't read partial totals as truth.
      state.previewTotals = {
        bytes: data.bytes,
        files: data.files,
        truncated: !!data.truncated,
      };
      const prefix = data.truncated ? '≥' : '';
      $('#preview-files').textContent = prefix + data.files.toLocaleString();
      $('#preview-size').textContent = prefix + formatBytes(data.bytes);
      $('#preview-dirs').textContent = prefix + data.directories.toLocaleString();
      const exts = Object.entries(data.ext_counts || {})
        .sort((a, b) => b[1] - a[1])
        .slice(0, 6)
        .map(([k, v]) => `<span class="ext-pill"><strong>${escapeHtml(k)}</strong>: ${v.toLocaleString()}</span>`)
        .join(' ');
      $('#preview-types').innerHTML = exts +
        (data.truncated ? ' <span class="hint">(scan capped — totals are lower bounds)</span>' : '');
    } catch (err) {
      if (err.name === 'AbortError') return;
      $('#preview-types').textContent = 'preview failed: ' + err.message;
    }
  }

  // -------- Jobs --------
  async function loadJobs() {
    const jobs = await api('GET', '/api/jobs');
    for (const j of (jobs || [])) addJob(j);
  }

  function addJob(job) {
    if (state.jobs.has(job.id)) {
      // Update existing card
      renderJob(job);
      return;
    }
    state.jobs.set(job.id, { job, sse: null });
    renderJob(job);
    if (job.state === 'pending' || job.state === 'running') {
      subscribeJob(job.id);
    }
  }

  function subscribeJob(id) {
    const entry = state.jobs.get(id);
    if (!entry || entry.sse) return;
    const url = state.adminKey
      ? `${BASE}/api/jobs/${id}/stream?key=${encodeURIComponent(state.adminKey)}`
      : `${BASE}/api/jobs/${id}/stream`;
    const es = new EventSource(url);
    entry.sse = es;
    es.addEventListener('message', async (e) => {
      try {
        const ev = JSON.parse(e.data);
        entry.job.last = ev;
        // Refresh job state from the JSON endpoint occasionally;
        // SSE only carries ProgressEvent so the state field may
        // be stale.
        const fresh = await api('GET', `/api/jobs/${id}`);
        Object.assign(entry.job, fresh);
        renderJob(entry.job);
        if (['done', 'error', 'canceled'].includes(entry.job.state)) {
          es.close();
          entry.sse = null;
        }
      } catch (err) {
        console.error('progress parse', err);
      }
    });
    es.addEventListener('error', () => {
      es.close();
      entry.sse = null;
      // poll once more in 2s to get final state
      setTimeout(async () => {
        try {
          const fresh = await api('GET', `/api/jobs/${id}`);
          Object.assign(entry.job, fresh);
          renderJob(entry.job);
        } catch (_) {}
      }, 2000);
    });
  }

  function renderJob(job) {
    let el = document.getElementById('job-' + job.id);
    if (!el) {
      el = document.createElement('li');
      el.id = 'job-' + job.id;
      el.className = 'job';
      $('#job-list').prepend(el);
    }

    const last = job.last || {};
    const bytes = last.bytes || 0;
    const files = last.files || 0;
    const errors = last.errors || 0;
    const etaSec = last.eta_sec || 0;

    // Real progress when we have a total from the preview pane;
    // indeterminate placeholder otherwise.
    let progressClass = '';
    let progressWidth = '0%';
    const total = job.total_bytes || 0;
    if (job.state === 'done') { progressClass = 'done'; progressWidth = '100%'; }
    else if (job.state === 'error') { progressClass = 'error'; progressWidth = '100%'; }
    else if (job.state === 'canceled') { progressWidth = '0%'; }
    else if (job.state === 'running') {
      if (total > 0) {
        const pct = Math.min(99, Math.max(1, Math.round((bytes / total) * 100)));
        progressWidth = pct + '%';
      } else {
        progressClass = 'indeterminate';
        progressWidth = '100%';
      }
    }

    el.innerHTML = `
      <div class="job-head">
        <span class="job-id">${job.id}</span>
        <span class="job-state ${job.state}">${job.state}</span>
      </div>
      <div class="job-paths">${escapeHtml(job.source)} → ${escapeHtml(job.destination)}</div>
      <div class="progress-bar"><div class="progress-fill ${progressClass}" style="width:${progressWidth}"></div></div>
      <div class="job-stats">
        <span><strong>${files}</strong> files</span>
        <span><strong>${formatBytes(bytes)}</strong>${total > 0 ? ' / ' + formatBytes(total) : ''} copied</span>
        ${total > 0 && job.state === 'running' ? `<span><strong>${Math.min(99, Math.round((bytes / total) * 100))}%</strong></span>` : ''}
        <span><strong>${errors}</strong> errors</span>
        ${etaSec > 0 ? `<span>ETA <strong>${etaSec}s</strong></span>` : ''}
        ${(job.state === 'pending' || job.state === 'running')
          ? `<button class="job-cancel" data-id="${job.id}">Cancel</button>` : ''}
        ${(job.state === 'canceled' || job.state === 'error')
          ? `<button class="job-resume" data-id="${job.id}">Resume</button>` : ''}
      </div>
      ${job.error ? `<p class="error">${escapeHtml(job.error)}</p>` : ''}
    `;
    el.querySelectorAll('.job-cancel').forEach((b) => {
      b.addEventListener('click', () => cancelJob(b.dataset.id));
    });
    el.querySelectorAll('.job-resume').forEach((b) => {
      b.addEventListener('click', () => resumeJob(b.dataset.id));
    });
  }

  // resumeJob re-submits a canceled/errored job's source+dest+options
  // as a new job. juicefs sync --update --check-change is in args by
  // default so files already at the destination are skipped, making
  // this a true resume rather than a re-copy. The original job stays
  // in the list (terminal state) and a fresh card appears at the top.
  async function resumeJob(id) {
    const entry = state.jobs.get(id);
    if (!entry) return;
    const orig = entry.job;
    // SLICE 1: prefer the persisted direction (now stored on Job since
    // the slice-1 reviewer fix). Falls back to path inference only for
    // pre-SLICE-1 records that lack the field. Backend also defaults
    // empty → "in", so this is belt-and-suspenders for the UI.
    let dir = orig.direction || '';
    if (!dir) {
      dir = 'in';
      if (orig.source && (orig.source === state.destMount || orig.source.startsWith(state.destMount + '/'))) {
        dir = 'out';
      }
    }
    // Sync the UI radio to the resumed job's direction so the picker
    // doesn't lie about the new job's direction immediately after submit.
    state.direction = dir;
    const radio = document.querySelector(`input[name="direction"][value="${dir}"]`);
    if (radio) radio.checked = true;
    try {
      const job = await api('POST', '/api/migrate', {
        source: orig.source,
        destination: orig.destination,
        direction: dir,
        options: orig.options,
        total_bytes: orig.total_bytes || 0,
      });
      addJob(job);
    } catch (err) {
      $('#error').textContent = 'Resume failed: ' + err.message;
      $('#error').hidden = false;
    }
  }

  async function cancelJob(id) {
    try {
      await api('DELETE', `/api/jobs/${id}`);
    } catch (e) {
      console.error('cancel', e);
    }
  }

  // -------- Helpers --------
  function formatBytes(b) {
    if (!b) return '0 B';
    const u = ['B', 'KB', 'MB', 'GB', 'TB', 'PB'];
    let i = 0;
    while (b >= 1024 && i < u.length - 1) { b /= 1024; i++; }
    return `${b.toFixed(i ? 2 : 0)} ${u[i]}`;
  }

  function escapeHtml(s) {
    return String(s || '').replace(/[&<>"']/g, (c) => ({
      '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
    }[c]));
  }

  // -------- Migrations tab lazy init --------
  // The migrator API endpoints (sources, jobs, etc.) are network
  // calls; we don't want them firing for users who navigate straight
  // to a placeholder tab. initMigrationsOnce guards against repeat
  // initialization when the user toggles between tabs.
  let migrationsInited = false;
  function initMigrationsOnce() {
    if (migrationsInited) return;
    migrationsInited = true;
    (async () => {
      try {
        await loadSources();
        await loadJobs();
        if (state.adminKey) {
          $('#auth-state').textContent = 'Admin key configured';
        }
      } catch (err) {
        $('#error').textContent = 'Failed to initialize: ' + err.message;
        $('#error').hidden = false;
      }
    })();
    // Re-poll jobs list periodically to catch new entries created
    // out-of-band (e.g. from another browser tab or jmctl). Interval
    // starts only after first activation so placeholder tabs don't
    // fire useless requests.
    setInterval(loadJobs, 10000);
  }

  // -------- Overview (SLICE 2) --------
  // Read-only dashboard. Polls /api/overview every OVERVIEW_INTERVAL_MS
  // while the tab is visible AND the document is visible. Polling
  // pauses on document.hidden (background tab / screen lock) and on
  // tab-switch away from #/overview; it resumes on the next visible
  // window. Each card re-renders from one section of OverviewSnapshot
  // — per-section .error strings render in a small error pill so a
  // failing backend degrades only that card.
  const OVERVIEW_INTERVAL_MS = 10000;
  const overviewState = {
    inited: false,
    timer: null,
    inFlight: false,
  };

  // initOverviewOnce wires the visibilitychange listener exactly once.
  // The listener pauses/resumes the poller based on document.visibilityState
  // so background tabs don't burn CPU or fire backend probes.
  function initOverviewOnce() {
    if (overviewState.inited) return;
    overviewState.inited = true;
    document.addEventListener('visibilitychange', () => {
      // visibilityState transitions: 'visible' ↔ 'hidden'. We only
      // (re)start polling when the dashboard tab is the active one;
      // a hidden window while sitting on Overview should not be
      // polling. Conversely a foreground window on a different tab
      // should not be polling Overview either.
      const onOverview = location.hash === '#/overview';
      if (document.visibilityState === 'visible' && onOverview) {
        startOverviewPolling();
      } else {
        stopOverviewPolling();
      }
    });
  }

  function startOverviewPolling() {
    if (overviewState.timer) return; // already running
    if (document.visibilityState !== 'visible') return; // window hidden
    // Fire one immediately so the UI doesn't show stale "—" placeholders
    // for the first OVERVIEW_INTERVAL_MS while waiting for the tick.
    pollOverview();
    overviewState.timer = setInterval(pollOverview, OVERVIEW_INTERVAL_MS);
  }

  function stopOverviewPolling() {
    if (!overviewState.timer) return;
    clearInterval(overviewState.timer);
    overviewState.timer = null;
  }

  // ---- Farm tab (Phase 1, read-only): poll /api/farm while visible. The farm
  // pre-aggregates into farm-status.json; we relay + render it as plain-English
  // education for a NON-ENGINEER: a "what is the farm?" explainer, a per-kind
  // process-provenance table, the last sweep as a sentence, coverage health with
  // micro progress bars, and a read-only governor (knob) inspector.
  //
  // Security note: every value that comes off the wire is rendered with
  // textContent / DOM nodes (never innerHTML), so an untrusted target path or
  // model string can't inject markup.
  let farmTimer = null;
  let farmExplainerInited = false;
  const FARM_EXPLAINER_KEY = 'jm-farm-explainer-dismissed';

  // Phase 4: the "Generate on the farm" trigger polls /api/farm/jobs on its
  // own ~5s cadence (faster than the 10s farm-status rollup so a freshly
  // queued job + worker presence feel live). Its timer is started/stopped
  // by the SAME tab lifecycle (startFarmPolling/stopFarmPolling) so there's
  // never a second uncleared interval running after the tab is left.
  let farmJobsTimer = null;
  let farmWorkersTimer = null;
	let farmGenerateInited = false;
	const FARM_JOBS_INTERVAL_MS = 5000;
	const FARM_JOBS_PAGE_SIZE = 12;
	let farmSweepInFlight = false;
	let farmControlInFlight = false;
	let farmControlState = { known: false, paused: false, watch_enabled: true };
	let farmJobsVisibleLimit = FARM_JOBS_PAGE_SIZE;
	let farmJobsSnapshot = [];
	let farmJobsWorkersActive = false;
	const farmJobControlInFlight = new Set();

  function startFarmPolling() {
    initFarmExplainerOnce();
    initFarmGenerateOnce();
    initFarmConfigOnce();
    loadFarm();
    loadFarmJobs();
    loadFarmWorkers();
    if (!farmTimer) farmTimer = setInterval(loadFarm, 10000);
    if (!farmJobsTimer) farmJobsTimer = setInterval(loadFarmJobs, FARM_JOBS_INTERVAL_MS);
    if (!farmWorkersTimer) farmWorkersTimer = setInterval(loadFarmWorkers, FARM_JOBS_INTERVAL_MS);
  }
  function stopFarmPolling() {
    if (farmTimer) { clearInterval(farmTimer); farmTimer = null; }
    if (farmJobsTimer) { clearInterval(farmJobsTimer); farmJobsTimer = null; }
    if (farmWorkersTimer) { clearInterval(farmWorkersTimer); farmWorkersTimer = null; }
  }

  // initFarmExplainerOnce wires the dismissible "What is the farm?" banner.
  // Dismissal persists in localStorage so it doesn't nag on every visit; a
  // missing/blocked localStorage degrades to "always shown" rather than erroring.
  function initFarmExplainerOnce() {
    if (farmExplainerInited) return;
    farmExplainerInited = true;
    const box = $('#farm-explainer');
    const dismiss = $('#farm-explainer-dismiss');
    let dismissed = false;
    try { dismissed = localStorage.getItem(FARM_EXPLAINER_KEY) === '1'; } catch (_) {}
    if (box) box.hidden = dismissed;
    if (dismiss) {
      dismiss.addEventListener('click', () => {
        if (box) box.hidden = true;
        try { localStorage.setItem(FARM_EXPLAINER_KEY, '1'); } catch (_) {}
      });
    }
  }

  // ---- Phase 4: "Generate on the farm" trigger ----
  // initFarmGenerateOnce wires the sweep form exactly once: the Queue button,
  // the path input (button enabled only when non-empty), and the kind
  // checkboxes. Polling of /api/farm/jobs is driven by startFarmPolling so it
  // shares the tab lifecycle.
  function initFarmGenerateOnce() {
    if (farmGenerateInited) return;
    farmGenerateInited = true;
    const pathEl = $('#farm-sweep-path');
    const btn = $('#farm-sweep-btn');
    if (pathEl) {
      pathEl.addEventListener('input', updateFarmSweepButton);
      // Enter in the path field queues the sweep (when valid).
      pathEl.addEventListener('keydown', (e) => {
        if (e.key === 'Enter' && !btn.disabled) { e.preventDefault(); submitFarmSweep(); }
      });
    }
    if (btn) btn.addEventListener('click', submitFarmSweep);
		const clearBtn = $('#farm-jobs-clear');
		if (clearBtn) clearBtn.addEventListener('click', clearFarmFinishedJobs);
		const moreBtn = $('#farm-jobs-more');
		if (moreBtn) moreBtn.addEventListener('click', () => {
			farmJobsVisibleLimit += FARM_JOBS_PAGE_SIZE;
			renderFarmJobsList(farmJobsSnapshot, farmJobsWorkersActive);
		});
		const collapseBtn = $('#farm-jobs-collapse');
		if (collapseBtn) collapseBtn.addEventListener('click', () => {
			farmJobsVisibleLimit = FARM_JOBS_PAGE_SIZE;
			renderFarmJobsList(farmJobsSnapshot, farmJobsWorkersActive);
		});
		const queueToggle = $('#farm-queue-toggle');
		if (queueToggle) queueToggle.addEventListener('click', () => updateFarmControl({ paused: !farmControlState.paused }));
		const watchToggle = $('#farm-watch-toggle');
		if (watchToggle) watchToggle.addEventListener('click', () => updateFarmControl({ watch_enabled: !farmControlState.watch_enabled }));
		updateFarmSweepButton();
  }

  // clearFarmFinishedJobs removes terminal (done/failed) rows from the
  // Recent-jobs list server-side, then refreshes. Running/queued jobs are
  // preserved by the backend (POST /api/farm/jobs/clear). A brief inline
  // flash reports the count.
  async function clearFarmFinishedJobs() {
    const btn = $('#farm-jobs-clear');
    const flash = $('#farm-jobs-clear-flash');
    if (btn) btn.disabled = true;
    try {
      const res = await api('POST', '/api/farm/jobs/clear');
      const n = (res && typeof res.cleared === 'number') ? res.cleared : 0;
      if (flash) {
        flash.textContent = n === 0 ? 'No finished jobs to clear.' : ('Cleared ' + n + ' finished job' + (n === 1 ? '' : 's') + '.');
        flash.hidden = false;
        setTimeout(() => { flash.hidden = true; }, 4000);
      }
		farmJobsVisibleLimit = FARM_JOBS_PAGE_SIZE;
      await loadFarmJobs();
    } catch (e) {
      if (flash) {
        flash.textContent = 'Clear failed: ' + (e.message || e);
        flash.hidden = false;
      }
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  // updateFarmSweepButton keeps the Queue button disabled while in-flight or
  // when the path is empty — the two states the form must never submit from.
  function updateFarmSweepButton() {
    const btn = $('#farm-sweep-btn');
    if (!btn) return;
    const path = ($('#farm-sweep-path').value || '').trim();
    btn.disabled = farmSweepInFlight || path === '';
  }

  // farmSweepKinds returns the checked kind values, in canonical order.
  function farmSweepKinds() {
    const kinds = [];
    if ($('#farm-kind-derivatives').checked) kinds.push('derivatives');
    if ($('#farm-kind-proxy').checked) kinds.push('proxy');
    if ($('#farm-kind-transcript').checked) kinds.push('transcript');
    return kinds;
  }

  // submitFarmSweep POSTs /api/farm/sweep with the typed path + checked kinds.
  // 200 → inline "Queued ✓ (id …)" + an immediate job-list refresh; 400 → the
  // backend's error string; 503 → a plain-English "queue unavailable" line.
  // The button stays disabled for the whole round-trip (farmSweepInFlight).
  async function submitFarmSweep() {
    const path = ($('#farm-sweep-path').value || '').trim();
    if (!path || farmSweepInFlight) return;
    const kinds = farmSweepKinds();
    const errEl = $('#farm-sweep-error');
    const flashEl = $('#farm-sweep-flash');
    errEl.hidden = true;
    flashEl.hidden = true;
    if (kinds.length === 0) {
      errEl.textContent = 'Pick at least one thing to generate (Derivatives, Proxy, or Transcript).';
      errEl.hidden = false;
      return;
    }

    farmSweepInFlight = true;
    updateFarmSweepButton();
    try {
      const r = await fetch(apiURL('/farm/sweep'), {
        method: 'POST',
        headers: authHeaders(),
        body: JSON.stringify({ path, kinds }),
      });
      if (r.status === 200) {
        let id = '';
        try { const data = await r.json(); id = data.id || ''; } catch (_) {}
        flashEl.textContent = 'Queued ✓' + (id ? ' (id ' + id + ')' : '');
        flashEl.hidden = false;
        // Refresh the job list immediately so the new row appears without
        // waiting for the next 5s tick.
        loadFarmJobs();
      } else if (r.status === 503) {
        errEl.textContent = "Farm queue unavailable — the manager isn't connected to Redis.";
        errEl.hidden = false;
      } else {
        // 400 (and any other non-200): surface the backend's message.
        let msg = '';
        try {
          const data = await r.clone().json();
          msg = data && data.error ? data.error : '';
        } catch (_) {}
        if (!msg) { try { msg = (await r.text()).trim(); } catch (_) {} }
        errEl.textContent = msg || (r.status + ' ' + r.statusText);
        errEl.hidden = false;
      }
    } catch (err) {
      errEl.textContent = 'Could not queue the sweep: ' + (err.message || err);
      errEl.hidden = false;
    } finally {
      farmSweepInFlight = false;
      updateFarmSweepButton();
    }
  }

  // loadFarmJobs polls GET /api/farm/jobs and renders the active-worker banner
  // + the recent-jobs list. Failures are swallowed (network blip / tab navigated
  // mid-flight) so a transient error doesn't blank the panel mid-session.
	async function loadFarmJobs() {
    let res;
    try { res = await api('GET', '/api/farm/jobs'); } catch (e) {
			renderFarmControl({ known: false });
			return;
		}
    if (!res) return;
		renderFarmControl(res.control || { known: false });
		const workers = Array.isArray(res.workers) ? res.workers : [];
		renderFarmActiveBanner(!!res.available, res.queue_depth || 0, farmControlState, workers);
		renderFarmQueueDepths(res.queue_depths || {});
		farmJobsSnapshot = Array.isArray(res.jobs) ? res.jobs : [];
		farmJobsWorkersActive = !!res.available;
		renderFarmJobsList(farmJobsSnapshot, farmJobsWorkersActive);
	}

	async function updateFarmControl(patch) {
		if (farmControlInFlight) return;
		farmControlInFlight = true;
		let controlError = '';
		const status = $('#farm-control-status');
		if (status) status.textContent = 'Applying control state…';
		renderFarmControl(farmControlState);
		try {
			const control = await api('PUT', '/api/farm/control', patch);
			renderFarmControl(control || { ...farmControlState, ...patch });
			await loadFarmJobs();
		} catch (e) {
			controlError = 'Control update failed: ' + (e.message || e);
		} finally {
			farmControlInFlight = false;
			renderFarmControl(farmControlState);
			if (status && controlError) status.textContent = controlError;
		}
	}

	function renderFarmControl(control) {
		farmControlState = {
			known: !!(control && control.known),
			paused: !!(control && control.paused),
			watch_enabled: !(control && control.watch_enabled === false),
			auto_paused: !!(control && control.auto_paused),
			pause_reason: (control && control.pause_reason) || '',
			node_holds: (control && control.node_holds) || { known: false, nodes: [] },
		};
		const queueBtn = $('#farm-queue-toggle');
		const watchBtn = $('#farm-watch-toggle');
		const status = $('#farm-control-status');
		if (queueBtn) {
			queueBtn.disabled = farmControlInFlight || !farmControlState.known;
			queueBtn.classList.toggle('engaged', farmControlState.paused);
			queueBtn.querySelector('.farm-transport-icon').textContent = !farmControlState.known ? '?' : (farmControlState.paused ? '▶' : 'Ⅱ');
			queueBtn.querySelector('strong').textContent = !farmControlState.known ? 'Queue state unknown' : (farmControlState.paused ? 'Resume queue' : 'Pause queue');
			queueBtn.querySelector('em').textContent = farmControlState.paused
				? (farmControlState.auto_paused ? 'Restore backend headroom before resuming' : 'Clear global pause; node holds remain in effect')
				: (farmControlState.known ? 'Finish active work, then stop claiming jobs' : 'Control state unavailable');
		}
		if (watchBtn) {
			watchBtn.disabled = farmControlInFlight || !farmControlState.known;
			watchBtn.classList.toggle('engaged', !farmControlState.watch_enabled);
			watchBtn.querySelector('strong').textContent = !farmControlState.known ? 'Discovery unknown' : (farmControlState.watch_enabled ? 'Discovery on' : 'Discovery off');
			watchBtn.querySelector('em').textContent = !farmControlState.known ? 'Control state unavailable' : (farmControlState.watch_enabled
				? 'Recursively watch for newly landed media'
				: 'Filesystem events are retained until re-enabled');
		}
		if (status && !farmControlInFlight) {
			const holds = farmControlState.node_holds;
			const nodes = Array.isArray(holds.nodes) ? holds.nodes : [];
			if (!farmControlState.known) {
				status.textContent = 'Global queue state unknown; control is unavailable.';
			} else if (farmControlState.paused) {
				status.textContent = farmControlState.pause_reason || 'Global queue paused. Active atomic jobs may still be finishing.';
			} else if (!holds.known) {
				status.textContent = 'Global pause off; configured node hold status unknown. Check farm configuration and node state.';
			} else if (holds.default_paused || holds.default_drain) {
				status.textContent = 'Global pause off; default node pause or drain remains in farm configuration.';
			} else if (nodes.length) {
				const names = nodes.slice(0, 3).map((node) => node.name).join(', ');
				status.textContent = `Global pause off; ${nodes.length} configured node hold${nodes.length === 1 ? '' : 's'} remain (${names}${nodes.length > 3 ? ', …' : ''}). Use Resume node for each held node.`;
			} else {
				status.textContent = 'Global pause off; no configured node holds. Check live node and storage state for claim eligibility.';
			}
		}
	}

  // Worker presence and queue depth are separate observations; a heartbeat
  // does not prove that this worker can claim the pending lane.
	function renderFarmActiveBanner(available, depth, control, workers) {
    const banner = $('#farm-active-banner');
    const text = $('#farm-active-text');
    const depthEl = $('#farm-active-depth');
    if (!banner) return;
		const workerCount = workers.length;
		const permitBlocked = workers.filter((worker) => worker && worker.state === 'waiting-storage-permit').length;
		const eligibleCount = workers.filter((worker) => worker && !worker.admission_blocked &&
			!['paused', 'draining', 'disabled', 'waiting-storage-permit'].includes(worker.state || 'idle')).length;
		banner.classList.toggle('online', available);
		banner.classList.toggle('offline', !available);
		banner.classList.toggle('paused', !!control.paused);
		banner.classList.toggle('waiting', !control.paused && available && eligibleCount === 0 && permitBlocked > 0);
		if (!control.known) {
			text.textContent = 'Farm control state unknown';
		} else if (control.paused) {
			text.textContent = control.pause_reason
				? 'Safety pause — ' + control.pause_reason
				: 'Queue paused — ' + workerCount + ' node' + (workerCount === 1 ? '' : 's') + ' standing by';
		} else if (available && eligibleCount === 0 && permitBlocked > 0) {
			text.textContent = workerCount + ' farm node' + (workerCount === 1 ? '' : 's') +
				' online — waiting for fresh NAS storage proof';
		} else if (available && eligibleCount === 0) {
			text.textContent = workerCount + ' farm node' + (workerCount === 1 ? '' : 's') +
				' online — paused, draining, or disabled';
		} else if (available) {
			text.textContent = workerCount + ' farm node' + (workerCount === 1 ? '' : 's') + ' online — check job and node state for current work';
    } else {
      text.textContent = 'Farm worker offline — queued jobs are waiting';
    }
    if (depth > 0) {
      depthEl.textContent = depth.toLocaleString() + ' waiting';
      depthEl.hidden = false;
    } else {
      depthEl.hidden = true;
    }
  }

	function renderFarmQueueDepths(depths) {
		const root = $('#farm-queue-depths');
		if (!root) return;
		root.replaceChildren();
		const labels = {
			'derivatives:render': 'Derivatives · render', 'derivatives:cpu': 'Derivatives · CPU',
			'proxy:render': 'Proxy · render', 'proxy:cpu': 'Proxy · CPU',
			'transcript:render': 'Transcript · render', 'transcript:cpu': 'Transcript · CPU',
			catch_all: 'Compatibility lane',
		};
		Object.keys(depths).sort().forEach((key) => {
			const chip = document.createElement('span');
			chip.className = 'farm-queue-lane' + (Number(depths[key] || 0) > 0 ? ' active' : '');
			const name = document.createElement('span');
			name.textContent = labels[key] || key.replace(':', ' · ');
			const count = document.createElement('strong');
			count.textContent = Number(depths[key] || 0).toLocaleString();
			chip.appendChild(name);
			chip.appendChild(count);
			root.appendChild(chip);
		});
	}

  // FARM_JOB_STATUS_LABEL maps a queue status to readable chip copy.
  const FARM_JOB_STATUS_LABEL = {
    queued: 'Queued', running: 'Running', dispatched: 'Dispatched', done: 'Done', partial: 'Partial', failed: 'Failed',
		canceled: 'Canceled', blocked: 'On hold', 'cancel-requested': 'Cancel pending',
  };

  // renderFarmJobsList renders one row per JobStatus, newest first (the backend
  // returns recent-first). Each row: a status chip, the path (basename bold +
  // parent dir muted), the kinds, processed/failed counts when present, and a
  // relative enqueue time. Failed rows surface .error. Everything goes through
  // textContent / DOM nodes — no innerHTML on wire values.
  function renderFarmJobsList(jobs, workersActive) {
    const list = $('#farm-jobs-list');
    if (!list) return;
    list.innerHTML = '';
    if (jobs.length === 0) {
      const li = document.createElement('li');
      li.className = 'farm-jobs-empty';
      li.textContent = 'No jobs queued yet.';
      list.appendChild(li);
		renderFarmJobsPagination(0, 0);
      return;
    }
    // Float the running job(s) to the top so the active sweep is always
    // visible without scrolling. Array.sort is stable (ES2019+), so the
    // backend's recent-first order is preserved within each group.
    // Guard: only treat "running" as top-worthy when a worker is actually
    // alive — a worker that dies mid-job leaves a phantom "running"
    // record for up to the job TTL, and pinning that at the top forever
    // would mislead. When no worker is active, keep the plain order.
    const ordered = workersActive
      ? [...jobs].sort((a, b) => ((a.status === 'running') ? 0 : 1) - ((b.status === 'running') ? 0 : 1))
      : jobs;
	const visible = ordered.slice(0, farmJobsVisibleLimit);
    visible.forEach((j) => {
		const failed = j.failed != null && j.failed !== '' ? Number(j.failed) : null;
		const rawStatus = j.status || 'queued';
		let status = rawStatus === 'done' && failed != null && !Number.isNaN(failed) && failed > 0
			? 'partial'
			: rawStatus;
		if (j.cancel_requested_at && (rawStatus === 'queued' || rawStatus === 'running')) status = 'cancel-requested';
      const li = document.createElement('li');
      li.className = 'farm-job-row';

      // Head: status chip + relative time.
      const head = document.createElement('div');
      head.className = 'farm-job-head';

      const chip = document.createElement('span');
      chip.className = 'farm-job-chip ' + status;
      chip.textContent = FARM_JOB_STATUS_LABEL[status] || status;
      head.appendChild(chip);

      const when = document.createElement('span');
      when.className = 'farm-job-when';
      when.textContent = farmRelativeTime(j.enqueued_at);
      head.appendChild(when);

      li.appendChild(head);

      // Path: basename prominent, parent dir muted.
      const pathEl = document.createElement('div');
      pathEl.className = 'farm-job-path';
      const rawPath = j.path || '';
      const slash = rawPath.lastIndexOf('/');
      const base = slash >= 0 ? rawPath.slice(slash + 1) : rawPath;
      const parent = slash > 0 ? rawPath.slice(0, slash + 1) : (slash === 0 ? '/' : '');
      if (parent) {
        const parentEl = document.createElement('span');
        parentEl.className = 'farm-job-path-parent';
        parentEl.textContent = parent;
        pathEl.appendChild(parentEl);
      }
      const baseEl = document.createElement('span');
      baseEl.className = 'farm-job-path-base';
      baseEl.textContent = base || rawPath;
      pathEl.appendChild(baseEl);
      li.appendChild(pathEl);

      // Meta: kinds + processed/failed counts.
      const meta = document.createElement('div');
      meta.className = 'farm-job-meta';

      const kinds = (j.kinds || '').split(',').map((s) => s.trim()).filter(Boolean);
      if (kinds.length) {
        kinds.forEach((k) => {
          const pill = document.createElement('span');
          pill.className = 'farm-job-kind';
          pill.textContent = k;
          meta.appendChild(pill);
        });
      }

		const processed = j.processed != null && j.processed !== '' ? Number(j.processed) : null;
      if (processed != null && !Number.isNaN(processed) && processed > 0) {
        const p = document.createElement('span');
        p.className = 'farm-job-count';
        p.textContent = processed.toLocaleString() + ' done';
        meta.appendChild(p);
      }
		if (failed != null && !Number.isNaN(failed) && failed > 0) {
        const f = document.createElement('span');
        f.className = 'farm-job-count failed';
        f.textContent = failed.toLocaleString() + ' failed';
			meta.appendChild(f);
		}
		const cpuH264Fallback = kinds.includes('proxy') && j.backend === 'libx264';
		if (cpuH264Fallback) {
			const fallback = document.createElement('span');
			fallback.className = 'farm-job-count fallback';
			fallback.textContent = 'CPU H.264 fallback';
			meta.appendChild(fallback);
			li.classList.add('fallback');
		}
		if (j.parent_id) {
			const parent = document.createElement('span');
			parent.className = 'farm-job-count telemetry';
			parent.textContent = 'split from ' + j.parent_id;
			meta.appendChild(parent);
		}
		if (j.requeue_of) {
			const origin = document.createElement('span');
			origin.className = 'farm-job-count telemetry';
			origin.textContent = 'retry of ' + j.requeue_of;
			meta.appendChild(origin);
		}
		if (j.requeued_as) {
			const retried = document.createElement('span');
			retried.className = 'farm-job-count telemetry';
			retried.textContent = 'requeued as ' + j.requeued_as;
			meta.appendChild(retried);
		}
		for (const [label, value] of [['backend', j.backend], ['target', j.target_worker], ['running on', j.worker]]) {
			if (!value || (label === 'target' && value === j.worker)) continue;
			const detail = document.createElement('span');
			detail.className = 'farm-job-count telemetry';
			detail.textContent = label + ' ' + value;
			meta.appendChild(detail);
		}
		if (Number(j.attempts || 0) > 0) {
			const retry = document.createElement('span');
			retry.className = 'farm-job-count failed';
			retry.textContent = 'attempt ' + (Number(j.attempts) + 1);
			meta.appendChild(retry);
		}
		if (Number(j.hardware_failures || 0) > 0) {
			const failures = document.createElement('span');
			failures.className = 'farm-job-count failed';
			failures.textContent = 'GPU failures ' + Number(j.hardware_failures);
			meta.appendChild(failures);
		}

      if (meta.childNodes.length) li.appendChild(meta);

      // Surface fallback/recovery notes even when the eventual job succeeded.
      // A successful CPU fallback must never look like a clean GPU completion.
      if (j.error) {
        const errEl = document.createElement('p');
		errEl.className = status === 'failed' ? 'farm-job-error' : 'farm-job-notice';
		errEl.textContent = status === 'blocked' ? ('Job note: ' + j.error)
          : status === 'failed' ? j.error : ('Recovery note: ' + j.error);
        li.appendChild(errEl);
      }

		const action = document.createElement('div');
		action.className = 'farm-job-actions';
		const actionStatus = document.createElement('span');
		actionStatus.className = 'farm-job-action-status';
		actionStatus.setAttribute('role', 'status');
		const busy = farmJobControlInFlight.has(j.id);
		if ((rawStatus === 'queued' || rawStatus === 'running') && !j.cancel_requested_at) {
			const cancel = document.createElement('button');
			cancel.type = 'button';
			cancel.className = 'btn btn-sm';
			cancel.textContent = 'Cancel job';
			cancel.disabled = busy;
			cancel.addEventListener('click', () => controlFarmJob(j.id, 'cancel', actionStatus, cancel));
			action.appendChild(cancel);
		} else if (rawStatus === 'failed' && !j.requeued_as) {
			const requeue = document.createElement('button');
			requeue.type = 'button';
			requeue.className = 'btn btn-sm';
			requeue.textContent = 'Requeue failed job';
			requeue.disabled = busy;
			requeue.title = 'Creates one new job from the exact failed payload; the original remains terminal.';
			requeue.addEventListener('click', () => controlFarmJob(j.id, 'requeue', actionStatus, requeue));
			action.appendChild(requeue);
		}
		if (action.childNodes.length) {
			action.appendChild(actionStatus);
			li.appendChild(action);
		}

      list.appendChild(li);
    });
	renderFarmJobsPagination(ordered.length, visible.length);
  }

	function renderFarmJobsPagination(total, shown) {
		const summary = $('#farm-jobs-summary');
		const more = $('#farm-jobs-more');
		const collapse = $('#farm-jobs-collapse');
		if (summary) summary.textContent = total === 0 ? '' : ('Showing ' + shown + ' of ' + total);
		if (more) {
			const remaining = Math.max(0, total - shown);
			more.hidden = remaining === 0;
			more.textContent = remaining > 0
				? ('Show ' + Math.min(FARM_JOBS_PAGE_SIZE, remaining) + ' older')
				: 'Show older';
		}
		if (collapse) collapse.hidden = shown <= FARM_JOBS_PAGE_SIZE;
	}

	async function controlFarmJob(id, action, status, button) {
		const prompt = action === 'cancel'
			? `Cancel job ${id}? The worker will stop cooperatively and preserve completed outputs.`
			: `Requeue failed job ${id} from its exact durable payload?`;
		if (!confirm(prompt)) return;
		farmJobControlInFlight.add(id);
		button.disabled = true;
		status.classList.remove('ok', 'error');
		status.textContent = action === 'cancel' ? 'Requesting cooperative cancel…' : 'Creating exact retry…';
		try {
			const result = await api('POST', '/api/farm/job/' + encodeURIComponent(id) + '/' + action);
			status.classList.add('ok');
			status.textContent = action === 'cancel'
				? 'Cancellation requested; waiting for terminal acknowledgment.'
				: ('Queued as ' + result.id + (result.created === false ? ' (already created)' : ''));
			await loadFarmJobs();
		} catch (error) {
			status.classList.add('error');
			status.textContent = error && error.message ? error.message : String(error);
		} finally {
			farmJobControlInFlight.delete(id);
			button.disabled = false;
		}
	}

  // farmRelativeTime renders an RFC3339 timestamp as a calm "just now / 5 min
  // ago / 2 hr ago / 3 days ago" label. Unparseable / missing → ''.
  function farmRelativeTime(ts) {
    if (!ts) return '';
    const then = Date.parse(ts);
    if (Number.isNaN(then)) return '';
    let sec = Math.round((Date.now() - then) / 1000);
    if (sec < 0) sec = 0;
    if (sec < 10) return 'just now';
    if (sec < 60) return sec + 's ago';
    const min = Math.floor(sec / 60);
    if (min < 60) return min + ' min ago';
    const hr = Math.floor(min / 60);
    if (hr < 24) return hr + ' hr ago';
    const days = Math.floor(hr / 24);
    return days + ' day' + (days === 1 ? '' : 's') + ' ago';
  }

  // FARM_PROVENANCE maps each derivative kind to the real process that produces
  // it. Static knowledge (the farm always uses these tools); the proxy + ai rows
  // show server-local governor values with explicit fallback scope. Live routing
  // is authoritative in Active Nodes and Recent Jobs, not this rollup.
  const FARM_PROVENANCE = [
    { kind: 'tech',      label: 'Tech metadata', tool: 'ffprobe',
      desc: 'Reads codec, resolution, duration and bitrate. Read-only — never touches the file.' },
    { kind: 'poster',    label: 'Poster frame',  tool: 'ffmpeg',
      desc: 'Grabs one representative frame as a 320px JPEG thumbnail.' },
    { kind: 'filmstrip', label: 'Filmstrip',     tool: 'ffmpeg',
      desc: 'Renders a sprite sheet of evenly-spaced frames for hover-scrubbing.' },
    { kind: 'waveform',  label: 'Waveform',      tool: 'ffmpeg + audiowaveform',
      desc: 'Decodes the audio and emits a compact JSON waveform for the timeline.' },
    { kind: 'proxy',     label: 'Proxy',         tool: 'ffmpeg (HEVC-first hardware)',
      desc: 'Transcodes on a verified accelerator, with an explicit CPU H.264 outage fallback.' },
    { kind: 'ai',        label: 'AI transcript', tool: 'whisper.cpp',
      desc: 'Transcribes spoken audio to searchable, time-coded text.' },
  ];

  // GOVERNOR_FIELDS describes the read-only knob inspector. Each entry pulls one
  // field off status.governor, formats it for humans, and carries a plain-English
  // tooltip. format() returns '' to mean "unknown/unset" → that row is skipped.
  const GOVERNOR_FIELDS = [
    { key: 'mode',          label: 'Mode',
      tip: 'Which passes the farm runs: all derivatives, just proxies, or just transcripts.',
      format: (g) => g.mode || '' },
    { key: 'workers',       label: 'Workers',
      tip: 'How many files the farm processes in parallel for the main passes.',
      format: (g) => g.workers ? String(g.workers) : '' },
    { key: 'proxy_workers', label: 'Proxy lane',
      tip: 'A separate, smaller worker pool just for the heavy proxy transcodes so they do not starve the rest.',
      format: (g) => g.proxy_workers ? String(g.proxy_workers) + ' worker(s)' : '' },
    { key: 'vcodec',        label: 'Video codec',
      tip: 'The video encoder used for proxy files (e.g. libx264 = H.264).',
      format: (g) => g.vcodec || '' },
    { key: 'crf',           label: 'Quality (CRF)',
      tip: 'Constant Rate Factor for proxies: lower = higher quality and bigger files. ~18-24 is typical.',
      format: (g) => (g.crf != null && g.crf !== 0) ? String(g.crf) : '' },
    { key: 'preset',        label: 'Encode preset',
      tip: 'ffmpeg speed/efficiency trade-off (slower presets = smaller files for the same quality).',
      format: (g) => g.preset || '' },
    { key: 'model',         label: 'Whisper model',
      tip: 'The whisper.cpp speech model used for AI transcripts. Bigger = more accurate and slower.',
      format: (g) => g.model || '' },
    { key: 'nice',          label: 'CPU priority (nice)',
      tip: 'How politely the farm shares CPU. Higher nice = lower priority, so interactive work stays snappy.',
      format: (g) => (g.nice != null && g.nice !== 0) ? String(g.nice) : '' },
    { key: 'ionice',        label: 'Disk priority (ionice)',
      tip: 'How politely the farm shares disk I/O. Higher = yields to foreground reads/writes first.',
      format: (g) => (g.ionice != null && g.ionice !== 0) ? String(g.ionice) : '' },
    { key: 'interval_sec',  label: 'Sweep interval',
      tip: 'How often the farm wakes up to look for new files to process.',
      format: (g) => g.interval_sec ? formatInterval(g.interval_sec) : '' },
  ];

  // formatInterval renders a seconds count as a friendly cadence label.
  function formatInterval(sec) {
    if (!sec || sec < 0) return '';
    if (sec % 3600 === 0) { const h = sec / 3600; return 'every ' + h + ' hour' + (h === 1 ? '' : 's'); }
    if (sec % 60 === 0)   { const m = sec / 60;   return 'every ' + m + ' min'; }
    return 'every ' + sec + 's';
  }

  // KIND_PLURALS gives a human noun for each derivative kind in coverage copy
  // ("142 of 150 proxies ready"). Unknown kinds fall back to "<kind> derivatives".
  const KIND_PLURALS = {
    tech: 'tech reads', poster: 'posters', filmstrip: 'filmstrips',
    waveform: 'waveforms', proxy: 'proxies', ai: 'transcripts',
  };
  function kindNoun(kind) {
    return KIND_PLURALS[kind] || (kind + ' derivatives');
  }

  async function loadFarm() {
    let res;
    try { res = await api('GET', '/api/farm'); } catch (e) { return; }
    const empty = $('#farm-empty');
    const content = $('#farm-content');
    if (!res || !res.available) {
      empty.textContent = (res && res.reason) || 'Farm status unavailable.';
      empty.hidden = false;
      content.hidden = true;
      return;
    }
    empty.hidden = true;
    content.hidden = false;
    const s = res.status || {};
    const idx = s.index || {};
    const sweep = s.last_sweep || {};
    const governor = s.governor || null;
    const inProgress = s.in_progress || null;
    const staleProgress = res.stale_progress || null;
    const economics = s.proxy_economics || null;

    // P2: when a sweep is live, the banner takes over and we hide the
    // resting last-sweep sentence; otherwise the sentence tells the story.
    renderFarmLive(inProgress);
    const sentenceEl = $('#farm-sweep-sentence');
    if (inProgress) {
      sentenceEl.hidden = true;
    } else if (staleProgress && staleProgress.progress) {
      sentenceEl.hidden = false;
      renderFarmInterruptedSentence(staleProgress);
    } else {
      sentenceEl.hidden = false;
      renderFarmSweepSentence(sweep);
    }
    renderFarmCoverage(idx);
    renderFarmProvenance(governor);
    renderFarmGovernor(governor);
    renderFarmEconomics(economics);

    if (s.written_at) {
      $('#farm-updated').textContent = '· updated ' + new Date(s.written_at * 1000).toLocaleTimeString();
    }
  }

  // ---- P2: live sweep banner ----
  // renderFarmLive shows/hides the prominent "Sweep running" banner from
  // status.in_progress. When absent, the banner hides and the resting
  // last-sweep sentence (handled in loadFarm) takes over. The ETA is computed
  // entirely client-side from started_at/done/total so it ticks forward with
  // every 10s poll without the backend having to estimate.
  function renderFarmLive(ip) {
    const box = $('#farm-live');
    if (!ip) { box.hidden = true; return; }
    box.hidden = false;

    const total = ip.total != null ? ip.total : 0;
    const done = ip.done != null ? ip.done : 0;
    const failed = ip.failed != null ? ip.failed : 0;
    const pass = farmModePhrase(ip.pass);

    // Headline: "Sweep running — proxy pass, 7 of 14 files".
    $('#farm-live-headline').textContent =
      'Sweep running — ' + pass + ', ' +
      done.toLocaleString() + ' of ' + total.toLocaleString() +
      ' file' + (total === 1 ? '' : 's');

    // Progress bar: done/total, clamped to [0,100]. With total==0 we show a
    // 0% bar rather than dividing by zero.
    const pct = total > 0 ? Math.min(100, Math.max(0, Math.round((done / total) * 100))) : 0;
    $('#farm-live-fill').style.width = pct + '%';

    // ETA: elapsed = now - started_at; rate = elapsed/done; eta = rate*(total-done).
    // "estimating…" until at least one file is done (no rate yet).
    const etaEl = $('#farm-live-eta');
    const remaining = Math.max(0, total - done);
    if (done <= 0 || remaining === 0 || !ip.started_at) {
      etaEl.textContent = remaining === 0 && total > 0 ? 'finishing…' : 'estimating…';
    } else {
      const nowSec = Date.now() / 1000;
      const elapsed = Math.max(0, nowSec - ip.started_at);
      const etaSec = Math.round((elapsed / done) * remaining);
      etaEl.textContent = '~' + formatEta(etaSec) + ' left';
    }

    // Sub-line: percent + any failures so far.
    let sub = pct + '% complete';
    if (failed > 0) {
      sub += ' · ' + failed.toLocaleString() + ' failed so far';
    }
    $('#farm-live-sub').textContent = sub;
  }

  // formatEta renders a seconds count as a friendly "left" label: "~45s",
  // "~3 min", "~1 hr 5 min". Distinct from formatDuration (which the jobs
  // pane uses) because this rounds to coarse, reassuring units for a human
  // watching a long sweep — not exact ms-derived precision.
  function formatEta(sec) {
    if (!sec || sec < 0) return '0s';
    if (sec < 60) return sec + 's';
    const totalMin = Math.round(sec / 60);
    if (totalMin < 60) return totalMin + ' min';
    const h = Math.floor(totalMin / 60);
    const m = totalMin % 60;
    return h + ' hr' + (m > 0 ? ' ' + m + ' min' : '');
  }

  // ---- P3: proxy economics ----
  // renderFarmEconomics renders the savings headline + bloat radar from
  // status.proxy_economics. Hidden when absent or measured==0. Every value is
  // placed via textContent / DOM nodes so an untrusted clip name can't inject
  // markup.
  function renderFarmEconomics(econ) {
    const card = $('#farm-economics');
    if (!econ || !(econ.measured > 0)) {
      card.hidden = true;
      return;
    }
    card.hidden = false;

    const srcBytes = econ.total_source_bytes != null ? econ.total_source_bytes : 0;
    const proxyBytes = econ.total_proxy_bytes != null ? econ.total_proxy_bytes : 0;
    const saved = Math.max(0, srcBytes - proxyBytes);
    const avgPct = econ.avg_saving_pct != null ? econ.avg_saving_pct : 0;
    const measured = econ.measured;

    // Headline: "Proxies are 69% smaller than the originals on average —
    // saved 524 MB across 13 proxies."
    $('#farm-economics-headline').textContent =
      'Proxies are ' + avgPct + '% smaller than the originals on average — saved ' +
      formatBytesHuman(saved) + ' across ' + measured.toLocaleString() +
      ' prox' + (measured === 1 ? 'y' : 'ies') + '.';

    const wrap = $('#farm-economics-bloat-wrap');
    const list = $('#farm-economics-bloat');
    list.innerHTML = '';
    const bloat = Array.isArray(econ.bloat) ? econ.bloat : [];
    if (bloat.length === 0) {
      wrap.hidden = true;
      return;
    }
    wrap.hidden = false;
    bloat.forEach((b) => {
      const li = document.createElement('li');
      li.className = 'farm-econ-bloat-row';

      const name = document.createElement('span');
      name.className = 'farm-econ-bloat-name';
      name.textContent = b.name || ('inode ' + (b.inode != null ? b.inode : '?'));
      li.appendChild(name);

      // "proxy is 94% of the original (only 6% saved)".
      const saving = b.saving_pct != null ? b.saving_pct : 0;
      const ofOriginal = Math.max(0, 100 - saving);
      const note = document.createElement('span');
      note.className = 'farm-econ-bloat-note';
      note.textContent = 'proxy is ' + ofOriginal + '% of the original (only ' +
        saving + '% saved)';
      li.appendChild(note);

      list.appendChild(li);
    });
  }

  // formatBytesHuman is the KB/MB/GB human-bytes formatter for the economics
  // copy. Mirrors formatBytes() but kept local to the farm pane so the P3
  // wording ("saved 524 MB") reads naturally regardless of the migrator's
  // formatting choices.
  function formatBytesHuman(b) {
    if (!b || b < 0) return '0 B';
    const u = ['B', 'KB', 'MB', 'GB', 'TB', 'PB'];
    let i = 0;
    let n = b;
    while (n >= 1024 && i < u.length - 1) { n /= 1024; i++; }
    return n.toFixed(i ? (n < 10 ? 1 : 0) : 0) + ' ' + u[i];
  }

  // renderFarmSweepSentence turns the raw SweepInfo into one plain-English line:
  //   "Last sweep: all passes on <target>, 13 of 14 files in 14m, 1 failed."
  // Degrades gracefully when no sweep has produced a target yet.
  function renderFarmSweepSentence(sweep) {
    const el = $('#farm-sweep-sentence');
    if (!sweep || (!sweep.mode && !sweep.target && !sweep.processed && !sweep.failed)) {
      el.textContent = 'No sweep has run yet — the farm will report here after its first pass.';
      return;
    }
    const processed = sweep.processed != null ? sweep.processed : 0;
    const failed = sweep.failed != null ? sweep.failed : 0;
    const attempted = processed + failed;
    const succeeded = processed; // "processed" = files successfully produced this sweep
    const passes = farmModePhrase(sweep.mode);

    let txt = 'Last sweep: ' + passes;
    if (sweep.target) txt += ' on ' + sweep.target;
    txt += ', ' + succeeded.toLocaleString() + ' of ' + attempted.toLocaleString() +
           ' file' + (attempted === 1 ? '' : 's');
    if (sweep.duration_ms != null && sweep.duration_ms > 0) {
      txt += ' in ' + formatDuration(sweep.duration_ms);
    }
    if (failed > 0) {
      txt += ', ' + failed.toLocaleString() + ' failed';
    }
    txt += '.';
    el.textContent = txt;
  }

  // A worker can be terminated before its final idle-status write. The API
  // removes that stale record from status.in_progress and supplies it here so
  // we can report the interrupted work without ever calling it "running".
  function renderFarmInterruptedSentence(stale) {
    const el = $('#farm-sweep-sentence');
    const ip = (stale && stale.progress) || {};
    const done = ip.done != null ? ip.done : 0;
    const total = ip.total != null ? ip.total : 0;
    let txt = 'Previous ' + farmModePhrase(ip.pass) + ' stopped reporting at ' +
      done.toLocaleString() + ' of ' + total.toLocaleString() + ' files';
    if (stale.age_seconds > 0) txt += ' (' + formatEta(stale.age_seconds) + ' ago)';
    txt += '. It is not reported as running; review Recent jobs before retrying.';
    el.textContent = txt;
  }

  // farmModePhrase maps the farm's mode string to readable copy. The producer
  // emits "derivatives" | "transcript(AI)" | "proxy" (see cmd/jmfarm); anything
  // else passes through verbatim so a new mode still reads sensibly.
  function farmModePhrase(mode) {
    switch (mode) {
      case 'all':            return 'all passes';
      case 'derivatives':    return 'the derivative passes';
      case 'transcript(AI)': return 'AI transcript pass';
      case 'proxy':          return 'proxy pass';
      case '':
      case undefined:
      case null:             return 'a sweep';
      default:               return mode + ' pass';
    }
  }

  // renderFarmCoverage renders one health line + micro progress bar per kind,
  // derived from index.by_kind ({ready, failed}) against total_assets:
  //   "142 of 150 proxies ready — 8 to do"
  function renderFarmCoverage(idx) {
    const total = idx.total_assets != null ? idx.total_assets : 0;
    $('#farm-assets').textContent = total.toLocaleString() + ' asset' + (total === 1 ? '' : 's');

    const list = $('#farm-coverage-list');
    list.innerHTML = '';
    const byKind = idx.by_kind || {};
    const kinds = Object.keys(byKind).sort();
    if (kinds.length === 0) {
      const li = document.createElement('li');
      li.className = 'farm-coverage-empty';
      li.textContent = 'No derivatives generated yet — the farm has nothing to show for these assets so far.';
      list.appendChild(li);
      return;
    }
    kinds.forEach((kind) => {
      const ks = byKind[kind] || {};
      const ready = ks.ready != null ? ks.ready : 0;
      const failed = ks.failed != null ? ks.failed : 0;
      // Denominator: prefer total_assets; if it's missing or smaller than what
      // we've already produced (stale rollup), fall back to ready+failed so the
      // bar never overflows or reads as >100%.
      let denom = total;
      if (denom < ready + failed) denom = ready + failed;
      const remaining = Math.max(0, denom - ready - failed);
      const pct = denom > 0 ? Math.round((ready / denom) * 100) : 0;

      const li = document.createElement('li');
      li.className = 'farm-coverage-row';

      const head = document.createElement('div');
      head.className = 'farm-coverage-head';

      const label = document.createElement('span');
      label.className = 'farm-coverage-label';
      // Sentence: "142 of 150 proxies ready — 8 to do".
      let sentence = ready.toLocaleString() + ' of ' + denom.toLocaleString() + ' ' +
                     kindNoun(kind) + ' ready';
      if (remaining > 0) sentence += ' — ' + remaining.toLocaleString() + ' to do';
      label.textContent = sentence;
      head.appendChild(label);

      const pctEl = document.createElement('span');
      pctEl.className = 'farm-coverage-pct';
      pctEl.textContent = pct + '%';
      head.appendChild(pctEl);

      li.appendChild(head);

      const bar = document.createElement('div');
      bar.className = 'farm-coverage-bar';
      const fill = document.createElement('div');
      fill.className = 'farm-coverage-fill';
      if (failed > 0 && ready === 0) fill.classList.add('failed');
      fill.style.width = pct + '%';
      bar.appendChild(fill);
      li.appendChild(bar);

      if (failed > 0) {
        const fnote = document.createElement('div');
        fnote.className = 'farm-coverage-failed';
        fnote.textContent = failed.toLocaleString() + ' failed and will be retried next sweep';
        li.appendChild(fnote);
      }

      list.appendChild(li);
    });
  }

  // renderFarmProvenance fills the static process-provenance table, splicing in
  // live governor values for the proxy (crf/preset/vcodec) and ai (model) rows.
  function renderFarmProvenance(governor) {
    const tb = $('#farm-provenance');
    tb.innerHTML = '';
    FARM_PROVENANCE.forEach((row) => {
      const tr = document.createElement('tr');

      const kindTd = document.createElement('td');
      kindTd.className = 'farm-prov-kind';
      kindTd.textContent = row.label;
      tr.appendChild(kindTd);

      const toolTd = document.createElement('td');
      toolTd.className = 'farm-prov-tool';
      toolTd.textContent = farmToolLabel(row, governor);
      tr.appendChild(toolTd);

      const descTd = document.createElement('td');
      descTd.className = 'farm-prov-desc';
      descTd.textContent = row.desc;
      tr.appendChild(descTd);

      tb.appendChild(tr);
    });
  }

  // farmToolLabel returns the tool-column text, enriched with server-local
  // governor settings for proxy/ai when the rollup reports them. The scope is
  // visible so libx264 here cannot be mistaken for the scheduler's farm-wide
  // route while a HEVC render node is online.
  function farmToolLabel(row, governor) {
    if (!governor) return row.tool;
    if (row.kind === 'proxy') {
      const codec = governor.vcodec || 'libx264';
      const bits = [];
      if (governor.crf != null && governor.crf !== 0) bits.push('CRF ' + governor.crf);
      if (governor.preset) bits.push(governor.preset);
      let t = 'ffmpeg (server fallback: ' + codec + ')';
      if (bits.length) t += ' · ' + bits.join(', ');
      return t;
    }
    if (row.kind === 'ai' && governor.model) {
      return 'whisper.cpp · server-local ' + governor.model;
    }
    return row.tool;
  }

  // renderFarmGovernor renders the read-only knob inspector from status.governor.
  // Degrades to "settings not yet reported" when the governor object is absent
  // (older farm builds that predate the governor field in farm-status.json).
  function renderFarmGovernor(governor) {
    const dl = $('#farm-governor');
    const emptyHint = $('#farm-governor-empty');
    dl.innerHTML = '';
    if (!governor) {
      dl.hidden = true;
      emptyHint.hidden = false;
      return;
    }
    let shown = 0;
    GOVERNOR_FIELDS.forEach((f) => {
      const val = f.format(governor);
      if (val === null || val === undefined || val === '') return;
      shown++;
      const dt = document.createElement('dt');
      dt.className = 'farm-governor-key';
      dt.textContent = f.label;
      dt.title = f.tip; // plain-English tooltip
      const dd = document.createElement('dd');
      dd.className = 'farm-governor-val';
      dd.textContent = val;
      dl.appendChild(dt);
      dl.appendChild(dd);
    });
    // A present-but-all-zero governor reads as "no usable settings" → same hint.
    if (shown === 0) {
      dl.hidden = true;
      emptyHint.hidden = false;
      return;
    }
    dl.hidden = false;
    emptyHint.hidden = true;
  }

  async function pollOverview() {
    if (overviewState.inFlight) return; // skip overlap; next tick re-tries
    overviewState.inFlight = true;
    try {
      // T1.3 home polish: one-screen health summary. The overview snapshot
      // (volume/redis/minio/jobs) is joined with the farm rollup, farm
      // worker presence, and Link status — all pre-existing endpoints.
      // Promise.allSettled so a single unreachable backend degrades only
      // its own card instead of blanking the dashboard.
      const [ov, farm, farmJobs, link] = await Promise.allSettled([
        api('GET', '/api/overview'),
        api('GET', '/api/farm'),
        api('GET', '/api/farm/jobs'),
        api('GET', '/api/net/link'),
      ]);
      if (ov.status === 'fulfilled') {
        renderOverview(ov.value);
      } else {
        // Transport-layer failure on the snapshot itself (network blip,
        // auth prompt cancellation). Non-blocking header hint; previously
        // rendered cards stay as-is.
        const upd = document.getElementById('overview-updated');
        if (upd) upd.textContent = 'last poll failed: ' + ((ov.reason && ov.reason.message) || ov.reason);
      }
      renderOverviewFarm(farm, farmJobs);
      renderOverviewLink(link);
      renderOverviewErrors(ov.status === 'fulfilled' ? ov.value : null);
    } finally {
      overviewState.inFlight = false;
    }
  }

  // overviewCardEl + setOverviewCardError are T1.3 helpers for the new
  // Farm/Link/Errors cards. They reuse the same DOM contract as
  // renderOverviewCard (header pill + .overview-error <p>) so no new CSS.
  function overviewCardEl(name) {
    return document.querySelector(`.overview-card[data-card="${name}"]`);
  }

  function setOverviewCardError(card, msg) {
    const errEl = card.querySelector('.overview-error');
    const stateEl = card.querySelector('.overview-card-state');
    if (!errEl || !stateEl) return;
    if (msg) {
      errEl.textContent = msg;
      errEl.hidden = false;
      stateEl.textContent = 'error';
      stateEl.className = 'overview-card-state error';
    } else {
      errEl.hidden = true;
      errEl.textContent = '';
    }
  }

  // renderOverviewFarm fills the Farm health card from two settled fetches:
  // /api/farm (sweep progress) and /api/farm/jobs (worker presence + depth).
  // A rejected /api/farm/jobs marks the whole card errored — worker presence
  // is the load-bearing signal; sweep text degrades independently.
  function renderOverviewFarm(farmSettled, jobsSettled) {
    const card = overviewCardEl('farm');
    if (!card) return;
    let workers = null;
    let depth = null;
    let paused = false;
    let errMsg = '';
    if (jobsSettled.status === 'fulfilled' && jobsSettled.value) {
      workers = Array.isArray(jobsSettled.value.workers) ? jobsSettled.value.workers.length : 0;
      depth = jobsSettled.value.queue_depth != null ? jobsSettled.value.queue_depth : 0;
      paused = !!(jobsSettled.value.control && jobsSettled.value.control.paused);
    } else {
      errMsg = jobsSettled.status === 'rejected'
        ? String((jobsSettled.reason && jobsSettled.reason.message) || jobsSettled.reason)
        : 'unreachable';
    }
    let sweepTxt = '—';
    if (farmSettled.status === 'fulfilled' && farmSettled.value && farmSettled.value.available) {
      const s = farmSettled.value.status || {};
      const ip = s.in_progress;
      const stale = farmSettled.value.stale_progress;
      if (paused) {
        sweepTxt = 'paused';
      } else if (ip) {
        sweepTxt = 'running — ' + (ip.done || 0).toLocaleString() + ' of ' + (ip.total || 0).toLocaleString();
      } else if (stale && stale.progress) {
        sweepTxt = 'interrupted — ' + (stale.progress.done || 0).toLocaleString() + ' of ' +
          (stale.progress.total || 0).toLocaleString();
      } else {
        const sw = s.last_sweep;
        if (sw && (sw.mode || sw.target || sw.processed != null)) {
          sweepTxt = 'done — ' + (sw.processed || 0).toLocaleString() + ' ok' +
            ((sw.failed || 0) ? ', ' + sw.failed.toLocaleString() + ' failed' : '');
        } else {
          sweepTxt = 'none yet';
        }
      }
    } else if (farmSettled.status === 'rejected') {
      sweepTxt = 'unavailable';
    } else {
      sweepTxt = 'not configured';
    }
    setField(card, 'workers', workers == null ? '—' : workers.toLocaleString());
    setField(card, 'queue', depth == null ? '—' : depth.toLocaleString());
    setField(card, 'sweep', sweepTxt);
    setOverviewCardError(card, errMsg);
    if (!errMsg) {
      const stateEl = card.querySelector('.overview-card-state');
      const ok = (workers || 0) > 0;
      stateEl.textContent = paused ? 'paused' : (ok ? 'ok' : 'down');
      stateEl.className = (!paused && ok) ? 'overview-card-state ok' : 'overview-card-state warn';
    }
  }

  // renderOverviewLink fills the Link health card from GET /api/net/link.
  function renderOverviewLink(linkSettled) {
    const card = overviewCardEl('link');
    if (!card) return;
    if (linkSettled.status !== 'fulfilled') {
      const reason = linkSettled.reason;
      setField(card, 'status', '—');
      setField(card, 'server', '—');
      setOverviewCardError(card, String((reason && reason.message) || reason));
      return;
    }
    const st = linkSettled.value || {};
    setOverviewCardError(card, st.error || '');
    const stateEl = card.querySelector('.overview-card-state');
    if (st.data_plane_ready && st.remote_ready) {
      setField(card, 'status', 'ready');
      setField(card, 'server', st.server_url || '—');
      stateEl.textContent = 'ok';
      stateEl.className = 'overview-card-state ok';
    } else if (st.enabled) {
      setField(card, 'status', 'degraded');
      setField(card, 'server', st.server_url || '—');
      stateEl.textContent = 'check';
      stateEl.className = 'overview-card-state warn';
    } else {
      setField(card, 'status', 'not configured');
      setField(card, 'server', '—');
      stateEl.textContent = 'down';
      stateEl.className = 'overview-card-state warn';
    }
  }

  // renderOverviewErrors rolls every problem visible in one overview
  // snapshot into a single list: per-backend probe errors first, then
  // failed jobs. Derived entirely client-side from /api/overview — no
  // extra endpoint.
  function renderOverviewErrors(snap) {
    const card = overviewCardEl('errors');
    if (!card) return;
    const list = card.querySelector('[data-field="items"]');
    const stateEl = card.querySelector('.overview-card-state');
    list.innerHTML = '';
    if (!snap) {
      setOverviewCardError(card, 'snapshot unavailable');
      return;
    }
    setOverviewCardError(card, '');
    const problems = [];
    if (snap.volume && snap.volume.error) problems.push('volume: ' + snap.volume.error);
    if (snap.redis && snap.redis.error) problems.push('redis: ' + snap.redis.error);
    if (snap.minio && snap.minio.error) problems.push('minio: ' + snap.minio.error);
    const jobItems = (snap.jobs && snap.jobs.items) || [];
    if (snap.jobs && snap.jobs.error) {
      problems.push('jobs: ' + snap.jobs.error);
    } else {
      for (const j of jobItems) {
        if (j.state === 'error') problems.push('job ' + j.id + ' failed — ' + j.source + ' → ' + j.destination);
      }
    }
    if (!problems.length) {
      const li = document.createElement('li');
      li.innerHTML = '<span class="ov-paths">none in the last ' + jobItems.length + ' jobs</span>';
      list.appendChild(li);
      stateEl.textContent = 'clear';
      stateEl.className = 'overview-card-state ok';
      return;
    }
    for (const p of problems) {
      const li = document.createElement('li');
      li.textContent = p;
      list.appendChild(li);
    }
    stateEl.textContent = problems.length + (problems.length === 1 ? ' issue' : ' issues');
    stateEl.className = 'overview-card-state error';
  }

  function renderOverview(snap) {
    const upd = document.getElementById('overview-updated');
    if (upd && snap && snap.collected_at) {
      const d = new Date(snap.collected_at);
      const hh = String(d.getHours()).padStart(2, '0');
      const mm = String(d.getMinutes()).padStart(2, '0');
      const ss = String(d.getSeconds()).padStart(2, '0');
      upd.textContent = `last updated ${hh}:${mm}:${ss}`;
    }
    renderOverviewCard('volume', snap.volume, (card, v) => {
      setField(card, 'name', v.name || '(unset)');
      // T1.3: closest existing signal for "volume up" is the `juicefs
      // status` probe — a successful probe means the metadata engine
      // answered. There is no dedicated FUSE-mount-state endpoint.
      setField(card, 'status', v.error ? 'unreachable' : 'healthy');
      setField(card, 'used', formatBytes(v.used_bytes || 0));
      setField(card, 'files', (v.files || 0).toLocaleString());
    });
    renderOverviewCard('redis', snap.redis, (card, v) => {
      setField(card, 'latency', v.latency_ms != null ? v.latency_ms + ' ms' : '—');
      setField(card, 'version', v.version || '—');
      setField(card, 'memory', v.used_memory_mb ? v.used_memory_mb + ' MB' : '—');
      setField(card, 'uptime', v.uptime_sec ? formatDuration(v.uptime_sec * 1000) : '—');
    });
    renderOverviewCard('minio', snap.minio, (card, v) => {
      setField(card, 'endpoint', v.endpoint || '—');
      setField(card, 'latency', v.latency_ms != null ? v.latency_ms + ' ms' : '—');
    });
    renderOverviewJobs(snap.jobs);
    renderOverviewSafety(snap.safety);
  }

  // renderOverviewSafety fills the Data safety card from snap.safety: the
  // newest metadata backup's age and state, whether old versions of blocks are
  // kept, trash retention, proxy mode, and one line
  // per warning. The pill is "ok" with no warnings, "check" with warn/info
  // lines, and "error" when any line is critical.
  function renderOverviewSafety(sf) {
    const card = overviewCardEl('safety');
    if (!card || !sf) return;
    const mb = sf.meta_backup || {};
    let mbTxt = 'unknown';
    if (mb.status === 'none') {
      mbTxt = 'none found';
    } else if (mb.last_backup_at) {
      // checking: a new dump is being read; suspect and bad: see the warnings.
      const note = { stale: 'STALE', checking: 'being checked', suspect: 'LOOK AT THE WARNING', bad: 'CANNOT BE USED' }[mb.status];
      mbTxt = ((mb.age_seconds || 0) < 1 ? 'just now' : formatDuration(mb.age_seconds * 1000) + ' ago') +
        ' (' + new Date(mb.last_backup_at).toLocaleString() + ')' +
        (note ? ' — ' + note : '');
    }
    setField(card, 'meta_backup', mbTxt);
    setField(card, 'block_versions', sf.block_versions === 'on' ? 'kept'
      : (sf.block_versions === 'off' ? 'NOT KEPT' : 'unknown'));
    setField(card, 'block_look', blockLookText(sf.block_look));
    setField(card, 'trash', sf.trash_days == null ? 'unknown'
      : (sf.trash_days === 0 ? 'OFF (deleted files cannot be recovered)' : sf.trash_days + ' days'));
    setField(card, 'history', historyText(sf.history));
    setField(card, 'proxy_mode', sf.proxy_mode
      ? sf.proxy_mode
      : (sf.proxy_mode_source === 'proxy-start' ? 'not set (runs its start mode)' : 'unknown'));
    const list = card.querySelector('[data-field="warnings"]');
    list.innerHTML = '';
    const warns = sf.warnings || [];
    for (const w of warns) {
      const li = document.createElement('li');
      li.textContent = (w.level === 'critical' ? 'CRITICAL: ' : w.level === 'warn' ? 'Warning: ' : '') + w.message;
      if ((w.items || []).length) {
        const names = document.createElement('ul');
        for (const item of w.items) {
          const name = document.createElement('li');
          name.textContent = item;
          names.appendChild(name);
        }
        li.appendChild(names);
      }
      if (w.link) {
        const a = document.createElement('a');
        a.href = w.link;
        a.target = '_blank';
        a.rel = 'noopener noreferrer';
        a.textContent = w.link_text || w.link;
        li.appendChild(a);
      }
      list.appendChild(li);
    }
    setOverviewCardError(card, '');
    const stateEl = card.querySelector('.overview-card-state');
    if (warns.some(w => w.level === 'critical')) {
      stateEl.textContent = 'critical';
      stateEl.className = 'overview-card-state error';
    } else if (warns.length) {
      stateEl.textContent = warns.length + (warns.length === 1 ? ' warning' : ' warnings');
      stateEl.className = 'overview-card-state warn';
    } else if (mb.status === 'checking') {
      stateEl.textContent = 'checking';
      stateEl.className = 'overview-card-state';
    } else {
      stateEl.textContent = 'ok';
      stateEl.className = 'overview-card-state ok';
    }
  }

  // historyText is one line about the version history.
  function historyText(h) {
    if (!h || (h.status === 'off' && !h.usage.versions)) return 'off';
    const has = h.usage.versions.toLocaleString() + (h.usage.versions === 1 ? ' version of ' : ' versions of ') +
      h.usage.files.toLocaleString() + (h.usage.files === 1 ? ' file, ' : ' files, ') + formatBytesHuman(h.usage.bytes);
    if (h.status === 'off') return 'off; ' + has + ' from before';
    return (h.status === 'problem' ? 'DOES NOT WORK NOW; ' : 'on for ' + h.folders_on + (h.folders_on === 1 ? ' folder; ' : ' folders; ')) + has;
  }

  // blockLookText says what the daily look for overwritten blocks found and
  // when it was; the warnings below it say what to do.
  function blockLookText(b) {
    if (!b) return 'unknown';
    const at = ms => new Date(ms).toLocaleString();
    if (b.status === 'off') return 'cannot look: old versions of blocks are not kept';
    if (b.status === 'unavailable') return 'cannot look: the Manager has no key for the object store';
    let txt = 'not looked yet';
    if (b.last_look_at) {
      const age = Math.round((Date.now() - b.last_look_at) / 60000);
      const ago = age < 1 ? 'just now' : age < 120 ? age + ' min ago' : age < 2880 ? Math.round(age / 60) + ' h ago' : Math.round(age / 1440) + ' days ago';
      txt = (b.overwritten ? b.overwritten.toLocaleString() + ' FOUND' : 'none') + ' in ' + (b.blocks || 0).toLocaleString() +
        ' blocks, looked ' + ago + ' (' + at(b.last_look_at) + ')';
    }
    if (b.running) return txt + '; looking now';
    if (b.status === 'failed') txt += '; THE LAST LOOK FAILED';
    // When all is well, the time of the next one is noise.
    return b.next_at && b.status !== 'done' ? txt + '; next ' + at(b.next_at) : txt;
  }

  // renderOverviewCard updates one stat-card. Each card has a section
  // header pill (ok / warn / error) and an .overview-error <p>
  // populated from the section's .error string. The body-render
  // closure handles the per-card field wiring.
  function renderOverviewCard(name, section, fillBody) {
    const card = document.querySelector(`.overview-card[data-card="${name}"]`);
    if (!card || !section) return;
    const errEl = card.querySelector('.overview-error');
    const stateEl = card.querySelector('.overview-card-state');
    if (section.error) {
      errEl.textContent = section.error;
      errEl.hidden = false;
      stateEl.textContent = 'error';
      stateEl.className = 'overview-card-state error';
    } else {
      errEl.hidden = true;
      errEl.textContent = '';
      // OK pill state: most cards default to "ok" when no error; the
      // Redis/MinIO cards key off .reachable, and Cache keys off
      // .available, so the dashboard's pill stays informative even
      // when the backend returns successfully-but-unreachable.
      let ok = true;
      if (name === 'redis' || name === 'minio') ok = !!section.reachable;
      if (name === 'cache') ok = !!section.available;
      stateEl.textContent = ok ? 'ok' : 'down';
      stateEl.className = ok ? 'overview-card-state ok' : 'overview-card-state warn';
    }
    fillBody(card, section);
  }

  function setField(card, key, value) {
    const el = card.querySelector(`[data-field="${key}"]`);
    if (el) el.textContent = value;
  }

  function renderOverviewJobs(section) {
    const card = document.querySelector('.overview-card[data-card="jobs"]');
    if (!card) return;
    const errEl = card.querySelector('.overview-error');
    const stateEl = card.querySelector('.overview-card-state');
    const list = card.querySelector('.overview-jobs');
    if (!section) return;
    if (section.error) {
      errEl.textContent = section.error;
      errEl.hidden = false;
      stateEl.textContent = 'error';
      stateEl.className = 'overview-card-state error';
      list.innerHTML = '';
      return;
    }
    errEl.hidden = true;
    const items = section.items || [];
    stateEl.textContent = items.length + ' recent';
    stateEl.className = 'overview-card-state ok';
    list.innerHTML = '';
    if (items.length === 0) {
      const li = document.createElement('li');
      li.innerHTML = '<span class="ov-paths">(no jobs yet)</span>';
      list.appendChild(li);
      return;
    }
    for (const j of items) {
      const li = document.createElement('li');
      const state = document.createElement('span');
      state.className = 'ov-state ' + j.state;
      state.textContent = j.state;
      const paths = document.createElement('span');
      paths.className = 'ov-paths';
      paths.textContent = j.source + ' → ' + j.destination;
      const bytes = document.createElement('span');
      bytes.className = 'ov-bytes';
      bytes.textContent = formatBytes(j.bytes || 0);
      const dur = document.createElement('span');
      dur.className = 'ov-duration';
      dur.textContent = formatDuration(j.duration_ms || 0);
      li.appendChild(state);
      li.appendChild(paths);
      li.appendChild(bytes);
      li.appendChild(dur);
      list.appendChild(li);
    }
  }

  // formatDuration takes milliseconds and renders a compact label
  // ("3.2s", "1m12s", "2h05m"). Used by the recent-jobs row + the
  // Redis uptime field. Bounded growth — never returns days-level
  // labels because the Overview slice doesn't surface long-running
  // job history at that resolution.
  function formatDuration(ms) {
    if (!ms || ms < 0) return '—';
    const totalSec = Math.round(ms / 1000);
    if (totalSec < 60) return totalSec + 's';
    const m = Math.floor(totalSec / 60);
    const s = totalSec % 60;
    if (m < 60) return m + 'm' + String(s).padStart(2, '0') + 's';
    const h = Math.floor(m / 60);
    const mm = m % 60;
    return h + 'h' + String(mm).padStart(2, '0') + 'm';
  }

  // -------- Trash (SLICE 3) --------
  // JuiceFS .trash/ subtree browser + restore/delete UI.
  // Retention knob calls `juicefs config --trash-days N` via the
  // server. Empty Trash is gated by a typed-confirmation modal AND
  // the server-side X-Confirm-Empty: yes header — belt + suspenders
  // so a hijacked client UI can't slip an empty-trash past the
  // server without the explicit operator gesture.
  //
  // A Manager without a mount (the standard install) reads the trash from the
  // metadata: its entries have an id, its pages a next_cursor, a deleted
  // folder is one row, and a deletion is counted first (/api/trash/prepare)
  // so that it removes what was confirmed and nothing newer.
  //
  // Pagination with a mount: ?offset=&limit=, default limit 100, server caps
  // at 1000. The "Load more" button bumps offset by the page size.
  // We keep the in-memory list cumulative so multi-page restores
  // don't have to re-scan from page 1.
  const TRASH_PAGE_SIZE = 100;
  const trashState = {
    inited: false,
    entries: [],          // cumulative across "load more" pages
    total: 0,
    offset: 0,
    truncated: false,
    cursor: '',           // next page, without a mount
    volume: false,        // the entries come from the metadata (no mount)
    folder: null,         // {ino, path}: only what was deleted from it
    query: '',            // only names that contain this
    confirm: null,        // the prepared deletion the dialog is about
    selected: new Set(),  // trashKey(entry) → selected
    lastSelectedIndex: -1, // for shift-click range select
  };

  function initTrashOnce() {
    if (trashState.inited) return;
    trashState.inited = true;
    $('#trash-refresh').addEventListener('click', () => {
      trashState.entries = [];
      trashState.offset = 0;
      trashState.selected.clear();
      refreshTrash();
    });
    $('#trash-load-more').addEventListener('click', () => loadMoreTrash());
    $('#trash-search').addEventListener('change', (e) => {
      trashState.query = e.target.value.trim();
      refreshTrash();
    });
    $('#trash-folder-back').addEventListener('click', () => openTrashFolder(null));
    $('#trash-folder-restore').addEventListener('click', () => restoreTrashFolder());
    $('#trash-bulk-restore').addEventListener('click', () => bulkRestoreTrash());
    $('#trash-bulk-delete').addEventListener('click', () => bulkDeleteTrash());
    $('#trash-empty').addEventListener('click', () => showTrashEmptyModal());
    $('#trash-modal-cancel').addEventListener('click', () => hideTrashEmptyModal());
    $('#trash-modal-confirm').addEventListener('input', (e) => {
      $('#trash-modal-go').disabled = e.target.value !== 'DELETE';
    });
    $('#trash-modal-go').addEventListener('click', () => emptyTrashConfirmed());
    $('#trash-modal-anyway').addEventListener('click', () => emptyTrashConfirmed(true));
    $('#trash-retention-select').addEventListener('change', (e) => {
      setTrashRetention(parseInt(e.target.value, 10));
    });
    // Load the current retention setting once on first activation.
    loadTrashConfig();
  }

  async function refreshTrash() {
    // Reset cumulative state on full refresh.
    trashState.entries = [];
    trashState.offset = 0;
    trashState.cursor = '';
    trashState.selected.clear();
    await loadTrashPage();
    followTrashOp();
  }

  // trashKey is what an entry is selected and acted on by.
  function trashKey(e) { return e.id || e.path; }

  // openTrashFolder shows only what was deleted from one folder; null goes
  // back to the whole trash.
  function openTrashFolder(folder) {
    trashState.folder = folder;
    trashState.query = '';
    $('#trash-search').value = '';
    refreshTrash();
  }

  async function restoreTrashFolder() {
    const f = trashState.folder;
    if (!f) return;
    try {
      showRestored(await trashOp(await api('POST', '/api/trash/restore',
        f.state === 'there' ? { folder: f.ino } : { id: f.id, stamp: f.stamp })));
      openTrashFolder(null);
    } catch (e) {
      showTrashError('Restore failed: ' + (e.message || e));
    }
  }

  // trashOp follows a long restore or deletion to its end and returns its
  // result. A short one is answered at once and passes through.
  async function trashOp(r) {
    if (!r || !r.started_at) return r;
    for (;;) {
      await new Promise((ok) => setTimeout(ok, 1000));
      const op = await api('GET', '/api/trash/op');
      if (op.id !== r.id) throw new Error('another operation has started; reload the list to see the result');
      if (!op.running && (op.result || op.error)) {
        $('#trash-progress').hidden = true;
        if (op.error) throw new Error(op.error);
        return op.result;
      }
      showTrashProgress(op);
    }
  }

  function showTrashProgress(op) {
    const el = $('#trash-progress');
    el.textContent = (op.kind === 'remove' ? 'Deleting: ' : 'Restoring: ') + op.done.toLocaleString() +
      (op.total ? ` of ${op.total.toLocaleString()}` : '') + ' items done. You can leave this page; the work goes on.';
    el.hidden = false;
  }

  // followTrashOp shows an operation that somebody started before this page
  // was opened.
  let trashFollowing = false;
  async function followTrashOp() {
    if (!trashState.volume || trashFollowing) return;
    trashFollowing = true;
    try {
      const op = await api('GET', '/api/trash/op');
      if (op.running) {
        showTrashProgress(op);
        await trashOp(op);
        await refreshTrash();
      }
    } catch (e) {
      showTrashError(e.message || String(e));
    } finally {
      trashFollowing = false;
    }
  }

  // showRestored says where things went, and everything that is not as the
  // user would expect.
  function showRestored(r) {
    const all = r.results || [r];
    const ok = all.filter((x) => !x.error);
    const lines = [];
    const items = ok.reduce((n, x) => n + (x.items || 1), 0);
    if (ok.length === 1) lines.push(`Restored → ${ok[0].restored_at}` + (items > 1 ? ` (${items.toLocaleString()} items)` : ''));
    else if (ok.length > 1) lines.push(`Restored ${items.toLocaleString()} items.`);
    for (const x of ok) {
      if (x.renamed) lines.push(`The old name is in use, so it is now ${x.restored_at}`);
      if (x.folder_gone) lines.push(`Its folder no longer exists. It is in ${x.restored_at}`);
      if (x.name_cut) lines.push(`The trash kept only the first part of this long name. Check the name and its ending: ${x.restored_at}`);
      if (x.left) lines.push(`${x.left.toLocaleString()} item(s) stay in the trash: older versions, or names that are in use in ${x.restored_at}`);
      if (x.lost) lines.push(`${x.lost.toLocaleString()} item(s) had left the trash already.`);
      if (x.in_history) lines.push(`${countOf(x.in_history, 'project file')} of ${ok.length > 1 ? x.restored_at : 'this folder'} ${x.in_history === 1 ? 'is' : 'are'} not in it now and ${x.in_history === 1 ? 'has' : 'have'} versions. Look in Version history: a copy can come back from there.`);
    }
    for (const x of all) if (x.error) lines.push(x.error);
    const more = lines.length - 8;
    showTrashFlash(lines.slice(0, 8).concat(more > 0 ? [`and ${more} more notes`] : []).join('\n'), lines.length > 1);
  }

  async function loadMoreTrash() {
    trashState.offset += TRASH_PAGE_SIZE;
    await loadTrashPage();
  }

  async function loadTrashPage() {
    const err = $('#trash-error');
    err.hidden = true;
    const list = $('#trash-list');
    $('#trash-empty').disabled = true;
    if (trashState.entries.length === 0) {
      list.innerHTML = '<li class="trash-empty-hint">Loading…</li>';
    }
    try {
      let url = `/api/trash/list?limit=${TRASH_PAGE_SIZE}`;
      if (trashState.cursor) url += `&cursor=${encodeURIComponent(trashState.cursor)}`;
      else url += `&offset=${trashState.volume ? 0 : trashState.offset}`;
      if (trashState.folder) url += `&folder=${trashState.folder.ino}`;
      if (trashState.query) url += `&q=${encodeURIComponent(trashState.query)}`;
      const data = await api('GET', url);
      trashState.cursor = data.next_cursor || '';
      trashState.volume = !('offset' in data);
      if (trashState.folder) Object.assign(trashState.folder, { path: data.folder, state: data.folder_state });
      $('#trash-search').hidden = !trashState.volume;
      const page = data.entries || [];
      trashState.entries = trashState.entries.concat(page);
      trashState.total = data.total || 0;
      trashState.truncated = !!data.truncated;
      $('#trash-empty').disabled = false;
      renderTrashList();
    } catch (e) {
      const msg = (e && e.message) || String(e);
      if (msg.startsWith('501')) {
        // No mount and no metadata URL: say what still works.
        list.innerHTML = '<li class="trash-empty-hint">This server is not connected to a volume, so it cannot show deleted files. ' +
          'Deleted files are still kept for the retention time above.</li>';
        return;
      }
      err.textContent = msg;
      err.hidden = false;
      list.innerHTML = '<li class="trash-empty-hint">The trash could not be loaded.</li>';
    }
  }

  // renderTrashList groups entries by deleted-at date and renders
  // one <li class="trash-row"> per entry. Group headers (date) are
  // <li class="trash-group-head"> so the entire list stays a single
  // flat UL — keeps the shift-click range-select simple (each row
  // has a stable index in the displayed order).
  function renderTrashList() {
    const list = $('#trash-list');
    list.innerHTML = '';
    const f = trashState.folder;
    $('#trash-folder').hidden = !f;
    if (f) {
      $('#trash-folder-path').textContent = 'Deleted from ' + (f.path || f.name || 'a folder that no longer exists') +
        (f.state === 'in_trash' ? ' (this folder is in the trash too)' : '');
      $('#trash-folder-restore').hidden = !(f.state === 'there' || (f.state === 'in_trash' && f.id));
    }
    if (trashState.entries.length === 0) {
      list.innerHTML = '<li class="trash-empty-hint">' + (f || trashState.query ? 'Nothing here.' : 'Trash is empty.') + '</li>';
      $('#trash-count').textContent = '0';
      $('#trash-bytes').textContent = '0 B';
      $('#trash-truncated').hidden = true;
      $('#trash-load-more').hidden = true;
      updateTrashBulkButtons();
      return;
    }
    // Group by yyyy-mm-dd of DeletedAt.
    const byDate = new Map();
    let totalBytes = 0;
    for (const e of trashState.entries) {
      totalBytes += (e.size || 0);
      const d = new Date(e.deleted_at || 0);
      const yyyy = d.getFullYear();
      const mm = String(d.getMonth() + 1).padStart(2, '0');
      const dd = String(d.getDate()).padStart(2, '0');
      const key = `${yyyy}-${mm}-${dd}`;
      if (!byDate.has(key)) byDate.set(key, []);
      byDate.get(key).push(e);
    }
    const sortedKeys = Array.from(byDate.keys()).sort().reverse();
    let rowIndex = 0;
    for (const key of sortedKeys) {
      const head = document.createElement('li');
      head.className = 'trash-group-head';
      head.textContent = `Deleted ${key}`;
      list.appendChild(head);
      for (const e of byDate.get(key)) {
        const li = document.createElement('li');
        li.className = 'trash-row';
        li.dataset.path = trashKey(e);
        li.dataset.rowIndex = String(rowIndex++);
        if (trashState.selected.has(trashKey(e))) li.classList.add('selected');

        const cb = document.createElement('input');
        cb.type = 'checkbox';
        cb.checked = trashState.selected.has(trashKey(e));
        cb.setAttribute('aria-label', `Select ${e.original_path || e.path}`);
        cb.addEventListener('click', (evt) => onTrashRowSelect(e, li, evt));
        li.appendChild(cb);

        const path = document.createElement('span');
        path.className = 'trash-path';
        path.textContent = e.original_path || e.name || e.path;
        path.title = e.path;
        if (e.id) path.append(trashNote(e));
        li.appendChild(path);

        const size = document.createElement('span');
        size.className = 'trash-size';
        size.textContent = e.kind === 'folder' ? 'Folder' : formatBytes(e.size || 0);
        if (e.id) size.textContent += ' · ' + new Date(e.deleted_at).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
        li.appendChild(size);

        const actions = document.createElement('span');
        actions.className = 'trash-row-actions';
        const restore = document.createElement('button');
        restore.type = 'button';
        restore.textContent = 'Restore';
        restore.setAttribute('aria-label', `Restore ${e.original_path || e.path}`);
        restore.addEventListener('click', () => restoreOne(e));
        const del = document.createElement('button');
        del.type = 'button';
        del.textContent = 'Delete';
        del.setAttribute('aria-label', `Permanently delete ${e.original_path || e.path}`);
        del.className = 'danger';
        del.addEventListener('click', () => deleteOne(e));
        const open = e.kind === 'folder' ? { ino: e.ino, id: e.id, stamp: e.stamp, name: e.original_path || e.name }
          : (e.id && !f && e.folder_state === 'there' ? { ino: e.folder } : null);
        if (open) {
          const b = document.createElement('button');
          b.type = 'button';
          b.textContent = e.kind === 'folder' ? 'Open' : 'Same folder';
          b.title = e.kind === 'folder' ? 'Show what was in this folder' : 'Show everything that was deleted from this folder';
          b.addEventListener('click', () => openTrashFolder(open));
          actions.appendChild(b);
        }
        actions.appendChild(restore);
        actions.appendChild(del);
        li.appendChild(actions);

        list.appendChild(li);
      }
    }
    const prefix = trashState.truncated ? '≥' : '';
    $('#trash-count').textContent = prefix + trashState.total.toLocaleString();
    $('#trash-bytes').textContent = trashState.volume ? 'files inside deleted folders included'
      : prefix + formatBytes(totalBytes);
    $('#trash-truncated').hidden = !trashState.truncated;
    $('#trash-load-more').hidden = trashState.volume ? !trashState.cursor : trashState.entries.length >= trashState.total;
    updateTrashBulkButtons();
  }

  // trashNote says what a restore of this row cannot do as usual.
  function trashNote(e) {
    const notes = [];
    if (e.folder_state === 'gone') notes.push('its folder no longer exists: it goes to “Restored from Trash”');
    if (e.name_cut) notes.push('long name: the trash kept only the first part');
    if (e.inside) notes.push(`a restore was interrupted: ${e.inside.toLocaleString()} item(s) are still inside it. Restore it again to finish; Delete removes them too`);
    const el = document.createElement('span');
    el.className = 'hint';
    el.textContent = notes.length ? ' · ' + notes.join(' · ') : '';
    return el;
  }

  function onTrashRowSelect(entry, li, evt) {
    const rows = $$('#trash-list .trash-row');
    const idx = rows.indexOf(li);
    // Shift-click range select. Stops at the prior anchor so a
    // user can extend a selection without losing the anchor.
    if (evt.shiftKey && trashState.lastSelectedIndex >= 0) {
      const start = Math.min(idx, trashState.lastSelectedIndex);
      const end = Math.max(idx, trashState.lastSelectedIndex);
      for (let i = start; i <= end; i++) {
        const r = rows[i];
        if (!r) continue;
        const p = r.dataset.path;
        trashState.selected.add(p);
        r.classList.add('selected');
        const c = r.querySelector('input[type=checkbox]');
        if (c) c.checked = true;
      }
    } else {
      const cb = li.querySelector('input[type=checkbox]');
      if (cb && cb.checked) {
        trashState.selected.add(trashKey(entry));
        li.classList.add('selected');
      } else {
        trashState.selected.delete(trashKey(entry));
        li.classList.remove('selected');
      }
      trashState.lastSelectedIndex = idx;
    }
    updateTrashBulkButtons();
  }

  function updateTrashBulkButtons() {
    const has = trashState.selected.size > 0;
    $('#trash-bulk-restore').disabled = !has;
    $('#trash-bulk-delete').disabled = !has;
  }

  async function restoreOne(entry) {
    try {
      if (entry.id) {
        const done = await trashOp(await api('POST', '/api/trash/restore', { id: entry.id, stamp: entry.stamp }));
        removeEntryLocally(entry.id);
        renderTrashList();
        showRestored(done);
        return;
      }
      const r = await api('POST', '/api/trash/restore', { path: entry.path });
      removeEntryLocally(entry.path);
      renderTrashList();
      // Surface the final restored-at path so the user knows where
      // it landed (especially if collision-rename triggered).
      const msg = r && r.restored_at ? `Restored → ${r.restored_at}` : 'Restored.';
      showTrashFlash(msg);
    } catch (e) {
      showTrashError('Restore failed: ' + (e.message || e));
    }
  }

  // prepareTrashDelete counts what a deletion removes and opens the dialog.
  async function prepareTrashDelete(what) {
    showTrashFlash('Counting…', true);
    try {
      trashState.confirm = { ...await api('POST', '/api/trash/prepare', what), all: !!what.all };
      $('#trash-error').hidden = true;
      const c = trashState.confirm;
      openTrashModal(c.count, c.bytes, c.inside, c.versions);
    } catch (e) {
      showTrashError('Nothing was deleted: ' + (e.message || e));
    }
  }

  async function deleteOne(entry) {
    if (entry.id) {
      await prepareTrashDelete({ items: [{ id: entry.id, stamp: entry.stamp }] });
      return;
    }
    if (!confirm(`Permanently delete ${entry.original_path || entry.path}?\n\nThis cannot be undone.`)) {
      return;
    }
    try {
      await api('POST', '/api/trash/delete', { path: entry.path });
      removeEntryLocally(entry.path);
      renderTrashList();
    } catch (e) {
      showTrashError('Delete failed: ' + (e.message || e));
    }
  }

  async function bulkRestoreTrash() {
    const targets = Array.from(trashState.selected);
    if (targets.length === 0) return;
    if (trashState.volume) {
      try {
        const done = await trashOp(await api('POST', '/api/trash/restore', { items: selectedTrashItems() }));
        await refreshTrash();
        showRestored(done);
      } catch (e) {
        showTrashError('Restore failed: ' + (e.message || e));
      }
      return;
    }
    let okCount = 0;
    let failCount = 0;
    for (const p of targets) {
      try {
        await api('POST', '/api/trash/restore', { path: p });
        removeEntryLocally(p);
        okCount++;
      } catch (e) {
        console.error('bulk restore failed for', p, e);
        failCount++;
      }
    }
    renderTrashList();
    showTrashFlash(`Restored ${okCount} item(s)${failCount ? `, ${failCount} failed` : ''}.`);
  }

  async function bulkDeleteTrash() {
    const targets = Array.from(trashState.selected);
    if (targets.length === 0) return;
    if (trashState.volume) {
      await prepareTrashDelete({ items: selectedTrashItems() });
      return;
    }
    if (!confirm(`Permanently delete ${targets.length} selected item(s)?\n\nThis cannot be undone.`)) {
      return;
    }
    let okCount = 0;
    let failCount = 0;
    for (const p of targets) {
      try {
        await api('POST', '/api/trash/delete', { path: p });
        removeEntryLocally(p);
        okCount++;
      } catch (e) {
        console.error('bulk delete failed for', p, e);
        failCount++;
      }
    }
    renderTrashList();
    showTrashFlash(`Deleted ${okCount} item(s)${failCount ? `, ${failCount} failed` : ''}.`);
  }

  function selectedTrashItems() {
    return trashState.entries.filter((e) => trashState.selected.has(trashKey(e)))
      .map((e) => ({ id: e.id, stamp: e.stamp }));
  }

  function removeEntryLocally(path) {
    trashState.entries = trashState.entries.filter((e) => trashKey(e) !== path);
    trashState.selected.delete(path);
    if (trashState.total > 0) trashState.total--;
  }

  function showTrashEmptyModal() {
    if (trashState.volume) {
      prepareTrashDelete({ all: true });
      return;
    }
    let totalBytes = 0;
    for (const e of trashState.entries) totalBytes += (e.size || 0);
    openTrashModal(trashState.total, totalBytes);
  }

  // inside: the part of count that an interrupted restore left in the folders.
  // versions: the part of count that the version history lists too.
  function openTrashModal(count, bytes, inside, versions) {
    const more = [];
    if (inside) more.push(`${inside.toLocaleString()} of them are inside folders whose restore was interrupted. Restore the folder again to keep them.`);
    if (versions) more.push(`${versions.toLocaleString()} of them ${versions === 1 ? 'is the last version of a deleted project file' : 'are the last versions of deleted project files'}. The version history shows ${versions === 1 ? 'it' : 'them'} too, and loses ${versions === 1 ? 'it' : 'them'} with this.`);
    $('#trash-modal-inside').hidden = !more.length;
    $('#trash-modal-inside').textContent = more.join(' ');
    $('#trash-modal-anyway').hidden = true;
    $('#trash-modal-go').hidden = false;
    $('#trash-modal-count').textContent = count.toLocaleString();
    $('#trash-modal-bytes').textContent = formatBytes(bytes);
    $('#trash-modal-confirm').value = '';
    $('#trash-modal-go').disabled = true;
    $('#trash-modal-error').hidden = true;
    $('#trash-empty-modal').hidden = false;
    setTimeout(() => $('#trash-modal-confirm').focus(), 50);
  }

  function hideTrashEmptyModal() {
    $('#trash-empty-modal').hidden = true;
  }

  // versionsLost says what a change of the trash costs when the version
  // history cannot take its versions first; n is -1 when nobody could count.
  function versionsLost(n) {
    return n < 0 ? 'versions are lost' : n === 1 ? '1 version is lost' : `${n.toLocaleString()} versions are lost`;
  }

  // countOf is "1 file" or "3 files".
  function countOf(n, what) { return n.toLocaleString() + ' ' + what + (n === 1 ? '' : 's'); }

  async function emptyTrashConfirmed(anyway) {
    const err = $('#trash-modal-error');
    err.hidden = true;
    $('#trash-modal-go').disabled = true; // one press, one deletion
    $('#trash-modal-anyway').disabled = true;
    try {
      // The X-Confirm-Empty: yes header is the server-side gate. We
      // attach it here ALONGSIDE the typed-confirm in the modal so
      // the operator can't accidentally fire this from a curl one-
      // liner without the explicit header.
      const headers = authHeaders();
      headers['X-Confirm-Empty'] = 'yes';
      const opts = { method: 'POST', headers };
      if (trashState.volume) opts.body = JSON.stringify({ token: trashState.confirm.token, anyway: !!anyway });
      const r = await fetch(BASE + '/api/trash/empty', opts);
      if (!r.ok) {
        let msg = await r.text();
        if ((r.headers.get('content-type') || '').includes('json')) {
          const no = JSON.parse(msg);
          msg = no.error;
          if (no.can_go_on) {
            const b = $('#trash-modal-anyway');
            b.textContent = (trashState.confirm.all ? 'Empty the trash anyway: ' : 'Delete anyway: ') + versionsLost(no.versions);
            b.hidden = b.disabled = false;
            $('#trash-modal-go').hidden = true;
          }
        }
        throw new Error(msg.trim() || `${r.status} ${r.statusText}`);
      }
      const answer = await r.json();
      hideTrashEmptyModal();
      const data = await trashOp(answer);
      await refreshTrash();
      const failed = data.failed ? ` ${data.failed.toLocaleString()} could not be deleted: ${data.error}` : '';
      const asked = trashState.volume ? trashState.confirm.count : 0;
      const kept = asked > (data.count || 0) + (data.failed || 0) ? ` ${(asked - (data.count || 0) - (data.failed || 0)).toLocaleString()} had left the trash before: the version history took them, or somebody restored them.` : '';
      showTrashFlash(`Deleted ${(data.count || 0).toLocaleString()} item(s), ${formatBytes(data.bytes || 0)}.` +
        (trashState.volume ? ' The server frees the disk space within about two hours.' : '') + kept + failed, Boolean(failed || kept));
    } catch (e) {
      err.textContent = e.message || String(e);
      err.hidden = false;
    }
  }

  async function loadTrashConfig() {
    try {
      const cfg = await api('GET', '/api/trash/config');
      const cur = $('#trash-retention-current');
      if (cfg.error) {
        cur.textContent = `current: (${cfg.error})`;
      } else if (cfg.days < 0) {
        // metaURL resolved but juicefs config had no readable TrashDays
        // row — most often retention was never enabled on this volume.
        // Make it actionable rather than a dead "unknown".
        cur.textContent = 'current: unknown — retention may be disabled; pick a value below to enable it';
      } else {
        cur.textContent = cfg.days === 0
          ? 'current: disabled (0 — deleted files are purged immediately, no trash kept)'
          : `current: ${cfg.days} day(s)`;
        // Sync the drop-down to the current value (0 is a valid choice).
        // If it isn't in the list the select shows blank — fine, the user
        // can still pick a new one.
        const sel = $('#trash-retention-select');
        const match = Array.from(sel.options).find((o) => parseInt(o.value, 10) === cfg.days);
        if (match) sel.value = match.value;
      }
    } catch (e) {
      const err = $('#trash-retention-error');
      err.textContent = 'Failed to load retention: ' + (e.message || e);
      err.hidden = false;
    }
  }

  async function setTrashRetention(days, anyway) {
    const err = $('#trash-retention-error');
    err.hidden = true;
    try {
      // Not api(): the answer 409 has more to say than a message.
      const r = await fetch(BASE + '/api/trash/config', { method: 'PUT', headers: authHeaders(), body: JSON.stringify({ days: days, anyway: !!anyway }) });
      if (!r.ok) {
        const json = (r.headers.get('content-type') || '').includes('json');
        const no = json ? await r.json() : { error: (await r.text()).trim() };
        if (no.can_go_on && !anyway) {
          if (confirm(`${no.error}\n\nChange the time anyway? When the trash is next emptied, ${versionsLost(no.versions)}.`)) {
            await setTrashRetention(days, true);
            return;
          }
          await loadTrashConfig(); // the menu shows the old time again
        }
        throw new Error(no.error || `${r.status} ${r.statusText}`);
      }
      await loadTrashConfig();
      showTrashFlash(`Retention set to ${days} day(s).`);
    } catch (e) {
      err.textContent = 'Failed to set retention: ' + (e.message || e);
      err.hidden = false;
    }
  }

  function showTrashError(msg) {
    const el = $('#trash-error');
    clearTimeout(trashFlashTimer);
    el.classList.remove('ok');
    el.textContent = msg;
    el.hidden = false;
  }

  // showTrashFlash uses the same #trash-error element for a brief
  // success pill — color set inline via a transient .ok class so
  // we don't have to introduce a second toast element.
  // stay keeps it until the next message: it holds something to read.
  let trashFlashTimer = 0;
  function showTrashFlash(msg, stay) {
    const el = $('#trash-error');
    clearTimeout(trashFlashTimer);
    el.textContent = msg;
    el.hidden = false;
    el.classList.add('ok');
    if (stay) return;
    trashFlashTimer = setTimeout(() => {
      el.hidden = true;
      el.classList.remove('ok');
    }, 4000);
  }

  // ================================================================
  // Branches (internal/manager/branches.go).
  // ================================================================

  let branchesInited = false;
  let branchPoll = null;
  let diffRunning = false;

  function initBranchesOnce() {
    if (branchesInited) return;
    branchesInited = true;
    $('#branch-form').addEventListener('submit', (e) => { e.preventDefault(); createBranch(); });
    $('#diff-form').addEventListener('submit', (e) => { e.preventDefault(); compareFolders(); });
  }

  function branchSay(msg) {
    const el = $('#branch-error');
    el.textContent = msg;
    el.hidden = !msg;
  }

  function textRow(text, button, onClick) {
    const li = document.createElement('li');
    const span = document.createElement('span');
    span.textContent = text;
    li.append(span);
    if (button) {
      const b = document.createElement('button');
      b.type = 'button';
      b.textContent = button;
      b.addEventListener('click', onClick);
      li.append(b);
    }
    return li;
  }

  async function refreshBranches() {
    clearTimeout(branchPoll);
    try {
      const d = await api('GET', '/api/branches');
      $('#branch-create').disabled = !d.available;
      $('#diff-run').disabled = diffRunning || !d.available;
      if (!d.available) branchSay('Branches need the standard install, where the Manager reads the volume\'s metadata.');
      $('#branch-list').replaceChildren(...d.branches.map((b) => {
        const what = b.status === 'running' ? `being made, ${(b.entries || 0).toLocaleString()} files and folders so far`
          : b.status === 'done' ? `${(b.entries || 0).toLocaleString()} files and folders`
            : 'FAILED: ' + b.error;
        const line = `${b.to} from ${b.from}: ${what} (${new Date(b.started_at).toLocaleString()})`;
        if (b.status !== 'done') return textRow(line);
        return textRow(line, 'See what changed', () => {
          $('#diff-from').value = b.from;
          $('#diff-to').value = b.to;
          compareFolders();
        });
      }));
      if (d.branches.some((b) => b.status === 'running') && location.hash === '#/branches') {
        clearTimeout(branchPoll);
        branchPoll = setTimeout(refreshBranches, 2000);
      }
    } catch (e) {
      branchSay(e.message || String(e));
    }
  }

  async function createBranch() {
    branchSay('');
    $('#branch-create').disabled = true;
    try {
      await api('POST', '/api/branches', { from: $('#branch-from').value, to: $('#branch-to').value });
    } catch (e) {
      branchSay(e.message || String(e));
    }
    $('#branch-create').disabled = false;
    await refreshBranches();
  }

  async function compareFolders() {
    if (diffRunning) return;
    diffRunning = true;
    branchSay('');
    const summary = $('#diff-summary');
    const list = $('#diff-list');
    list.replaceChildren();
    summary.hidden = false;
    summary.textContent = 'Comparing…';
    $('#diff-run').disabled = true;
    try {
      const q = new URLSearchParams({ from: $('#diff-from').value, to: $('#diff-to').value });
      const d = await api('GET', '/api/branches/diff?' + q);
      let text = `${d.added.toLocaleString()} added, ${d.removed.toLocaleString()} removed, ${d.changed.toLocaleString()} changed.`;
      if (d.partial) text = `NOT COMPLETE: ${d.partial} In the part that was read: ${text}`;
      else if (!d.added && !d.removed && !d.changed) text = 'No difference in names, sizes or dates of change.';
      if (d.more) text += ` The list shows the first ${d.changes.length.toLocaleString()}.`;
      summary.textContent = text;
      const size = (n) => formatBytesHuman(n || 0);
      list.replaceChildren(...d.changes.map((c) => {
        let more = '';
        if (c.kind === 'file') {
          more = c.change === 'changed' ? ` (${size(c.from_size)} → ${size(c.to_size)})`
            : ` (${size(c.change === 'added' ? c.to_size : c.from_size)})`;
        }
        return textRow(`${c.change}: ${c.path}${c.kind === 'folder' ? '/' : ''}${more}`);
      }));
    } catch (e) {
      summary.hidden = true;
      branchSay(e.message || String(e));
    }
    diffRunning = false;
    $('#diff-run').disabled = false;
  }

  // ================================================================
  // Version history (internal/manager/history_api.go). The page walks the
  // volume by folder number: the history belongs to the number, so a folder
  // that has another name now still shows its versions.
  // ================================================================

  const historyState = {
    inited: false,
    data: null,       // the last GET /api/history
    trail: [],        // folders from the top to the open one: {ino, name}
    file: null,       // the open file: {name, key}
    seq: 0,           // the newest list request; older answers are dropped
  };
  const GB = 1024 ** 3;
  const historyWhy = {
    kind: 'No history: this kind of file is not on the list below',
    size: 'No history: larger than the limit below',
    name: 'No history: its name is too long for the trash',
    linked: 'No history: the file has more than one name (hard links)',
  };

  function initHistoryOnce() {
    if (historyState.inited) return;
    historyState.inited = true;
    $('#history-run').addEventListener('click', runHistory);
    $('#history-form').addEventListener('submit', (e) => { e.preventDefault(); saveHistory(); });
    $('#history-defaults').addEventListener('click', () => fillHistoryRules(historyState.data.defaults));
    $('#history-keep-all').addEventListener('change', historyDaysState);
    $('#history-keep-gone').addEventListener('change', historyDaysState);
    $('#history-back').addEventListener('click', putHistoryBack);
  }

  function historyDaysState() {
    for (const id of ['#history-all-days', '#history-hourly-days']) $(id).disabled = $('#history-keep-all').checked;
    $('#history-gone-days').disabled = $('#history-keep-gone').checked;
  }

  function historySay(msg, ok) {
    const el = $('#history-error');
    el.textContent = msg;
    el.classList.toggle('ok', !!ok);
    el.hidden = !msg;
  }

  async function refreshHistory() {
    historySay('');
    try {
      const d = await api('GET', '/api/history');
      historyState.data = d;
      renderHistoryStatus(d);
      $('#history-form').hidden = !d.available;
      if (!d.available) return;
      fillHistoryRules(d.settings);
      renderHistoryFolders(d);
      await loadHistoryList();
    } catch (e) {
      $('#history-summary').textContent = 'The state could not be read.';
      historySay(e.message || String(e));
    }
  }

  function renderHistoryStatus(h) {
    const pill = $('#history-pill');
    pill.textContent = { on: 'on', off: 'off', problem: 'problem' }[h.status] || h.status;
    pill.className = 'overview-card-state' + (h.status === 'on' ? ' ok' : h.status === 'problem' ? ' error' : '');
    let txt = h.available === false ? 'This Manager runs with a mount of the volume. The version history needs the standard install.' : historyText(h);
    txt = txt.charAt(0).toUpperCase() + txt.slice(1) + (h.available === false ? '' : '.');
    if (h.status !== 'off') {
      if (h.running) txt += ' Looking for new versions now.';
      else if (h.last_at) txt += ' Last check for new versions: ' + new Date(h.last_at).toLocaleString() + '.';
      const wait = (h.report || {}).waiting;
      if (wait) txt += ` ${countOf(wait, 'deleted file')} still ${wait === 1 ? 'waits' : 'wait'} in the trash, where you can restore ${wait === 1 ? 'it' : 'them'} as always. The history takes the last content before the trash lets it go.`;
      const skipped = (h.report || {}).skipped || {};
      const why = { size: 'too large', name: 'the name is too long', linked: 'the file has more than one name' };
      for (const [k, n] of Object.entries(skipped)) {
        if (why[k]) txt += ` ${countOf(n, 'replaced file')} in the trash ${n === 1 ? 'is' : 'are'} not kept: ${why[k]}.`;
      }
      if (skipped.hidden) {
        txt += ` ${countOf(skipped.hidden, 'file')} in the trash ${skipped.hidden === 1 ? 'has' : 'have'} lost ${skipped.hidden === 1 ? 'its' : 'their'} name and cannot be kept: a program still had ${skipped.hidden === 1 ? 'it' : 'them'} open when ${skipped.hidden === 1 ? 'it was' : 'they were'} replaced or deleted. A newer JuiceMount on that Mac writes the name down.`;
      }
    }
    $('#history-summary').textContent = txt;
    const list = $('#history-warnings');
    list.innerHTML = '';
    for (const w of h.warnings || []) {
      const li = document.createElement('li');
      li.textContent = (w.level === 'critical' ? 'CRITICAL: ' : w.level === 'warn' ? 'Warning: ' : '') + w.message;
      list.append(li);
    }
    $('#history-run').hidden = h.status === 'off';
    $('#history-back').hidden = !h.away;
    renderHistoryUnkept((h.report || {}).kinds || {});
  }

  // renderHistoryUnkept names the kinds of files that were replaced and not
  // kept, so that a missing one can be added.
  function renderHistoryUnkept(kinds) {
    const el = $('#history-unkept');
    const top = Object.entries(kinds).filter(([k]) => k !== '?').sort((a, b) => b[1] - a[1]).slice(0, 12);
    el.hidden = top.length === 0;
    el.textContent = 'Replaced or deleted in these folders and not kept, because the kind is not on the list. Click one to add it, then save: ';
    for (const [k, n] of top) {
      const b = document.createElement('button');
      b.type = 'button';
      b.textContent = `.${k} (${n.toLocaleString()})`;
      b.addEventListener('click', () => {
        $('#history-kinds').value = $('#history-kinds').value.trim() + ' ' + k;
        b.disabled = true;
      });
      el.append(b);
    }
  }

  function fillHistoryRules(r) {
    const all = r.all_days < 0;
    const def = historyState.data.defaults;
    $('#history-keep-all').checked = all;
    $('#history-all-days').value = all ? def.all_days : r.all_days;
    $('#history-hourly-days').value = r.hourly_days;
    const gone = r.gone_days < 0;
    $('#history-keep-gone').checked = gone;
    $('#history-gone-days').value = gone ? def.gone_days : r.gone_days;
    $('#history-limit').value = +(r.space_limit / GB).toPrecision(6);
    $('#history-max-size').value = +(r.max_size / GB).toPrecision(6);
    $('#history-zone').textContent = historyState.data.zone || 'the server';
    $('#history-kinds').value = r.kinds.join(' ');
    historyDaysState();
  }

  function renderHistoryFolders(d) {
    const box = $('#history-folders');
    box.innerHTML = '';
    if (!d.folders.length) box.textContent = 'The volume has no folders yet.';
    for (const f of d.folders) {
      const label = document.createElement('label');
      label.className = 'opt';
      const cb = document.createElement('input');
      cb.type = 'checkbox';
      cb.value = f.ino;
      cb.checked = !!f.on;
      const text = document.createElement('span');
      const name = document.createElement('strong');
      name.textContent = f.name;
      text.append(name);
      if (f.missing) {
        const em = document.createElement('em');
        em.textContent = 'Not at the top of the volume any more';
        text.append(em);
      }
      label.append(cb, text);
      box.append(label);
    }
  }

  async function saveHistory() {
    $('#history-saved').hidden = true;
    const btn = $('#history-save');
    btn.disabled = true;
    try {
      const d = await api('PUT', '/api/history', {
        folders: $$('#history-folders input').filter((c) => c.checked).map((c) => c.value),
        kinds: $('#history-kinds').value.split(/[\s,;]+/).filter(Boolean),
        max_size: Math.round($('#history-max-size').value * GB),
        all_days: $('#history-keep-all').checked ? -1 : +$('#history-all-days').value,
        hourly_days: +$('#history-hourly-days').value,
        gone_days: $('#history-keep-gone').checked ? -1 : +$('#history-gone-days').value,
        space_limit: Math.round($('#history-limit').value * GB),
      });
      historyState.data = d;
      renderHistoryStatus(d);
      renderHistoryFolders(d);
      fillHistoryRules(d.settings);
      historySay('');
      $('#history-saved').hidden = false;
      await loadHistoryList();
    } catch (e) {
      historySay('Not saved: ' + (e.message || e));
    } finally {
      btn.disabled = false;
    }
  }

  async function runHistory() {
    const btn = $('#history-run');
    btn.disabled = true;
    try {
      const s = await api('POST', '/api/history/run');
      renderHistoryStatus({ ...historyState.data, ...s });
      await loadHistoryList();
    } catch (e) {
      historySay(e.message || String(e));
    } finally {
      btn.disabled = false;
    }
  }

  async function putHistoryBack() {
    const btn = $('#history-back');
    btn.disabled = true;
    try {
      await api('POST', '/api/history/back');
      await refreshHistory();
      historySay('The folder of the version history is at its place again.', true);
    } catch (e) {
      historySay('Not moved: ' + (e.message || e));
    } finally {
      btn.disabled = false;
    }
  }

  async function removeHistory(folder, h, btn) {
    const n = h.versions.length;
    const off = historyState.data.trash_days === 0;
    if (!confirm(`Remove ${n === 1 ? 'the 1 version' : `all ${n.toLocaleString()} versions`} of ${h.name}?\n\n` +
      (h.live ? 'The file itself does not change. ' : 'The file is not there any more, so its last content goes too. ') +
      (off ? 'The trash is off: they are gone at once. This cannot be undone.' : 'They go to the trash, like a deleted file, and leave the server when the trash lets go of them.'))) return;
    btn.disabled = true;
    try {
      const r = await api('POST', '/api/history/remove', { folder: folder.ino, key: h.key, count: n });
      await loadHistoryList();
      historySay(`${countOf(r.count, 'version')} removed.`, true);
    } catch (e) {
      historySay('Not removed: ' + (e.message || e));
      btn.disabled = false;
    }
  }

  function historyOpen(trail, file) {
    historyState.trail = trail;
    historyState.file = file || null;
    historySay('');
    loadHistoryList();
  }

  function renderHistoryPath() {
    const nav = $('#history-path');
    nav.innerHTML = '';
    const { trail, file } = historyState;
    const steps = [{ name: 'Volume', go: () => historyOpen([]) }]
      .concat(trail.map((d, i) => ({ name: d.name, go: () => historyOpen(trail.slice(0, i + 1)) })));
    if (file) steps.push({ name: file.name });
    steps.forEach((s, i) => {
      if (i) nav.append(' / ');
      if (i === steps.length - 1) {
        const b = document.createElement('strong');
        b.textContent = s.name;
        nav.append(b);
        return;
      }
      const b = document.createElement('button');
      b.type = 'button';
      b.textContent = s.name;
      b.addEventListener('click', s.go);
      nav.append(b);
    });
  }

  // historyRow is one line: a name (a button when it opens something), notes
  // under it, and something at the end.
  function historyRow(name, open, notes, end) {
    const li = document.createElement('li');
    li.className = 'trash-row';
    const text = document.createElement('div');
    text.className = 'history-row-text';
    const head = document.createElement(open ? 'button' : 'span');
    if (open) {
      head.type = 'button';
      head.addEventListener('click', open);
    }
    head.textContent = name;
    text.append(head);
    for (const n of notes) {
      if (!n) continue;
      const small = document.createElement('small');
      small.textContent = n.text || n;
      if (n.warn) small.className = 'warn';
      text.append(small);
    }
    li.append(text);
    if (end) li.append(end);
    return li;
  }

  async function loadHistoryList() {
    const seq = ++historyState.seq;
    renderHistoryPath();
    const list = $('#history-list');
    const note = $('#history-note');
    const { trail, file } = historyState;
    const here = trail[trail.length - 1];
    try {
      const rows = [];
      let say = '';
      if (file) {
        const r = await api('GET', `/api/history/versions?folder=${here.ino}&key=${file.key}`);
        for (const b of r.beside || []) rows.push(historyBesideRow(b));
        for (const v of r.versions) rows.push(historyVersionRow(v));
        say = historyVersionsNote(r);
        if (r.versions.length) rows.push(historyRemoveRow(here, r));
      } else {
        const l = await api('GET', '/api/history/list' + (here ? '?folder=' + here.ino : ''));
        const dir = (d, notes) => historyRow(d.name + (here ? '/' : ''), () => historyOpen(trail.concat({ ino: d.ino, name: d.name })), notes);
        for (const d of l.folders) rows.push(dir(d, here ? [] : [d.on ? 'Keeps versions' : 'No history: switched off']));
        for (const d of l.gone || []) rows.push(dir(d, ['This folder is gone. Its versions are still here.']));
        for (const f of l.files) rows.push(historyFileRow(f, l.skip, () => historyOpen(trail, { name: f.name, key: f.key })));
        say = historyListNote(l);
      }
      if (seq !== historyState.seq) return;
      list.replaceChildren(...rows);
      note.textContent = say;
      note.hidden = !say;
    } catch (e) {
      if (seq !== historyState.seq) return;
      list.replaceChildren();
      note.hidden = true;
      historySay(e.message || String(e));
    }
  }

  function historyListNote(l) {
    const notes = [];
    if (l.skip === 'off') notes.push('The version history is switched off here. You see only what was kept before.');
    if (l.skip === 'autosave') notes.push('No history here: this is a hidden folder, or one where a program puts its own copies.');
    if (l.state === 'gone' || l.state === 'in_trash') notes.push((l.path || 'This folder') + ' is gone. A version comes back in the folder "Restored versions" at the top of the volume.');
    const kinds = Object.entries(l.kinds || {}).sort((a, b) => b[1] - a[1]);
    if (kinds.length && !l.skip) {
      const total = kinds.reduce((n, [, c]) => n + c, 0);
      notes.push(`${countOf(total, 'other file')} here ${total === 1 ? 'has' : 'have'} no history, because of the kind: ` +
        kinds.slice(0, 6).map(([k, n]) => `${n.toLocaleString()} ${k === '?' ? 'without an ending' : '.' + k}`).join(', ') + (kinds.length > 6 ? ', …' : '') + '.');
    }
    if (l.files.some((f) => f.live && !f.versions && !f.skip) && !l.skip) {
      notes.push('If you saved a file more than once and it still has no history, its program writes over the file in place, or hides the old file from an older JuiceMount. Such saves leave no version.');
    }
    if (l.more) notes.push('The list is too long to show all of it.');
    if (l.path && l.path !== '/' && !l.files.length && !l.folders.length && !notes.length) notes.push('Nothing here.');
    return notes.join(' ');
  }

  function historyFileRow(f, folderSkip, open) {
    const at = (ms) => new Date(ms).toLocaleString();
    const notes = [];
    if (f.versions) notes.push(`${f.versions.toLocaleString()} version${f.versions === 1 ? '' : 's'}, the last one replaced ${at(f.last_at)}`);
    if (!f.live) notes.push('The file is not there any more');
    if (f.beside) notes.push('Former saves beside it: ' + f.beside.join(', '));
    if (f.skip) notes.push({ text: historyWhy[f.skip] || 'No history', warn: true });
    else if (f.live && !f.versions && !folderSkip) notes.push('No version yet');
    else if (f.live && !f.versions) notes.push('No history');
    if (f.in_place && !f.skip) notes.push({ text: `Written over in place at ${at(f.saved_at)}: what it had just before that is not kept.`, warn: true });
    const size = document.createElement('span');
    size.className = 'trash-size';
    size.textContent = f.live ? formatBytesHuman(f.size || 0) : '';
    return historyRow(f.name, f.versions ? open : null, notes, size);
  }

  function historyVersionsNote(h) {
    const at = (ms) => new Date(ms).toLocaleDateString();
    const notes = [];
    if (!h.versions.length) notes.push('No version of this file is kept.');
    if (!h.live && h.versions.length) {
      notes.push('The file is not there any more.');
      if (h.leaves_at) notes.push(`All of its versions leave on ${at(h.leaves_at)}, if it does not come back before.`);
      else if (historyState.data.settings.gone_days > 0) notes.push(`All of its versions leave ${historyState.data.settings.gone_days} days after it went, if it does not come back before.`);
    }
    const others = [...new Set(h.versions.map((v) => v.name).filter(Boolean))];
    if (others.length) notes.push(`Versions of ${[h.name, ...others].join(', ')} are in this one list, and the rules about age and space count them as one file.`);
    return notes.join(' ');
  }

  // historyBesideRow is a former save that the program keeps beside the file.
  function historyBesideRow(b) {
    return historyRow('Saved ' + new Date(b.saved_at).toLocaleString(), null, [
      `${formatBytesHuman(b.size)}. This is ${b.name}, an ordinary file beside it: the program keeps its former save there. Open it as it is.`,
    ]);
  }

  function historyRemoveRow(folder, h) {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.textContent = 'Remove the versions of this file';
    btn.addEventListener('click', () => removeHistory(folder, h, btn));
    const li = document.createElement('li');
    li.className = 'history-remove';
    li.append(btn);
    return li;
  }

  function historyVersionRow(v) {
    const at = (ms) => new Date(ms).toLocaleString();
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.textContent = 'Restore a copy';
    btn.addEventListener('click', async () => {
      btn.disabled = true;
      try {
        const r = await api('POST', '/api/history/restore', { id: v.id, zone: -Math.round(new Date(v.saved_at).getTimezoneOffset()) });
        const mount = (state.destMount || '/jfs').replace(/\/+$/, '') + '/';
        const at = r.restored_at.startsWith(mount) ? r.restored_at.slice(mount.length) : r.restored_at;
        historySay('The copy is on the volume at ' + at + (r.folder_gone ? '\nIts own folder is not in the volume any more.' : ''), true);
      } catch (e) {
        historySay('Restore failed: ' + (e.message || e));
      } finally {
        btn.disabled = false;
      }
    });
    return historyRow('Saved ' + at(v.saved_at), null, [
      v.name ? 'Its name was ' + v.name : '',
      formatBytesHuman(v.size) + ', replaced ' + at(v.replaced_at) + (v.who ? ', saved by ' + v.who : ''),
      v.waiting ? 'Still in the trash; the history takes it later' : '',
    ], btn);
  }

  // -------- Maintenance (SLICE 6) --------
  // Five operational levers wrapping juicefs CLI subprocesses. Each
  // card has a Run button; clicking it POSTs to /api/maintenance/{kind}
  // (with kind-specific query params: ?dry_run=true for gc, ?path=…
  // for warmup), then opens an EventSource on /api/maintenance/{kind}/stream
  // for live output. The stream closes itself when the op finishes; we
  // fetch the final snapshot via GET /api/maintenance/{kind} so the
  // state pill reflects done/error.
  const MAINTENANCE_KINDS = ['gc', 'fsck', 'warmup', 'cache-flush', 'compact-meta'];
  const maintenanceState = {
    inited: false,
    streams: new Map(), // kind → EventSource
  };

  function initMaintenanceOnce() {
    if (maintenanceState.inited) return;
    maintenanceState.inited = true;
    MAINTENANCE_KINDS.forEach((kind) => {
      const card = document.querySelector(`.maintenance-card[data-kind="${kind}"]`);
      if (!card) return;
      const runBtn = card.querySelector('[data-action="run"]');
      runBtn.addEventListener('click', () => runMaintenance(kind));
      // Restore the last-known state on first paint so navigating away
      // and back doesn't lose context. 404 is the normal "never ran"
      // case; we swallow it and leave the idle state.
      refreshMaintenanceState(kind).catch(() => {});
    });
    // Inject per-lever scheduling controls (GC/FSCK/compact-meta).
    loadMaintenanceSchedules();
  }

  // ---- per-lever maintenance scheduling ----
  // Cadence buckets the select offers. Each maps to a cron the backend
  // accepts; the backend's recommended_cron is matched to a bucket so we
  // can mark it "(recommended)". These sweeps are optional (JuiceFS
  // auto-cleans the routine equivalents), so Off is a first-class choice.
  const MAINT_CADENCES = [
    { key: 'off', label: 'Off', cron: '' },
    { key: 'weekly', label: 'Weekly', cron: '0 3 * * 0' },
    { key: 'monthly', label: 'Monthly', cron: '0 3 1 * *' },
    { key: 'quarterly', label: 'Quarterly', cron: '0 5 1 1,4,7,10 *' },
  ];
  function maintBucketForCron(cron) {
    const hit = MAINT_CADENCES.find((c) => c.cron && c.cron === cron);
    return hit ? hit.key : 'custom';
  }
  function maintRecommendedBucket(recCron) {
    if (!recCron) return 'monthly';
    if (/\b1,4,7,10\b/.test(recCron)) return 'quarterly';
    if (/\*\s+[0-6]$/.test(recCron)) return 'weekly';
    return 'monthly';
  }

  async function loadMaintenanceSchedules() {
    let res;
    try { res = await api('GET', '/api/maintenance/schedules'); } catch (e) { return; }
    const rows = (res && Array.isArray(res.schedules)) ? res.schedules : [];
    rows.forEach((row) => injectMaintenanceSchedule(row));
  }

  function injectMaintenanceSchedule(row) {
    const card = document.querySelector(`.maintenance-card[data-kind="${row.kind}"]`);
    if (!card) return;
    const controls = card.querySelector('.maintenance-controls');
    if (!controls) return;
    const prior = card.querySelector('.maintenance-schedule');
    if (prior) prior.remove();

    const box = document.createElement('div');
    box.className = 'maintenance-schedule';
    const recBucket = maintRecommendedBucket(row.recommended_cron);
    const curBucket = row.enabled ? maintBucketForCron(row.cron) : 'off';

    const label = document.createElement('label');
    label.className = 'maintenance-schedule-label';
    label.textContent = 'Run automatically: ';
    const sel = document.createElement('select');
    MAINT_CADENCES.forEach((c) => {
      const opt = document.createElement('option');
      opt.value = c.key;
      opt.textContent = c.label + (c.key === recBucket ? ' (recommended)' : '');
      sel.appendChild(opt);
    });
    if (curBucket === 'custom') {
      const opt = document.createElement('option');
      opt.value = 'custom';
      opt.textContent = 'Custom (' + row.cron + ')';
      sel.appendChild(opt);
    }
    sel.value = curBucket;
    label.appendChild(sel);
    box.appendChild(label);

    const advice = document.createElement('p');
    advice.className = 'maintenance-schedule-advice';
    advice.textContent = row.advice || '';
    box.appendChild(advice);

    // When it fires next, in the viewer's own time: the cron runs in the
    // Manager's clock (UTC unless TZ is set), which may not be the viewer's.
    const next = document.createElement('p');
    next.className = 'maintenance-schedule-advice';
    const renderNext = () => {
      let t = '';
      if (row.enabled && row.next_run) {
        t = 'Next run: ' + new Date(row.next_run).toLocaleString();
        if (row.default) t += ' (default schedule)';
      }
      next.textContent = t;
      next.hidden = !t;
    };
    renderNext();
    box.appendChild(next);

    // Last run (started) and last skip (with its reason), when known.
    const hist = [];
    if (row.last_run) hist.push('Last run: ' + new Date(row.last_run).toLocaleString());
    if (row.last_skipped && row.last_skipped > (row.last_run || 0)) {
      hist.push('Last skipped: ' + new Date(row.last_skipped).toLocaleString() +
        (row.last_skip_reason ? ' (' + row.last_skip_reason + ')' : ''));
    }
    if (hist.length) {
      const h = document.createElement('p');
      h.className = 'maintenance-schedule-advice';
      h.textContent = hist.join(' · ');
      box.appendChild(h);
    }

    if (!row.runnable) {
      const warn = document.createElement('p');
      warn.className = 'maintenance-schedule-warn';
      warn.textContent = 'Scheduling is saved, but this op needs the volume metadata URL to run (embedded mode: set JM_OVERVIEW_META).';
      box.appendChild(warn);
    }

    const flash = document.createElement('span');
    flash.className = 'maintenance-schedule-flash';
    flash.hidden = true;
    box.appendChild(flash);

    sel.addEventListener('change', async () => {
      const key = sel.value;
      if (key === 'custom') return;
      const bucket = MAINT_CADENCES.find((c) => c.key === key);
      const enabled = key !== 'off';
      // When turning off, keep the last cadence so the row remembers it.
      const cron = enabled ? bucket.cron : (row.cron || row.recommended_cron);
      try {
        await api('PUT', '/api/maintenance/schedules', { kind: row.kind, cron: cron, enabled: enabled });
        row.enabled = enabled; row.cron = cron; row.default = false; row.next_run = 0;
        renderNext();
        flash.textContent = enabled ? ('Scheduled: ' + bucket.label.toLowerCase()) : 'Schedule off';
        flash.hidden = false;
        // Then redraw from the server, which knows the new next run.
        setTimeout(() => { flash.hidden = true; loadMaintenanceSchedules(); }, 3500);
      } catch (e) {
        flash.textContent = 'Failed: ' + (e.message || e);
        flash.hidden = false;
      }
    });

    controls.insertAdjacentElement('afterend', box);
  }

  async function runMaintenance(kind) {
    const card = document.querySelector(`.maintenance-card[data-kind="${kind}"]`);
    if (!card) return;
    const errEl = card.querySelector('[data-field="error"]');
    errEl.hidden = true;
    errEl.textContent = '';
    const outEl = card.querySelector('[data-field="output"]');
    outEl.textContent = '';
    // Build the kind-specific query string. GC honors the dry-run
    // checkbox; warmup forwards the optional path field. Other kinds
    // take no params.
    const params = new URLSearchParams();
    if (kind === 'gc') {
      const dry = card.querySelector('[data-field="dry-run"]');
      // The server deletes only on an explicit dry_run=false.
      params.set('dry_run', dry && !dry.checked ? 'false' : 'true');
    } else if (kind === 'warmup') {
      const pathInput = card.querySelector('[data-field="path"]');
      const p = (pathInput && pathInput.value || '').trim();
      if (p) params.set('path', p);
    }
    const qs = params.toString();
    const url = `/api/maintenance/${kind}${qs ? '?' + qs : ''}`;
    try {
      const op = await api('POST', url);
      setMaintenanceState(card, op);
      openMaintenanceStream(kind);
    } catch (e) {
      // 409 = same-kind already running. Surface it inline so the
      // user knows to wait rather than mash the button.
      const msg = (e && e.message) ? e.message : String(e);
      errEl.textContent = msg;
      errEl.hidden = false;
    }
  }

  function openMaintenanceStream(kind) {
    // Close any pre-existing stream for this kind (e.g. the user
    // reran while a previous stream was still open).
    const prior = maintenanceState.streams.get(kind);
    if (prior) {
      try { prior.close(); } catch (_) { /* ignore */ }
    }
    // EventSource can't set custom HTTP headers from JS, so we pass
    // the admin key via ?key=... — same shim the /api/jobs/{id}/stream
    // endpoint uses.
    const streamPath = `/api/maintenance/${kind}/stream`;
    const url = state.adminKey
      ? `${BASE}${streamPath}?key=${encodeURIComponent(state.adminKey)}`
      : `${BASE}${streamPath}`;
    const es = new EventSource(url);
    maintenanceState.streams.set(kind, es);
    const card = document.querySelector(`.maintenance-card[data-kind="${kind}"]`);
    const outEl = card.querySelector('[data-field="output"]');
    es.onmessage = (ev) => {
      try {
        const line = JSON.parse(ev.data);
        appendMaintenanceLine(outEl, line);
      } catch (_) {
        // Tolerate non-JSON payloads (shouldn't happen — the server
        // always JSON-encodes — but never let a parse error crash
        // the listener).
      }
    };
    es.onerror = () => {
      // The server closes the stream when the op finishes; the
      // EventSource emits an error in that case. Pull the final
      // snapshot so the state pill flips to done/error.
      es.close();
      maintenanceState.streams.delete(kind);
      refreshMaintenanceState(kind).catch(() => {});
    };
  }

  function appendMaintenanceLine(outEl, line) {
    // Append a line + newline. Trim the head if the on-screen log
    // exceeds the server-side cap so the DOM doesn't grow without
    // bound for a noisy op.
    const cap = 1000;
    const cur = outEl.textContent.split('\n');
    cur.push(line);
    if (cur.length > cap) {
      cur.splice(0, cur.length - cap, '[truncated]');
    }
    outEl.textContent = cur.join('\n');
    // Auto-scroll to bottom so the latest output is visible.
    outEl.scrollTop = outEl.scrollHeight;
  }

  async function refreshMaintenanceState(kind) {
    const card = document.querySelector(`.maintenance-card[data-kind="${kind}"]`);
    if (!card) return;
    try {
      const op = await api('GET', `/api/maintenance/${kind}`);
      setMaintenanceState(card, op);
      // Repaint the output panel with the captured snapshot so the
      // user sees what happened on the previous run.
      const outEl = card.querySelector('[data-field="output"]');
      outEl.textContent = (op.output || []).join('\n');
      outEl.scrollTop = outEl.scrollHeight;
    } catch (_) {
      // 404 = never ran; leave the idle defaults.
    }
  }

  function setMaintenanceState(card, op) {
    const stateEl = card.querySelector('[data-field="state"]');
    stateEl.textContent = op.state || 'idle';
    stateEl.dataset.state = op.state || 'idle';
    const errEl = card.querySelector('[data-field="error"]');
    if (op.error) {
      errEl.textContent = op.error;
      errEl.hidden = false;
    }
  }

  // -------- Destinations (SLICE 4) --------
  // CRUD for encrypted-at-rest remote-endpoint profiles. Form lives
  // in the right column; the saved-profiles list lives in the left
  // column. The kind picker swaps the visible input fields so the
  // form only ever shows kind-relevant credentials.
  //
  // Editing: clicking Edit on a row populates the form with the
  // profile's name/kind; credential values come back as "<set>"
  // placeholders so the user can either RE-ENTER each field (to
  // change it) or leave them blank to keep the existing value.
  // Submitting an edit without re-entering values means the user
  // wanted "no-op" on those fields — we send empty strings, and the
  // backend's validateConfig will reject empty required fields, which
  // is correct: editing forces the operator to re-enter credentials
  // intentionally. (Slice-8's settings tab will add a "decrypt and
  // pre-fill" flow for true edit-in-place.)
  const destState = {
    inited: false,
    list: [],
    editingName: null, // null = creating; string = editing this name
  };

  // Per-kind field specs. Each entry: array of {key, label, type,
  // placeholder, optional}. The order is the display order in the form.
  // Keep keys aligned with destinations.go's validateConfig.
  const DEST_KIND_FIELDS = {
    file: [
      { key: 'path', label: 'Absolute path on the host', type: 'text', placeholder: '/backups/nightly' },
    ],
    s3: [
      { key: 'endpoint',   label: 'Endpoint (https://...)', type: 'text', placeholder: 'https://s3.amazonaws.com' },
      { key: 'bucket',     label: 'Bucket',                 type: 'text', placeholder: 'my-bucket' },
      { key: 'access_key', label: 'Access key',             type: 'text' },
      { key: 'secret_key', label: 'Secret key',             type: 'password' },
      { key: 'region',     label: 'Region (optional)',      type: 'text', optional: true, placeholder: 'us-east-1' },
    ],
    b2: [
      { key: 'endpoint',   label: 'S3 endpoint of the bucket', type: 'text', placeholder: 'https://s3.us-west-002.backblazeb2.com' },
      { key: 'bucket',     label: 'Bucket',                 type: 'text' },
      { key: 'access_key', label: 'Key ID',                 type: 'text' },
      { key: 'secret_key', label: 'Application key',        type: 'password' },
    ],
    sftp: [
      { key: 'host',        label: 'Host',                          type: 'text', placeholder: 'sftp.example.com' },
      { key: 'port',        label: 'Port (default 22)',             type: 'text', optional: true, placeholder: '22' },
      { key: 'user',        label: 'User',                          type: 'text' },
      { key: 'password',    label: 'Password (or use key)',         type: 'password', optional: true },
      { key: 'private_key', label: 'Private key PEM (or password)', type: 'textarea', optional: true },
      { key: 'path',        label: 'Folder (default: juicemount-backup in the login folder)', type: 'text', optional: true, placeholder: '/volume1/backups' },
    ],
    webdav: [
      { key: 'endpoint', label: 'Endpoint URL',          type: 'text', placeholder: 'https://dav.example.com/remote.php/webdav' },
      { key: 'user',     label: 'User (optional)',       type: 'text', optional: true },
      { key: 'password', label: 'Password (optional)',   type: 'password', optional: true },
    ],
    jfs: [
      { key: 'meta_url', label: 'Meta URL (redis://...)', type: 'text', placeholder: 'redis://10.0.0.5:6379/1' },
    ],
  };

  function initDestinationsOnce() {
    if (destState.inited) return;
    destState.inited = true;
    const kindSel = $('#dest-kind');
    kindSel.addEventListener('change', () => renderDestConfigFields(kindSel.value, {}));
    renderDestConfigFields(kindSel.value, {});
    $('#dest-form').addEventListener('submit', (e) => {
      e.preventDefault();
      saveDestination();
    });
    $('#dest-cancel').addEventListener('click', () => cancelDestEdit());
  }

  function renderDestConfigFields(kind, prefill) {
    const wrap = $('#dest-config-fields');
    wrap.innerHTML = '';
    const fields = DEST_KIND_FIELDS[kind] || [];
    for (const f of fields) {
      const lab = document.createElement('label');
      lab.className = 'field';
      const span = document.createElement('span');
      span.textContent = f.label;
      lab.appendChild(span);
      let input;
      if (f.type === 'textarea') {
        input = document.createElement('textarea');
        input.rows = 4;
      } else {
        input = document.createElement('input');
        input.type = f.type === 'password' ? 'password' : 'text';
      }
      input.dataset.configKey = f.key;
      if (f.placeholder) input.placeholder = f.placeholder;
      if (prefill && prefill[f.key]) input.value = prefill[f.key];
      lab.appendChild(input);
      wrap.appendChild(lab);
    }
  }

  async function refreshDestinations() {
    try {
      const data = await api('GET', '/api/destinations');
      destState.list = data.destinations || [];
      renderDestList();
      populateSavedDestDropdown();
    } catch (e) {
      const w = $('#dest-warning');
      w.textContent = e.message || String(e);
      w.hidden = false;
    }
  }

  function renderDestList() {
    const ul = $('#dest-list');
    ul.innerHTML = '';
    if (destState.list.length === 0) {
      const li = document.createElement('li');
      li.className = 'dest-empty-hint';
      li.textContent = 'No destinations configured yet.';
      ul.appendChild(li);
      return;
    }
    for (const d of destState.list) {
      const li = document.createElement('li');
      li.className = 'dest-row';
      const head = document.createElement('div');
      head.className = 'dest-row-head';
      const nm = document.createElement('strong');
      nm.textContent = d.name;
      const kind = document.createElement('span');
      kind.className = 'dest-kind-pill';
      kind.textContent = d.kind;
      head.appendChild(nm);
      head.appendChild(kind);
      if (d.needs_check) {
        // Saved by an older build: syncs and backups to it are refused
        // until its path is checked against the source roots.
        const badge = document.createElement('span');
        badge.className = 'dest-kind-pill';
        badge.textContent = 'needs Test';
        badge.title = 'Run Test (or save again) to check this path against the source roots; syncs and backups to it are refused until then.';
        head.appendChild(badge);
      }
      li.appendChild(head);
      // Show the redacted config keys so the operator sees what's set
      // without revealing values.
      const cfg = document.createElement('div');
      cfg.className = 'dest-row-cfg';
      const keys = Object.keys(d.config || {}).sort();
      cfg.textContent = keys.length ? keys.join(', ') + ' configured' : '(no config)';
      li.appendChild(cfg);
      const actions = document.createElement('div');
      actions.className = 'dest-row-actions';
      const edit = document.createElement('button');
      edit.type = 'button';
      edit.textContent = 'Edit';
      edit.setAttribute('aria-label', `Edit destination ${d.name}`);
      edit.addEventListener('click', () => beginEditDest(d));
      const test = document.createElement('button');
      test.type = 'button';
      test.textContent = 'Test';
      test.setAttribute('aria-label', `Test destination ${d.name}`);
      test.addEventListener('click', () => testDestination(d.name, test));
      const del = document.createElement('button');
      del.type = 'button';
      del.textContent = 'Delete';
      del.setAttribute('aria-label', `Delete destination ${d.name}`);
      del.className = 'danger';
      del.addEventListener('click', () => deleteDestination(d.name));
      actions.appendChild(edit);
      actions.appendChild(test);
      actions.appendChild(del);
      li.appendChild(actions);
      ul.appendChild(li);
    }
  }

  function beginEditDest(d) {
    destState.editingName = d.name;
    $('#dest-form-title').textContent = `Edit destination: ${d.name}`;
    $('#dest-name').value = d.name;
    $('#dest-name').readOnly = true;
    $('#dest-kind').value = d.kind;
    renderDestConfigFields(d.kind, {});
    $('#dest-cancel').hidden = false;
    const hint = $('#dest-flash');
    hint.textContent = 'Re-enter every required field — credentials are not pre-filled (redacted at rest).';
    hint.hidden = false;
  }

  function cancelDestEdit() {
    destState.editingName = null;
    $('#dest-form-title').textContent = 'Add destination';
    $('#dest-name').value = '';
    $('#dest-name').readOnly = false;
    renderDestConfigFields($('#dest-kind').value, {});
    $('#dest-cancel').hidden = true;
    $('#dest-flash').hidden = true;
    $('#dest-error').hidden = true;
  }

  async function saveDestination() {
    const errEl = $('#dest-error');
    const flashEl = $('#dest-flash');
    errEl.hidden = true;
    const name = $('#dest-name').value.trim();
    const kind = $('#dest-kind').value;
    const cfg = {};
    document.querySelectorAll('#dest-config-fields [data-config-key]').forEach((el) => {
      cfg[el.dataset.configKey] = el.value;
    });
    try {
      if (destState.editingName) {
        await api('PUT', `/api/destinations/${encodeURIComponent(destState.editingName)}`, {
          name: destState.editingName, kind, config: cfg,
        });
      } else {
        await api('POST', '/api/destinations', { name, kind, config: cfg });
      }
      cancelDestEdit();
      flashEl.textContent = 'Destination saved.';
      flashEl.hidden = false;
      setTimeout(() => { flashEl.hidden = true; }, 3000);
      await refreshDestinations();
    } catch (e) {
      errEl.textContent = e.message || String(e);
      errEl.hidden = false;
    }
  }

  async function testDestination(name, btn) {
    const orig = btn.textContent;
    btn.disabled = true;
    btn.textContent = 'Testing…';
    // A "host key verified" line from an earlier Test must not outlive a
    // Test that fails, for example after the server's key changed.
    $('#dest-flash').hidden = true;
    const testPath = `/api/destinations/${encodeURIComponent(name)}/test`;
    try {
      let res = await api('POST', testPath);
      // An SFTP destination with no pinned server key: the server was only
      // asked for its key, no credentials were sent. Pin it only after the
      // operator compares the fingerprint with the server's real key.
      if (res && res.host_key_confirmation_required) {
        const trusted = confirm(
          `Destination "${name}": the server presented this ${res.host_key_type || 'SSH'} host key:\n\n` +
          `${res.host_key_fingerprint}\n\n` +
          'Compare it with the key on the server itself (for example, run ssh-keygen -lf on its host key .pub file). ' +
          'Trust this key? Your password or private key is sent only to a server that presents it.');
        if (!trusted) {
          btn.textContent = 'Not trusted';
          setTimeout(() => { btn.textContent = orig; btn.disabled = false; }, 3000);
          return;
        }
        await api('POST', `/api/destinations/${encodeURIComponent(name)}/host-key`, {
          host_key: res.host_key, fingerprint: res.host_key_fingerprint,
        });
        res = await api('POST', testPath);
      }
      if (!res || !res.ok) throw new Error('test did not complete');
      btn.textContent = 'OK';
      // SFTP: a passing test means the server presented the pinned key.
      // Show its fingerprint so the operator sees which key was verified.
      if (res.host_key_fingerprint) {
        const f = $('#dest-flash');
        f.textContent = `${name}: host key verified (${res.host_key_fingerprint}).`;
        f.hidden = false;
      }
      setTimeout(() => { btn.textContent = orig; btn.disabled = false; }, 2000);
    } catch (e) {
      btn.textContent = 'Failed';
      const w = $('#dest-warning');
      w.textContent = `Test ${name}: ${e.message || e}`;
      w.hidden = false;
      setTimeout(() => { btn.textContent = orig; btn.disabled = false; }, 4000);
    }
  }

  async function deleteDestination(name) {
    if (!confirm(`Delete destination "${name}"? This removes the saved profile but does not touch the remote endpoint.`)) {
      return;
    }
    try {
      await api('DELETE', `/api/destinations/${encodeURIComponent(name)}`);
      await refreshDestinations();
    } catch (e) {
      const w = $('#dest-warning');
      w.textContent = e.message || String(e);
      w.hidden = false;
    }
  }

  // populateSavedDestDropdown fills the Migrations-tab "Saved
  // destination" <select> with the current saved profiles. Picking a
  // profile fills the dest-input with "<kind>://<name>" form; the
  // backend recognizes that prefix and resolves the named profile
  // server-side at submission time. (Slice-4 ships the dropdown; the
  // server-side resolve hooks the new ToSyncURI in a follow-up commit
  // once the migration request pipeline is reviewed.)
  function populateSavedDestDropdown() {
    const sel = $('#saved-dest-select');
    if (!sel) return;
    const current = sel.value;
    sel.innerHTML = '';
    const blank = document.createElement('option');
    blank.value = '';
    blank.textContent = '— typed path —';
    sel.appendChild(blank);
    for (const d of destState.list) {
      const opt = document.createElement('option');
      opt.value = `${d.kind}://${d.name}`;
      opt.textContent = `${d.name} (${d.kind})`;
      sel.appendChild(opt);
    }
    // Restore prior selection if still present.
    if (Array.from(sel.options).some((o) => o.value === current)) {
      sel.value = current;
    }
  }

  // Wire the saved-destination dropdown so picking a profile fills
  // the path input with the <scheme>://<name> reference form. The
  // dest input's userEdited flag toggles to true so the source-pick
  // suggester doesn't overwrite the user's deliberate choice.
  document.addEventListener('change', (e) => {
    if (e.target && e.target.id === 'saved-dest-select') {
      const val = e.target.value;
      if (val) {
        const input = $('#dest-input');
        input.value = val;
        input.dataset.userEdited = 'true';
        updateDestPreview();
      }
    }
  });

  // ---------------------------------------------------------------
  // SLICE 5: Backups (cron-scheduled jobs)
  // ---------------------------------------------------------------
  const backupsState = {
    inited: false,
    list: [],
    editingName: null,
  };

  function initBackupsOnce() {
    if (backupsState.inited) return;
    backupsState.inited = true;
    $('#backups-form').addEventListener('submit', (e) => {
      e.preventDefault();
      saveBackup();
    });
    $('#backups-cancel').addEventListener('click', () => cancelBackupEdit());
    // Picking a preset fills the raw cron field — users can still edit
    // afterwards if they want a custom schedule. Empty preset reverts
    // to whatever was in the input previously.
    $('#backups-preset').addEventListener('change', (e) => {
      const presets = {
        'nightly-2am':    '0 2 * * *',
        'weekly-sun-3am': '0 3 * * 0',
        'hourly':         '0 * * * *',
        'every-6-hours':  '0 */6 * * *',
      };
      const v = e.target.value;
      if (v && presets[v]) {
        $('#backups-cron').value = presets[v];
      }
    });
  }

  async function refreshBackups() {
    try {
      // Fetch destinations first so the dropdown is populated whether
      // or not the user has visited the Destinations tab. This is a
      // small extra call but keeps the Backups tab self-contained.
      const dests = await api('GET', '/api/destinations');
      const destList = (dests && dests.destinations) || [];
      populateBackupsDestSelect(destList);

      const data = await api('GET', '/api/schedules');
      backupsState.list = data.schedules || [];
      renderBackupsList();
      // Follow a running backup to its end, so a failure shows by itself.
      clearTimeout(backupsState.timer);
      const running = backupsState.list.some((s) => (s.history || []).some((h) => h.state === 'running'));
      if (running && !$('section[data-tab="backups"]').hidden) {
        backupsState.timer = setTimeout(refreshBackups, 3000);
      }
    } catch (e) {
      const w = $('#backups-warning');
      w.textContent = e.message || String(e);
      w.hidden = false;
    }
  }

  function populateBackupsDestSelect(destList) {
    const sel = $('#backups-destination');
    const current = sel.value;
    sel.innerHTML = '';
    const blank = document.createElement('option');
    blank.value = '';
    blank.textContent = '— pick a destination —';
    sel.appendChild(blank);
    for (const d of destList) {
      const opt = document.createElement('option');
      opt.value = d.name;
      opt.textContent = `${d.name} (${d.kind})`;
      sel.appendChild(opt);
    }
    if (Array.from(sel.options).some((o) => o.value === current)) {
      sel.value = current;
    }
  }

  function renderBackupsList() {
    const ul = $('#backups-list');
    ul.innerHTML = '';
    if (backupsState.list.length === 0) {
      const li = document.createElement('li');
      li.className = 'backups-empty-hint';
      li.textContent = 'No schedules configured yet.';
      ul.appendChild(li);
      return;
    }
    for (const s of backupsState.list) {
      const li = document.createElement('li');
      li.className = 'backups-row';
      if (s.paused) li.classList.add('paused');

      const head = document.createElement('div');
      head.className = 'backups-row-head';
      const nm = document.createElement('strong');
      nm.textContent = s.name;
      head.appendChild(nm);
      const cronPill = document.createElement('code');
      cronPill.className = 'backups-cron-pill';
      cronPill.textContent = s.cron;
      head.appendChild(cronPill);
      if (s.paused) {
        const p = document.createElement('span');
        p.className = 'backups-paused-pill';
        p.textContent = 'paused';
        head.appendChild(p);
      }
      li.appendChild(head);

      const meta = document.createElement('div');
      meta.className = 'backups-row-meta';
      const src = s.source && s.source.path ? s.source.path : '?';
      const dst = s.destination && s.destination.name ? s.destination.name : '?';
      meta.textContent = `${src} → ${dst}`;
      li.appendChild(meta);

      const times = document.createElement('div');
      times.className = 'backups-row-times';
      const states = { done: 'done', error: 'FAILED', canceled: 'stopped', running: 'running' };
      const newest = (s.history || [])[0];
      const last = (s.last_run ? new Date(s.last_run).toLocaleString() : '—') +
        (newest ? ` (${states[newest.state] || newest.state})` : '');
      const next = s.next_run && !s.paused ? new Date(s.next_run).toLocaleString() : '—';
      times.textContent = `last: ${last} · next: ${next}`;
      li.appendChild(times);
      if (newest && newest.error) {
        const err = document.createElement('p');
        err.className = 'error';
        err.textContent = newest.error;
        li.appendChild(err);
      }

      if (s.history && s.history.length) {
        const hist = document.createElement('details');
        hist.className = 'backups-history';
        const sum = document.createElement('summary');
        sum.textContent = `History (${s.history.length})`;
        hist.appendChild(sum);
        const hul = document.createElement('ul');
        for (const h of s.history) {
          const hl = document.createElement('li');
          const when = h.started_at ? new Date(h.started_at).toLocaleString() : '—';
          let txt = `${when} — ${states[h.state] || h.state}`;
          if (h.job_id) txt += ` (job ${h.job_id})`;
          if (h.metadata_dump) txt += ` — metadata: ${h.metadata_dump}`;
          if (h.skipped_links) txt += ` — ${h.skipped_links} link(s) left out: they lead to nothing or outside the source folder`;
          if (h.error) txt += ` — ${h.error}`;
          hl.textContent = txt;
          hul.appendChild(hl);
        }
        hist.appendChild(hul);
        li.appendChild(hist);
      }

      const actions = document.createElement('div');
      actions.className = 'backups-row-actions';
      const edit = document.createElement('button');
      edit.type = 'button';
      edit.textContent = 'Edit';
      edit.setAttribute('aria-label', `Edit backup schedule ${s.name}`);
      edit.addEventListener('click', () => beginEditBackup(s));
      const runNow = document.createElement('button');
      runNow.type = 'button';
      runNow.textContent = 'Run now';
      runNow.setAttribute('aria-label', `Run backup schedule ${s.name} now`);
      runNow.addEventListener('click', () => runBackupNow(s.name, runNow));
      const toggle = document.createElement('button');
      toggle.type = 'button';
      toggle.textContent = s.paused ? 'Resume' : 'Pause';
      toggle.setAttribute('aria-label', `${s.paused ? 'Resume' : 'Pause'} backup schedule ${s.name}`);
      toggle.addEventListener('click', () => togglePauseBackup(s));
      const del = document.createElement('button');
      del.type = 'button';
      del.textContent = 'Delete';
      del.setAttribute('aria-label', `Delete backup schedule ${s.name}`);
      del.className = 'danger';
      del.addEventListener('click', () => deleteBackup(s.name));
      actions.appendChild(edit);
      actions.appendChild(runNow);
      actions.appendChild(toggle);
      actions.appendChild(del);
      li.appendChild(actions);

      ul.appendChild(li);
    }
  }

  function beginEditBackup(s) {
    backupsState.editingName = s.name;
    $('#backups-form-title').textContent = `Edit schedule: ${s.name}`;
    $('#backups-name').value = s.name;
    $('#backups-name').readOnly = true;
    $('#backups-source').value = (s.source && s.source.path) || '';
    $('#backups-direction').value = (s.source && s.source.direction) || 'in';
    $('#backups-destination').value = (s.destination && s.destination.name) || '';
    $('#backups-dest-path').value = (s.destination && s.destination.path) || '';
    $('#backups-cron').value = s.cron || '';
    $('#backups-preset').value = '';
    const opts = s.options || {};
    $('#backups-opt-preserve-structure').checked = !!opts.preserve_structure;
    $('#backups-opt-skip-junk').checked = !!opts.skip_junk;
    $('#backups-opt-dry-run').checked = !!opts.dry_run;
    $('#backups-opt-threads').value = opts.threads || 10;
    $('#backups-retain').value = s.retain_history || 20;
    $('#backups-paused').checked = !!s.paused;
    $('#backups-cancel').hidden = false;
  }

  function cancelBackupEdit() {
    backupsState.editingName = null;
    $('#backups-form-title').textContent = 'Add schedule';
    $('#backups-name').value = '';
    $('#backups-name').readOnly = false;
    $('#backups-source').value = '';
    $('#backups-direction').value = 'out';
    $('#backups-destination').value = '';
    $('#backups-dest-path').value = '';
    $('#backups-cron').value = '';
    $('#backups-preset').value = '';
    $('#backups-opt-preserve-structure').checked = true;
    $('#backups-opt-skip-junk').checked = true;
    $('#backups-opt-dry-run').checked = false;
    $('#backups-opt-threads').value = 10;
    $('#backups-retain').value = 20;
    $('#backups-paused').checked = false;
    $('#backups-cancel').hidden = true;
    $('#backups-error').hidden = true;
    $('#backups-flash').hidden = true;
  }

  async function saveBackup() {
    const errEl = $('#backups-error');
    const flashEl = $('#backups-flash');
    errEl.hidden = true;
    const name = $('#backups-name').value.trim();
    const body = {
      name,
      source: {
        path: $('#backups-source').value.trim(),
        direction: $('#backups-direction').value,
      },
      destination: {
        name: $('#backups-destination').value,
        path: $('#backups-dest-path').value.trim(),
      },
      options: {
        preserve_structure: $('#backups-opt-preserve-structure').checked,
        skip_junk:          $('#backups-opt-skip-junk').checked,
        dry_run:            $('#backups-opt-dry-run').checked,
        threads:            Math.max(1, parseInt($('#backups-opt-threads').value, 10) || 10),
      },
      cron: $('#backups-cron').value.trim(),
      retain_history: Math.max(1, parseInt($('#backups-retain').value, 10) || 20),
      paused: $('#backups-paused').checked,
    };
    try {
      if (backupsState.editingName) {
        await api('PUT', `/api/schedules/${encodeURIComponent(backupsState.editingName)}`, body);
      } else {
        await api('POST', '/api/schedules', body);
      }
      cancelBackupEdit();
      flashEl.textContent = 'Schedule saved.';
      flashEl.hidden = false;
      setTimeout(() => { flashEl.hidden = true; }, 3000);
      await refreshBackups();
    } catch (e) {
      errEl.textContent = e.message || String(e);
      errEl.hidden = false;
    }
  }

  async function runBackupNow(name, btn) {
    const orig = btn.textContent;
    btn.disabled = true;
    btn.textContent = 'Running…';
    try {
      await api('POST', `/api/schedules/${encodeURIComponent(name)}/run`);
      btn.textContent = 'Submitted';
      setTimeout(() => { btn.textContent = orig; btn.disabled = false; refreshBackups(); }, 1500);
    } catch (e) {
      btn.textContent = 'Failed';
      const w = $('#backups-warning');
      w.textContent = `Run ${name}: ${e.message || e}`;
      w.hidden = false;
      setTimeout(() => { btn.textContent = orig; btn.disabled = false; }, 4000);
    }
  }

  async function togglePauseBackup(s) {
    // Send the full body with paused flipped. Preserve every other
    // field so the PUT doesn't drop options/cron/etc.
    const body = {
      name: s.name,
      source: s.source,
      destination: s.destination,
      options: s.options,
      cron: s.cron,
      retain_history: s.retain_history || 20,
      paused: !s.paused,
    };
    try {
      await api('PUT', `/api/schedules/${encodeURIComponent(s.name)}`, body);
      await refreshBackups();
    } catch (e) {
      const w = $('#backups-warning');
      w.textContent = e.message || String(e);
      w.hidden = false;
    }
  }

  async function deleteBackup(name) {
    if (!confirm(`Delete schedule "${name}"? In-flight jobs already submitted by this schedule will continue to run.`)) {
      return;
    }
    try {
      await api('DELETE', `/api/schedules/${encodeURIComponent(name)}`);
      await refreshBackups();
    } catch (e) {
      const w = $('#backups-warning');
      w.textContent = e.message || String(e);
      w.hidden = false;
    }
  }

  // -------- Settings (SLICE 8) --------
  // Wired to GET/PUT /api/settings and POST /api/settings/rotate-admin-key.
  // The rotate flow is the high-risk surface — the backend implements a
  // verify-before-rewrite contract that wrong-old-key returns 401 without
  // touching state. The UI surfaces that contract directly via a typed
  // "current key" prompt.

  let settingsInited = false;
  let lastLoadedSettings = null;

  function initSettingsOnce() {
    if (settingsInited) return;
    settingsInited = true;
    // Apply the persisted theme from localStorage immediately so the page
    // doesn't flash during the GET round-trip. The server-side value
    // overwrites it on first load (server defaults win on fresh boot).
    const cachedTheme = localStorage.getItem('jm-theme');
    if (cachedTheme) applyTheme(cachedTheme);

    $('#settings-save').addEventListener('click', saveSettings);
    $('#settings-revert').addEventListener('click', () => {
      if (lastLoadedSettings) populateSettingsForm(lastLoadedSettings);
    });
    $('#settings-rotate').addEventListener('click', rotateAdminKey);
    // Live-apply the theme so the user sees the change before saving.
    $$('input[name="settings-theme"]').forEach((r) => {
      r.addEventListener('change', () => applyTheme(r.value));
    });
  }

  function applyTheme(theme) {
    // 'system' = let the @media (prefers-color-scheme) rule decide.
    // 'dark' / 'light' = force a data-theme attribute the CSS reads.
    const root = document.documentElement;
    if (theme === 'dark' || theme === 'light') {
      root.setAttribute('data-theme', theme);
    } else {
      root.removeAttribute('data-theme');
    }
    localStorage.setItem('jm-theme', theme);
  }

  async function refreshSettings() {
    try {
      const data = await api('GET', '/api/settings');
      lastLoadedSettings = data;
      populateSettingsForm(data);
      applyTheme(data.theme || 'system');
    } catch (err) {
      const el = $('#settings-error');
      el.textContent = 'Load failed: ' + err.message;
      el.hidden = false;
    }
  }

  function populateSettingsForm(data) {
    const d = data.job_defaults || {};
    $('#settings-preserve-structure').checked = !!d.preserve_structure;
    $('#settings-preserve-times').checked = !!d.preserve_times;
    $('#settings-skip-junk').checked = !!d.skip_junk;
    $('#settings-verify').checked = !!d.verify;
    $('#settings-threads').value = d.threads || 10;
    $('#settings-bw-limit').value = d.bw_limit || 0;
    $('#settings-log-retention').value = data.log_retention_lines || 1000;
    const theme = data.theme || 'system';
    const radio = document.querySelector(`input[name="settings-theme"][value="${theme}"]`);
    if (radio) radio.checked = true;
  }

  function collectSettingsForm() {
    const theme = (document.querySelector('input[name="settings-theme"]:checked') || {}).value || 'system';
    return {
      theme,
      log_retention_lines: Math.max(100, Math.min(10000, parseInt($('#settings-log-retention').value, 10) || 1000)),
      destinations_redacted: true,
      job_defaults: {
        preserve_structure: $('#settings-preserve-structure').checked,
        preserve_times:     $('#settings-preserve-times').checked,
        skip_junk:          $('#settings-skip-junk').checked,
        verify:             $('#settings-verify').checked,
        dry_run:            false,
        threads:            Math.max(1, Math.min(64, parseInt($('#settings-threads').value, 10) || 10)),
        bw_limit:           Math.max(0, parseInt($('#settings-bw-limit').value, 10) || 0),
        excludes:           null,
        includes:           null,
      },
    };
  }

  async function saveSettings() {
    $('#settings-error').hidden = true;
    $('#settings-saved').hidden = true;
    try {
      const body = collectSettingsForm();
      const data = await api('PUT', '/api/settings', body);
      lastLoadedSettings = data;
      populateSettingsForm(data);
      $('#settings-saved').hidden = false;
      setTimeout(() => { $('#settings-saved').hidden = true; }, 2500);
    } catch (err) {
      const el = $('#settings-error');
      el.textContent = 'Save failed: ' + err.message;
      el.hidden = false;
    }
  }

  async function rotateAdminKey() {
    const oldKey = $('#settings-rotate-old').value;
    const newKey = $('#settings-rotate-new').value;
    const newKeyConfirm = $('#settings-rotate-new-confirm').value;
    const status = $('#settings-rotate-status');
    status.hidden = false;
    status.className = 'settings-rotate-status';
    if (!oldKey || !newKey) {
      status.classList.add('error');
      status.textContent = 'Both current and new admin keys are required.';
      return;
    }
    if (newKey !== newKeyConfirm) {
      status.classList.add('error');
      status.textContent = 'New admin key does not match confirmation.';
      return;
    }
    if (newKey === oldKey) {
      status.classList.add('error');
      status.textContent = 'New admin key must differ from the current key.';
      return;
    }
    if (!confirm(
      'Rotate admin key now?\n\n' +
      'This re-encrypts every saved Destination under the new key.\n' +
      'After this succeeds, you MUST update JM_ADMIN_KEY on the container env and restart, ' +
      'otherwise the next restart will fail to decrypt destinations.'
    )) {
      status.hidden = true;
      return;
    }
    try {
      const res = await api('POST', '/api/settings/rotate-admin-key', { old_key: oldKey, new_key: newKey });
      // Wipe the form fields so they don't sit in browser memory.
      $('#settings-rotate-old').value = '';
      $('#settings-rotate-new').value = '';
      $('#settings-rotate-new-confirm').value = '';
      status.classList.add('success');
      const count = (res && typeof res.rotated === 'number') ? res.rotated : 0;
      status.textContent = `Rotated ${count} destination(s). NEXT: update JM_ADMIN_KEY in the container env and restart the juicemount-manager service.`;
    } catch (err) {
      status.classList.add('error');
      if (err.message && err.message.includes('401')) {
        status.textContent = 'Verification failed — the supplied current admin key is incorrect. State file unchanged.';
      } else {
        status.textContent = 'Rotation failed: ' + (err.message || err);
      }
    }
  }

  // -------- Permissions --------
  let permissionsInited = false;
  let lastLoadedDefaultOwner = '';

  function initPermissionsOnce() {
    if (permissionsInited) return;
    permissionsInited = true;
    $('#perm-inspect-btn').addEventListener('click', inspectPermissions);
    $('#perm-inspect-path').addEventListener('keydown', (e) => {
      if (e.key === 'Enter') { e.preventDefault(); inspectPermissions(); }
    });
    $('#perm-fix-confirm').addEventListener('input', (e) => {
      $('#perm-fix-btn').disabled = e.target.value !== 'FIX'; // typed-confirm gate
    });
    $('#perm-fix-btn').addEventListener('click', fixPermissions);
    $('#perm-default-save').addEventListener('click', saveDefaultOwner);
    $('#perm-default-revert').addEventListener('click', () => {
      $('#perm-default-owner').value = lastLoadedDefaultOwner;
    });
  }

  // Render an owner as "uid[:gid]"; gid < 0 means "group unchanged" (chownSpec).
  function fmtOwner(uid, gid) {
    return (gid != null && gid >= 0) ? `${uid}:${gid}` : String(uid);
  }

  function showPermError(msg) { const el = $('#perm-error'); el.textContent = msg; el.hidden = false; }

  async function refreshPermissions() {
    try {
      const d = await api('GET', '/api/permissions/default-owner');
      lastLoadedDefaultOwner = fmtOwner(d.uid, d.gid);
      $('#perm-default-owner').value = lastLoadedDefaultOwner;
      if (d.client_uid != null) $('#perm-client-uid').textContent = String(d.client_uid);
    } catch (err) { showPermError('Load failed: ' + (err.message || err)); }
  }

  async function inspectPermissions() {
    const path = ($('#perm-inspect-path').value || '').trim();
    if (!path) return;
    $('#perm-error').hidden = true;
    try {
      const r = await api('GET', '/api/permissions/inspect?path=' + encodeURIComponent(path));
      $('#perm-inspect-result').hidden = false;
      $('#perm-r-path').textContent = r.path || path;
      const pill = $('#perm-verdict');
      pill.classList.remove('ok', 'warn', 'error');
      if (!r.exists) {
        $('#perm-r-owner').textContent = '—';
        $('#perm-r-mode').textContent = '—';
        $('#perm-r-reason').textContent = 'Path does not exist.';
        pill.textContent = 'Not found'; pill.classList.add('warn');
        return;
      }
      $('#perm-r-owner').textContent = fmtOwner(r.uid, r.gid) + (r.owner_name ? ` (${r.owner_name})` : '');
      $('#perm-r-mode').textContent = `${r.mode_octal || ''} ${r.mode || ''}`.trim() || '—';
      $('#perm-r-reason').textContent = r.reason || '';
      if (r.writable_by_client) { pill.textContent = 'Writable by client'; pill.classList.add('ok'); }
      else { pill.textContent = 'Not writable'; pill.classList.add('error'); }
    } catch (err) { showPermError('Inspect failed: ' + (err.message || err)); }
  }

  async function fixPermissions() {
    const path = ($('#perm-fix-path').value || '').trim();
    const status = $('#perm-fix-status');
    status.hidden = false; status.className = 'settings-rotate-status';
    if (!path) { status.classList.add('error'); status.textContent = 'A path to fix is required.'; return; }
    try {
      const headers = authHeaders();
      headers['X-Confirm-Fix'] = 'yes'; // server-side typed-confirm gate
      const r = await fetch(BASE + '/api/permissions/fix', {
        method: 'POST', headers,
        body: JSON.stringify({ path, recursive: $('#perm-fix-recursive').checked }),
      });
      if (!r.ok) { const m = await r.text(); throw new Error(m.trim() || `${r.status} ${r.statusText}`); }
      const data = await r.json();
      status.classList.add('success');
      status.textContent = data.note || `Fixed ${data.path}.`;
      $('#perm-fix-confirm').value = ''; $('#perm-fix-btn').disabled = true; // require a fresh confirm
    } catch (err) { status.classList.add('error'); status.textContent = 'Fix failed: ' + (err.message || err); }
  }

  async function saveDefaultOwner() {
    const raw = ($('#perm-default-owner').value || '').trim();
    $('#perm-default-saved').hidden = true; $('#perm-error').hidden = true;
    const parts = raw.split(':');
    const uid = parseInt(parts[0], 10) || 0;
    const gid = parts.length > 1 ? (parseInt(parts[1], 10) || 0) : -1; // bare uid → -1 (group unchanged)
    try {
      const d = await api('PUT', '/api/permissions/default-owner', { uid, gid });
      lastLoadedDefaultOwner = fmtOwner(d.uid, d.gid);
      $('#perm-default-owner').value = lastLoadedDefaultOwner;
      $('#perm-default-saved').hidden = false;
      setTimeout(() => { $('#perm-default-saved').hidden = true; }, 2500);
    } catch (err) { showPermError('Save failed: ' + (err.message || err)); }
  }

// ─── JuiceMount Link tab (Tier-2) ────────────────────────────────────────
let linkInitDone = false;
let linkPollTimer = null;

function startLinkPolling() {
  refreshLinkStatus();
  refreshDevices();
  if (!linkPollTimer) {
    linkPollTimer = setInterval(() => {
      refreshLinkStatus();
      refreshDevices();
    }, 5000);
  }
}

function stopLinkPolling() {
  if (linkPollTimer) { clearInterval(linkPollTimer); linkPollTimer = null; }
}

function initLinkOnce() {
  if (linkInitDone) return;
  linkInitDone = true;
  document.getElementById('btn-pair')?.addEventListener('click', async () => {
    const btn = document.getElementById('btn-pair');
    btn.disabled = true; btn.textContent = 'Generating…';
    try {
      const res = await api('POST', '/api/net/pair');
      if (res.ok && res.code) {
        document.getElementById('pair-code').textContent = res.code + '\nserver: ' + res.server_url;
        document.getElementById('pair-result').style.display = 'block';
        setTimeout(refreshDevices, 30000); // check for new node after code window
      } else {
        document.getElementById('pair-code').textContent = 'Error: ' + (res.error || 'unknown');
        document.getElementById('pair-result').style.display = 'block';
      }
    } catch (e) {
      document.getElementById('pair-code').textContent = 'Error: ' + e.message;
      document.getElementById('pair-result').style.display = 'block';
    }
    btn.disabled = false; btn.textContent = 'Generate Pairing Code';
  });

  document.getElementById('btn-refresh-devices')?.addEventListener('click', refreshDevices);
}

async function refreshLinkStatus() {
  try {
    const st = await api('GET', '/api/net/link');
    const status = document.getElementById('link-status');
    const ready = !!(st.data_plane_ready && st.remote_ready);
    status.classList.toggle('online', ready);
    status.classList.toggle('offline', !ready);
    document.getElementById('link-enabled').textContent = ready
      ? 'Server-side Link path ready'
      : (st.lan_only ? 'Link is LAN-only; remote cold start unavailable'
        : (st.enabled ? 'Link control plane ready; server path degraded' : 'Link not configured'));
    const detail = document.getElementById('link-status-detail');
    if (detail) detail.textContent = ready
      ? ('Server coordination, active NAS route, Redis, and object storage verified · run Apply & Test on the Mac to verify the client path · ' + (st.server_url || 'online'))
      : (st.error || 'Enable Headscale and set the external Link server URL on the Manager container.');
    document.getElementById('link-pair').style.display = st.enabled ? 'block' : 'none';
    document.getElementById('link-devices').style.display = st.enabled ? 'block' : 'none';
  } catch {
    document.getElementById('link-enabled').textContent = 'Link status unreachable';
    document.getElementById('link-status')?.classList.add('offline');
  }
}

async function refreshDevices() {
  try {
    const res = await api('GET', '/api/net/paired');
    const body = document.getElementById('devices-body');
    body.innerHTML = '';
    // Parse the raw `headscale nodes list` table. Column order varies
    // between headscale versions, so locate each field by its header
    // name instead of fixed positions.
    const lines = (res.raw || '').split('\n').map(l => l.replace(/\x1b\[[0-9;]*m/g, ''));
    const hdrIdx = lines.findIndex(l => l.includes('Hostname') && l.includes('|'));
    if (hdrIdx === -1) return;
    const headers = lines[hdrIdx].split('|').map(c => c.trim().toLowerCase());
    const colOf = (name) => headers.indexOf(name);
    for (const line of lines.slice(hdrIdx + 1)) {
      if (!line.includes('|') || line.includes('---')) continue;
      const cells = line.split('|').map(c => c.trim());
      if (cells.length < headers.length) continue; // wrapped-cell continuation row
      const id = cells[colOf('id')] || '';
      const hostname = cells[colOf('hostname')] || cells[colOf('name')] || '';
      if (!id && !hostname) continue;
      const ips = cells[colOf('ip addresses')] || '';
      const connected = (cells[colOf('connected')] || '').toLowerCase();
      const lastSeen = cells[colOf('last seen')] || '';
      const tr = document.createElement('tr');
      const values = [hostname, ips, connected.includes('online') ? 'Online' : 'Offline', lastSeen];
      values.forEach((value, idx) => {
        const td = document.createElement('td');
        td.textContent = value;
        if (idx === 2) td.className = connected.includes('online') ? 'link-node-online' : 'link-node-offline';
        tr.appendChild(td);
      });
      const actions = document.createElement('td');
      const revoke = document.createElement('button');
      revoke.type = 'button'; revoke.className = 'btn btn-sm'; revoke.textContent = 'Revoke';
      revoke.setAttribute('aria-label', `Revoke remote access for ${hostname || id}`);
      revoke.addEventListener('click', () => revokeNode(id));
      actions.appendChild(revoke); tr.appendChild(actions);
      body.appendChild(tr);
    }
  } catch { /* silent */ }
}

async function revokeNode(id) {
  if (!confirm('Revoke this device? It will lose remote access immediately.')) return;
  await api('POST', '/api/net/revoke?id=' + id);
  refreshDevices();
}

function escHtml(s) { const d = document.createElement('div'); d.textContent = s; return d.innerHTML; }

// Lazy-init hook: called by showTab when link tab activates

  // ==== FARM NODE CONFIG (FARM-NODE-CONFIG spec) ====
  // The manager owns worker settings: GET /api/farm/config + /api/farm/workers
  // render live state; PUT saves a patch that workers apply on their next loop
  // tick. All wire values go through textContent — no innerHTML.
  let farmConfigInited = false;
	let farmWorkerControlInFlight = false;

  function initFarmConfigOnce() {
    if (farmConfigInited) return;
    farmConfigInited = true;
    const form = document.getElementById('farm-config-form');
    if (form) form.addEventListener('submit', onFarmConfigSave);
		const enrollment = document.getElementById('farm-enrollment-form');
		if (enrollment) enrollment.addEventListener('submit', onFarmEnrollment);
		document.querySelectorAll('[data-copy-target]').forEach((button) => {
			button.addEventListener('click', () => copyFarmCommand(button.dataset.copyTarget, button));
		});
  }

  async function loadFarmWorkers() {
    const list = document.getElementById('farm-workers-list');
    if (!list) return;
		// Keep the live status/button nodes attached while a lifecycle action is
		// awaiting acknowledgement. The normal five-second poll resumes as soon
		// as the action reaches a truthful terminal UI state.
		if (farmWorkerControlInFlight) return;
    let res;
    try { res = await api('GET', '/api/farm/workers'); } catch (e) { return; }
    if (!res || !res.available) { list.textContent = ''; return; }
    list.innerHTML = '';
    const ws = Array.isArray(res.workers) ? res.workers : [];
    if (ws.length === 0) {
      const p = document.createElement('p');
      p.className = 'farm-config-hint';
      p.textContent = 'No farm nodes are online right now.';
      list.appendChild(p);
      return;
    }
		for (const w of ws) {
			const row = document.createElement('div');
			row.className = 'farm-worker-row farm-worker-card';
			const head = document.createElement('div');
			head.className = 'farm-worker-head';
			const name = document.createElement('strong');
			name.textContent = w.name || ('worker ' + (w.id || '').slice(0, 8));
			head.appendChild(name);
			const role = document.createElement('span');
			role.className = 'farm-worker-role ' + (w.role || 'legacy');
			role.textContent = (w.role || 'legacy') + ' node';
			head.appendChild(role);
			const state = document.createElement('span');
			state.className = 'farm-worker-state ' + (w.state || 'idle');
			state.textContent = ({
				'waiting-storage-permit': 'waiting for NAS capacity proof',
			})[w.state] || w.state || (w.current_job ? 'working' : 'idle');
			head.appendChild(state);
			if (w.build_commit) {
				const build = document.createElement('span');
				build.className = 'farm-worker-build';
				build.textContent = (w.build_version ? ('v' + w.build_version + ' · ') : '') + String(w.build_commit).slice(0, 7);
				build.title = 'Worker artifact commit ' + w.build_commit;
				head.appendChild(build);
			}
			row.appendChild(head);

			const route = document.createElement('p');
			route.className = 'farm-worker-route';
			const encoders = Array.isArray(w.encoders) ? w.encoders : [];
			const transcript = (Array.isArray(w.transcript_backends) ? w.transcript_backends : []).filter((v) => v !== 'cpu');
			route.textContent = encoders.length
				? ('Verified video: ' + encoders.join(' · '))
				: 'Metadata and CPU fallback lane';
			if (transcript.length) route.textContent += '  /  AI: ' + transcript.join(' · ');
			row.appendChild(route);
			const decodeLimits = w.decode_limits && typeof w.decode_limits === 'object' ? w.decode_limits : {};
			const limitLabels = Object.keys(decodeLimits).sort().map((decoder) => {
				const limit = decodeLimits[decoder] || {};
				const width = Number(limit.max_width || 0);
				const height = Number(limit.max_height || 0);
				return width > 0 && height > 0 ? `${decoder} ≤ ${width}×${height}` : '';
			}).filter(Boolean);
			if (limitLabels.length) {
				const limits = document.createElement('p');
				limits.className = 'farm-worker-route';
				limits.textContent = 'Measured decode: ' + limitLabels.join(' · ');
				row.appendChild(limits);
			}

			const bench = w.benchmarks || {};
			const metrics = document.createElement('div');
			metrics.className = 'farm-worker-metrics';
			const metric = (label, value) => {
				const box = document.createElement('span');
				const val = document.createElement('strong'); val.textContent = value;
				const key = document.createElement('em'); key.textContent = label;
				box.appendChild(val); box.appendChild(key); metrics.appendChild(box);
			};
			if (Number(bench.encode_fps) > 0) metric('encode fps', Number(bench.encode_fps).toFixed(1));
			if (Number(bench.decode_fps) > 0) metric('decode fps', Number(bench.decode_fps).toFixed(1));
			if (Number(bench.access_mbps) > 0) metric('mount MB/s', Number(bench.access_mbps).toFixed(1));
			if (Number(bench.transcript_x_realtime) > 0) metric('AI × realtime', Number(bench.transcript_x_realtime).toFixed(2));
			if (Number(bench.jobs_completed) > 0) metric('jobs observed', Number(bench.jobs_completed).toLocaleString());
			if (metrics.childNodes.length) row.appendChild(metrics);
			if (w.current_activity || w.current_job) {
				const current = document.createElement('p');
				current.className = 'farm-worker-current';
				const activity = w.current_activity || { id: w.current_job };
				const parts = ['Current job ' + (activity.id || w.current_job)];
				if (activity.kind) parts.push(activity.kind);
				if (activity.stage) parts.push(activity.stage);
				if (Number.isFinite(Number(activity.pct))) parts.push(Math.max(0, Math.min(100, Number(activity.pct))) + '%');
				current.textContent = parts.join(' · ');
				row.appendChild(current);
				if (activity.path) {
					const currentPath = document.createElement('p');
					currentPath.className = 'farm-worker-current-path';
					currentPath.textContent = activity.path;
					row.appendChild(currentPath);
				}
			}
			if (w.config_revision) {
        const rev = document.createElement('span');
        rev.className = 'farm-worker-rev';
        rev.textContent = 'config r' + w.config_revision;
        row.appendChild(rev);
      }
      if (Array.isArray(w.pending_restart) && w.pending_restart.length) {
        const badge = document.createElement('span');
        badge.className = 'farm-worker-badge';
        badge.title = 'Applied after the node container restarts';
        badge.textContent = 'needs restart: ' + w.pending_restart.join(', ');
				row.appendChild(badge);
			}
			if (bench.probe_error) {
				const warning = document.createElement('p');
				warning.className = 'farm-worker-probe-error';
				warning.textContent = bench.probe_error;
				row.appendChild(warning);
			}
			const nodeName = String(w.name || '').trim();
			const configuredHolds = farmControlState.node_holds;
			const nodeHeld = configuredHolds && configuredHolds.known &&
				Array.isArray(configuredHolds.nodes) && configuredHolds.nodes.some((hold) => hold.name === nodeName);
			const actions = document.createElement('div');
			actions.className = 'farm-worker-actions';
			const actionStatus = document.createElement('span');
			actionStatus.className = 'farm-worker-action-status';
			actionStatus.setAttribute('role', 'status');
			if (nodeName) {
				const disabled = w.state === 'disabled';
				const lifecycleButtons = [];
				if (disabled) {
					const legacyEnable = document.createElement('button');
					legacyEnable.type = 'button';
					legacyEnable.className = 'btn btn-sm';
					legacyEnable.textContent = 'Enable legacy node';
					legacyEnable.title = 'Clears the pre-0.5 emergency-disable flag.';
					legacyEnable.addEventListener('click', () => controlFarmWorker(nodeName, w.id || '', 'enable', actionStatus, [legacyEnable]));
					lifecycleButtons.push(legacyEnable);
					actions.appendChild(legacyEnable);
				} else if (w.state === 'paused' || w.state === 'draining' || nodeHeld) {
					const resume = farmNodeActionButton(nodeName, 'resume', 'Resume node', actionStatus, lifecycleButtons);
					lifecycleButtons.push(resume);
					actions.appendChild(resume);
				} else {
					const pause = farmNodeActionButton(nodeName, 'pause', 'Pause node', actionStatus, lifecycleButtons);
					const drain = farmNodeActionButton(nodeName, 'drain', 'Drain node', actionStatus, lifecycleButtons);
					lifecycleButtons.push(pause, drain);
					actions.appendChild(pause);
					actions.appendChild(drain);
				}

				const restart = document.createElement('button');
				restart.type = 'button';
				restart.className = 'btn btn-sm';
				restart.textContent = 'Restart worker';
				restart.setAttribute('aria-label', `Restart farm node ${nodeName}`);
				restart.disabled = disabled;
				restart.title = disabled ? 'Enable the node before requesting a restart' : 'Acknowledged by the worker before its durable claim is released';
				restart.addEventListener('click', () => controlFarmWorker(nodeName, w.id || '', 'restart', actionStatus, [...lifecycleButtons, restart]));
				actions.appendChild(restart);
			} else {
				actionStatus.textContent = 'Set a stable worker name to enable lifecycle controls.';
			}
			actions.appendChild(actionStatus);
			row.appendChild(actions);
			if (nodeName) row.appendChild(farmWorkerLogDetails(nodeName));
			list.appendChild(row);
    }
  }

	function farmNodeActionButton(name, action, label, status, buttonGroup) {
		const button = document.createElement('button');
		button.type = 'button';
		button.className = 'btn btn-sm';
		button.textContent = label;
		button.title = action === 'drain'
			? 'Finish current work, then stop claiming new jobs.'
			: action === 'pause' ? 'Stop claiming new jobs immediately; current work continues.' : 'Allow this node to claim work again.';
		button.addEventListener('click', () => controlFarmNode(name, action, status, buttonGroup));
		return button;
	}

	async function controlFarmNode(name, action, status, buttons) {
		farmWorkerControlInFlight = true;
		buttons.forEach((button) => { button.disabled = true; });
		status.classList.remove('ok', 'error');
		status.textContent = action === 'drain' ? 'Requesting drain…' : `${action === 'pause' ? 'Pausing' : 'Resuming'}…`;
		try {
			const result = await api('POST', '/api/farm/node/' + encodeURIComponent(name) + '/' + action);
			status.classList.add('ok');
			status.textContent = action === 'drain'
				? 'Drain requested; active work may finish before the node stands by.'
				: `${action === 'pause' ? 'Pause' : 'Resume'} applied in config r${result.revision}.`;
			await loadFarmJobs();
		} catch (error) {
			status.classList.add('error');
			status.textContent = error && error.message ? error.message : String(error);
		} finally {
			buttons.forEach((button) => { button.disabled = false; });
			farmWorkerControlInFlight = false;
			setTimeout(loadFarmWorkers, 600);
		}
	}

	function farmWorkerLogDetails(name) {
		const details = document.createElement('details');
		details.className = 'farm-worker-log';
		const summary = document.createElement('summary');
		summary.textContent = 'Worker log · latest 200 lines';
		const pre = document.createElement('pre');
		pre.textContent = 'Open to load the live bounded tail.';
		details.appendChild(summary);
		details.appendChild(pre);
		let loaded = false;
		details.addEventListener('toggle', async () => {
			if (!details.open || loaded) return;
			pre.textContent = 'Loading…';
			try {
				const result = await api('GET', '/api/farm/node/' + encodeURIComponent(name) + '/log');
				const lines = Array.isArray(result.lines) ? result.lines : [];
				pre.textContent = lines.length
					? lines.map((entry) => `${entry.at || ''} ${entry.line || ''}`.trim()).join('\n')
					: 'No worker log lines have been published yet.';
				loaded = true;
			} catch (error) {
				pre.textContent = 'Log unavailable: ' + (error && error.message ? error.message : String(error));
			}
		});
		return details;
	}

	async function controlFarmWorker(name, previousID, action, status, buttons) {
		const prompt = action === 'restart'
			? `Restart ${name}? Active work will return to its durable queue before the replacement process claims it.`
			: `${action === 'disable' ? 'Disable' : 'Enable'} ${name}?`;
		if (!confirm(prompt)) return;
		farmWorkerControlInFlight = true;
		buttons.forEach((button) => { button.disabled = true; });
		status.classList.remove('ok', 'error');
		status.textContent = action === 'restart' ? 'Requesting restart…' : `${action === 'disable' ? 'Disabling' : 'Enabling'}…`;
		try {
			const result = await api('POST', '/api/farm/workers/control', { name, action });
			status.classList.add('ok');
			status.textContent = result.note || `${action} accepted`;
			if (action === 'restart' && result.command && result.command.id) {
				let acknowledged = false;
				for (let attempt = 0; attempt < 12; attempt += 1) {
					await new Promise((resolve) => setTimeout(resolve, 1000));
					const ack = await api('GET', '/api/farm/workers/control?command_id=' + encodeURIComponent(result.command.id));
					if (ack.command && ack.command.state === 'acknowledged') {
						status.textContent = 'Restart acknowledged · waiting for a fresh heartbeat';
						acknowledged = true;
						break;
					}
				}
				if (!acknowledged) {
					status.classList.remove('ok');
					status.classList.add('error');
					status.textContent = 'Restart was requested, but the node did not acknowledge it within 12 seconds.';
				} else {
					await waitForFarmWorkerReplacement(name, previousID, status);
				}
			}
		} catch (error) {
			status.classList.add('error');
			status.textContent = error && error.message ? error.message : String(error);
		} finally {
			buttons.forEach((button) => { button.disabled = false; });
			farmWorkerControlInFlight = false;
			loadFarmWorkers();
		}
	}

	async function waitForFarmWorkerReplacement(name, previousID, status) {
		const deadline = Date.now() + 45000;
		while (Date.now() < deadline) {
			await new Promise((resolve) => setTimeout(resolve, 1500));
			let snapshot;
			try {
				snapshot = await api('GET', '/api/farm/workers');
			} catch (_) {
				continue;
			}
			const matches = Array.isArray(snapshot && snapshot.workers)
				? snapshot.workers.filter((worker) => worker && worker.name === name)
				: [];
			if (matches.length === 1 && matches[0].id && matches[0].id !== previousID) {
				status.classList.remove('error');
				status.classList.add('ok');
				status.textContent = 'Restart verified · fresh heartbeat online';
				return true;
			}
		}
		status.classList.remove('ok');
		status.classList.add('error');
		status.textContent = 'Restart was acknowledged, but no replacement heartbeat appeared within 45 seconds.';
		return false;
	}

	async function onFarmEnrollment(event) {
		event.preventDefault();
		const button = document.getElementById('farm-enroll-create');
		const status = document.getElementById('farm-enroll-status');
		const result = document.getElementById('farm-enrollment-result');
		const name = document.getElementById('farm-enroll-name').value.trim().toLowerCase();
		const role = document.getElementById('farm-enroll-role').value;
		const statePath = document.getElementById('farm-enroll-state').value.trim();
		const cachePath = document.getElementById('farm-enroll-cache').value.trim();
		button.disabled = true;
		status.classList.remove('ok', 'error');
		status.textContent = 'Preparing a no-store install plan…';
		result.hidden = true;
		try {
			const response = await api('POST', '/api/farm/enrollment', {
				name, role, state_path: statePath, cache_path: cachePath,
				remote: document.getElementById('farm-enroll-remote').checked,
			});
			const plan = response.plan || {};
			document.getElementById('farm-enroll-plan-title').textContent = `${plan.name || name} · ${plan.role || role} node`;
			document.getElementById('farm-enroll-plan-commit').textContent = plan.expected_commit ? String(plan.expected_commit).slice(0, 12) : 'unversioned';
			document.getElementById('farm-enroll-plan-commit').title = plan.expected_commit || '';
			document.getElementById('farm-enroll-prepare-command').textContent = plan.prepare_command || '';
			document.getElementById('farm-enroll-docker-command').textContent = plan.docker_command || '';
			document.getElementById('farm-enroll-recovery-unit').textContent = plan.recovery_unit || '';
			document.getElementById('farm-enroll-recovery-command').textContent = plan.recovery_command || '';
			const linkRow = document.getElementById('farm-enroll-link-row');
			linkRow.hidden = !plan.link_command;
			document.getElementById('farm-enroll-link-command').textContent = plan.link_command || '';
			const checks = document.getElementById('farm-enroll-checks');
			checks.replaceChildren();
			(plan.checks || []).forEach((text) => {
				const item = document.createElement('li');
				item.textContent = text;
				checks.appendChild(item);
			});
			result.hidden = false;
			status.classList.add('ok');
			status.textContent = 'Plan ready. Verify each command before running it on the node.';
		} catch (error) {
			status.classList.add('error');
			status.textContent = error && error.message ? error.message : String(error);
		} finally {
			button.disabled = false;
		}
	}

	async function copyFarmCommand(targetID, button) {
		const source = document.getElementById(targetID);
		if (!source) return;
		const text = source.textContent || '';
		try {
			if (navigator.clipboard && navigator.clipboard.writeText) {
				await navigator.clipboard.writeText(text);
			} else {
				const area = document.createElement('textarea');
				area.value = text; area.setAttribute('readonly', ''); area.style.position = 'fixed'; area.style.opacity = '0';
				document.body.appendChild(area); area.select(); document.execCommand('copy'); area.remove();
			}
			const prior = button.textContent;
			button.textContent = 'Copied';
			setTimeout(() => { button.textContent = prior; }, 1200);
		} catch {
			button.textContent = 'Copy failed';
			setTimeout(() => { button.textContent = 'Copy'; }, 1600);
		}
	}

  async function onFarmConfigSave(ev) {
    ev.preventDefault();
    const status = document.getElementById('farm-config-status');
    const setMsg = (t, ok) => { if (status) { status.textContent = t; status.classList.toggle('ok', !!ok); } };
    const num = (id) => { const v = document.getElementById(id).value.trim(); return v === '' ? null : Number(v); };
    const str = (id) => document.getElementById(id).value.trim();
    const patch = {};
    const pairs = [['crf', num('cfg-crf')], ['workers', num('cfg-workers')],
                   ['proxy_workers', num('cfg-proxy-workers')], ['ffmpeg_threads', num('cfg-ffmpeg-threads')]];
    for (const [k, v] of pairs) if (v !== null && !Number.isNaN(v)) patch[k] = v;
    for (const [id, key] of [['cfg-model', 'model'], ['cfg-device', 'transcript_device'],
                             ['cfg-vcodec', 'vcodec'], ['cfg-preset', 'preset']]) {
      const v = str(id);
      if (v !== '') patch[key] = v;
    }
    if (Object.keys(patch).length === 0) { setMsg('Nothing to save — fill in at least one field.', false); return; }
    const node = str('farm-config-node').toLowerCase().replace(/[^a-z0-9_-]/g, '');
    const body = node ? { overrides: { [node]: patch } } : { defaults: patch };
    setMsg('Saving…', false);
    try {
      const res = await api('PUT', '/api/farm/config', body);
      setMsg(res && res.ok ? 'Saved — revision r' + res.revision + '. Nodes pick it up within ~5 seconds.' : 'Save failed.', !!(res && res.ok));
      loadFarmWorkers();
    } catch (e) {
      setMsg('Save failed: ' + (e && e.message ? e.message : e), false);
    }
  }

  // -------- Boot --------
  const authKeyButton = $('#auth-key-button');
  if (authKeyButton) {
    authKeyButton.addEventListener('click', async () => {
      authPromptDeclined = false;
      const key = await requestAdminKey({ force: true });
      if (!key) return;
      storeAdminKey(key);
      // Re-run every lazy initializer cleanly after an explicit key change.
      // This also clears any visible initialization errors from the old key.
      location.reload();
    });
  }

  // Keep this after every top-level `let`/`const` initializer. A deep link such
  // as #/farm immediately calls the tab's lazy initializer; booting earlier
  // would hit the temporal dead zone for state declared later in this file.
  route();
})();
