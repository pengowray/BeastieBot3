// Wiring for the Taxa-grouping and Rules-editor cards.
// Talks to /api/grouping/*, /api/rules*, /api/rules-draft/* directly. Jobs (generate-lists) start
// through window.Beastie.enqueue, published by app.js, so they open in the job panel at the bottom
// of the window the same way as jobs started from the Run command page.

(function () {
  const $ = (sel) => document.querySelector(sel);
  const esc = (s) => String(s).replace(/[&<>]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' }[c]));

  // An endpoint's {error, hint} as one line of text: "error. hint".
  function errorWithHint(data) {
    const error = String(data.error || '').trim();
    const hint = String(data.hint || '').trim();
    if (!hint) return error;
    if (!error) return hint;
    return /[.!?]$/.test(error) ? `${error} ${hint}` : `${error}. ${hint}`;
  }

  async function getJson(url) {
    const res = await fetch(url);
    if (!res.ok) {
      // The endpoints answer failures with JSON {error, hint}; show that text, not the raw JSON body.
      const text = await res.text().catch(() => '');
      let message = '';
      try {
        const data = JSON.parse(text);
        if (data && typeof data === 'object') message = errorWithHint(data);
      } catch { /* not JSON: use the raw text */ }
      throw new Error(message || text || `${res.status} ${res.statusText}`.trim());
    }
    return res.json();
  }
  async function postJson(url, body) {
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body || {}),
    });
    const data = await res.json().catch(() => ({}));
    return { ok: res.ok, status: res.status, data };
  }

  // --config and --rules pointing generate-lists at the SOURCE rules/ tree, so edits applied from the
  // draft take effect without a rebuild. Empty when only the build-output copy was found (the command
  // then reads that copy, its default).
  async function sourceRulesArgs() {
    const loc = await getJson('/api/rules/locations').catch(() => null);
    if (!loc || loc.isBuildOutputFallback) return [];
    return ['--config', loc.sourceRulesDir + '/wikipedia-lists.yml', '--rules', loc.sourceRulesDir + '/rules-list.txt'];
  }

  // Starts `wikipedia generate-lists` with the given args through app.js, which opens the job in the
  // job panel at the bottom of the window. Shows startedText through setMsg when the job was queued;
  // when it was not, the job panel shows the error.
  async function startGenerateLists(args, setMsg, startedText) {
    const B = window.Beastie;
    if (!B || !B.enqueue) {
      setMsg('Could not start generate-lists: the page did not finish loading. Reload the page.');
      return;
    }
    const job = await B.enqueue('wikipedia generate-lists', args);
    setMsg(job ? startedText : 'Could not start generate-lists. The job panel at the bottom of the window shows the error.');
  }

  // ===================== Taxa grouping =====================

  let lastCounts = null;

  // Sets the status line under the Taxa grouping controls and the warnings list below it. Every
  // update replaces both, so warnings from "Save sub-groups" are cleared by the next "Show counts".
  function setGrpMsg(text, warnings = []) {
    $('#grp-msg').textContent = text;
    const list = $('#grp-warnings');
    if (!list) return;
    list.innerHTML = '';
    for (const w of warnings) {
      const li = document.createElement('li');
      li.textContent = `Warning: ${w}`;
      list.appendChild(li);
    }
    list.hidden = warnings.length === 0;
  }

  async function loadGroups() {
    try {
      const { groups } = await getJson('/api/grouping/groups');
      const sel = $('#grp-parent');
      sel.innerHTML = '';
      for (const g of groups) {
        const opt = document.createElement('option');
        opt.value = g.name;
        opt.textContent = g.displayName + (g.isParent ? ' (parent)' : '');
        sel.appendChild(opt);
      }
    } catch (e) {
      setGrpMsg('Failed to load groups: ' + e.message);
    }
  }

  // Deep-link entry point: select a group and show its counts + impact/knobs panel. Called by the
  // Wikitext-outputs "split/join" links via window.BeastieGrouping.focus(group).
  async function focusGroup(groupId) {
    const sel = $('#grp-parent');
    if (!sel) return;
    if (!sel.options.length) await loadGroups();
    if (groupId && Array.from(sel.options).some((o) => o.value === groupId)) {
      sel.value = groupId;
    } else if (groupId) {
      setGrpMsg(`Group '${groupId}' is not a configured taxa group.`);
      return;
    }
    await loadCounts();
  }

  // Bumped by each "Show counts": a response that arrives after a later request started is dropped, so
  // a slow earlier load can't replace the table (and lastCounts) for the group now selected.
  let countsRequest = 0;

  async function loadCounts() {
    const group = $('#grp-parent').value;
    const rank = $('#grp-rank').value;
    const request = ++countsRequest;
    setGrpMsg('Loading counts…');
    try {
      const data = await getJson(`/api/grouping/children-counts?group=${encodeURIComponent(group)}&childRank=${encodeURIComponent(rank)}`);
      if (request !== countsRequest) return;
      lastCounts = data;
      renderCounts(data);
      // "Save sub-groups" only acts on rows with a tickbox, so it is hidden when the table has none.
      const tickable = data.rows.filter((r) => isTickable(r, data.group)).length;
      $('#grp-save').hidden = tickable === 0;
      const subTaxa = data.rows.length === 1 ? 'sub-taxon' : 'sub-taxa';
      let msg = `'${data.group}' by ${data.childRank}: ${data.rows.length.toLocaleString()} ${subTaxa}, `
        + `${data.grandTotal.toLocaleString()} species.`;
      if (tickable) {
        msg += ` To change the sub-groups of '${data.group}', tick or untick rows, then click "Save sub-groups".`;
      }
      setGrpMsg(msg);
      loadImpact(group, rank);
    } catch (e) {
      if (request !== countsRequest) return;
      setGrpMsg('Counts not loaded: ' + e.message);
    }
  }

  // A row gets a tickbox when its sub-taxon has a taxa group, other than the Parent itself (e.g. MAMMALIA
  // under mammals at rank class): a group can't be its own sub-group.
  function isTickable(row, parentGroup) {
    return !!row.existingGroup && row.existingGroup !== parentGroup;
  }

  // Counts-only page-size impact for the selected group (GET /api/lists/impact). Shows the cost of
  // combining categories vs separate pages, and which sub-pages would bust the group's size budget.
  // `candidateBudget` (optional) re-runs the verdicts against a what-if budget without saving anything.
  // The group's own size budget from the last load without a what-if budget, keyed by group, so the
  // heading and the "Set budget" placeholder still show it while a what-if budget is previewed.
  const ruleBudgets = {};
  // The group and child rank the impact panel was loaded for. The panel's buttons act on these, not on
  // the Parent and Child rank selects, which may have changed since "Show counts".
  let impactFor = null;
  // Bumped by each impact load, so only the latest response is rendered: a slower earlier one would
  // otherwise show another group's panel while its buttons act on impactFor.
  let impactRequest = 0;

  async function loadImpact(group, rank, candidateBudget) {
    const el = $('#grp-impact');
    if (!el) return;
    impactFor = { group, rank };
    const request = ++impactRequest;
    el.innerHTML = '<p class="muted small">Estimating list page sizes…</p>';
    try {
      let url = `/api/lists/impact?group=${encodeURIComponent(group)}&splitRank=${encodeURIComponent(rank)}`;
      if (candidateBudget) url += `&budget=${encodeURIComponent(candidateBudget)}`;
      const d = await getJson(url);
      if (request !== impactRequest) return;
      if (!candidateBudget) ruleBudgets[group] = d.budget || null;
      const ruleBudget = candidateBudget ? ruleBudgets[group] : d.budget;
      el.innerHTML = renderImpact(d, group, rank, candidateBudget, ruleBudget);
    } catch (e) {
      if (request !== impactRequest) return;
      const msg = String(e.message || e);
      // The estimate reads rules/ from the build output (ListImpactEndpoints), and "Unknown taxa group"
      // means that copy of wikipedia-lists.yml has no list entry for the group.
      const g = esc(group);
      const hint = msg.includes('Unknown taxa group')
        ? ` This estimate reads the rule files from the last <code>dotnet build</code>, and needs a list entry for '${g}' in wikipedia-lists.yml.`
          + ` If '${g}' is new or changed in the draft, click "Apply changed files to source" in the Rules editor, then run <code>dotnet build</code> again.`
        : '';
      el.innerHTML = `<p class="muted small">Could not estimate list page sizes for '${g}': ${esc(msg)}${hint}</p>`;
    }
  }

  function setImpactMsg(text) {
    const m = $('#imp-msg');
    if (m) m.textContent = text;
  }

  // Generate a single list into the output dir. Reads SOURCE rules so any applied knob edits take
  // effect without a rebuild. The file is then previewable in Wikitext outputs.
  async function generateList(listId) {
    setImpactMsg(`Starting generate-lists --list ${listId}…`);
    const args = ['--list', listId, ...await sourceRulesArgs()];
    await startGenerateLists(args, setImpactMsg,
      `Started generate-lists --list ${listId} from the source rules. The list will be on "Wikitext outputs" when the job finishes.`);
  }

  // Persist the tuning knobs to the draft rules (size_budget on the group, category_split on the list
  // entry). The user then reviews via the Rules-editor diff and Applies to source.
  async function saveKnobs() {
    if (!impactFor) return;
    const group = impactFor.group;
    const body = { group };
    const budget = $('#imp-knob-budget') ? $('#imp-knob-budget').value.trim() : '';
    if (budget) body.sizeBudgetMaxEntries = parseInt(budget, 10);
    // Only write category_split when the user actually changed it away from the current setting,
    // so a budget-only save doesn't rewrite the (unchanged) split line.
    const splitSel = $('#imp-knob-split');
    const split = splitSel ? splitSel.value : '';
    const curSplit = splitSel ? (splitSel.dataset.current || '') : '';
    if (split && split !== curSplit) body.categorySplit = split;
    if (body.sizeBudgetMaxEntries == null && !body.categorySplit) {
      setImpactMsg('Nothing to save — change the category split and/or set a budget first.');
      return;
    }
    const { ok, status, data } = await postJson('/api/grouping/knobs', body);
    if (!ok) {
      setImpactMsg(`Save failed: ${errorWithHint(data) || `HTTP ${status}`}`);
      return;
    }
    // Name the group and each saved value: the Parent select may show another group by now.
    const changed = data.changed || [];
    const saved = [];
    if (changed.includes('taxa-groups.yml') && body.sizeBudgetMaxEntries != null) {
      saved.push(`Size budget of '${group}': ${body.sizeBudgetMaxEntries.toLocaleString()} bullets.`);
    }
    if (changed.includes('wikipedia-lists.yml') && body.categorySplit) {
      saved.push(`Category split of '${group}': ${body.categorySplit}.`);
      // The draft now has this split, so a later budget-only save doesn't write it again.
      if (splitSel) splitSel.dataset.current = body.categorySplit;
    }
    setImpactMsg(`Saved to the draft ${changed.join(' and ')}. ${saved.join(' ')}`
      + ' To copy the draft to rules/, click "Apply changed files to source" in the Rules editor. Then click "Regenerate group".');
  }

  // Regenerate every list for the selected taxa group from SOURCE rules (so an applied split/join takes
  // effect without a rebuild). Apply the draft first — this does NOT read the draft.
  async function regenerateGroup() {
    if (!impactFor) return;
    const group = impactFor.group;
    setImpactMsg(`Starting generate-lists --taxa-group ${group}…`);
    const args = ['--taxa-group', group, ...await sourceRulesArgs()];
    await startGenerateLists(args, setImpactMsg,
      `Started generate-lists --taxa-group ${group} from the source rules. The lists will be on "Wikitext outputs" when the job finishes. `
      + 'To use changes saved only to the draft, apply them in the Rules editor and click "Regenerate group" again.');
  }

  function onImpactClick(ev) {
    const gen = ev.target.closest('[data-gen-list]');
    if (gen) { generateList(gen.getAttribute('data-gen-list')); return; }
    if (ev.target.closest('[data-apply-budget]')) {
      if (!impactFor) return;
      const v = $('#imp-budget') ? $('#imp-budget').value.trim() : '';
      loadImpact(impactFor.group, impactFor.rank, v ? parseInt(v, 10) : null);
      return;
    }
    if (ev.target.closest('[data-save-knobs]')) { saveKnobs(); return; }
    if (ev.target.closest('[data-regen-group]')) { regenerateGroup(); }
  }

  function renderImpact(d, group, rank, candidateBudget, ruleBudget) {
    const num = (n) => (n || 0).toLocaleString();
    const verdict = (o) => o.overBudget == null ? ''
      : (o.overBudget ? `<span class="error">over budget</span>` : `<span class="feat-yes">within budget</span>`);
    const struct = (o) => {
      const s = o.structure;
      if (!s) return '<span class="muted">—</span>';
      // maxDepth is the MediaWiki heading level (== is 2, === is 3), so show the equals signs too.
      // singleItemHeadings counts headings with exactly one bullet and no sub-headings.
      const singles = s.singleItemHeadings || 0;
      const depth = s.maxDepth || 0;
      const level = `level ${depth} (${'='.repeat(depth)})`;
      let t;
      if (!s.headings) {
        t = '0 headings';
      } else if (s.headings === 1) {
        t = `1 heading, ${level}${singles ? ', with 1 entry' : ''}`;
      } else {
        t = `${num(s.headings)} headings, deepest ${level}`;
        if (singles) t += `, ${num(singles)} heading${singles === 1 ? '' : 's'} with 1 entry`;
      }
      if (s.problems && s.problems.length) {
        t = `<span class="error" title="${esc(s.problems.join('; '))}">${t}</span>`;
      }
      if (s.fileBytes) {
        const sz = s.fileBytes >= 1e6 ? (s.fileBytes / 1e6).toFixed(1) + ' MB' : (s.fileBytes / 1000).toFixed(0) + ' KB';
        t += ` · <span class="${s.fileBytes > 2e6 ? 'error' : 'muted'}">${sz}</span>`;
      }
      return t;
    };
    const action = (o) => o.listId
      ? `<button class="ghost xsmall" data-gen-list="${esc(o.listId)}" title="Generate ${esc(o.listId)} into the output dir">Generate</button>`
      : '';
    const opts = d.options.map((o) =>
      `<tr><td class="wt-left">${esc(o.label)}</td><td>${num(o.bullets)}</td><td>${num(o.species)}</td>`
      + `<td>${verdict(o)}</td><td class="wt-left">${struct(o)}</td><td>${action(o)}</td></tr>`).join('');

    let sub = '';
    if (d.subPages && d.subPages.length) {
      const over = d.subPages.filter((s) => s.overBudget);
      const offenders = over.slice(0, 8).map((s) => `${esc(titleCase(s.child))} (${num(s.total)})`).join(', ');
      sub = `<p class="muted small">Split at ${esc(rank)}: ${d.subPages.length} sub-page(s)`
        + (d.budget ? `, <strong>${over.length}</strong> exceed ${num(d.budget)} bullets${over.length ? ' — ' + offenders : ''}` : '')
        + '.</p>';
    }

    // Candidate-budget what-if (A/B): re-runs the verdicts against a trial budget without saving.
    const candNote = candidateBudget
      ? ` <span class="muted small">· Budget check uses a what-if budget of ${num(candidateBudget)} bullets</span>` : '';
    const budgetNote = ruleBudget ? ` <span class="muted small">(budget ${num(ruleBudget)} bullets)</span>` : '';
    const whatIf = `<div class="imp-controls">`
      + `<label>What-if budget <input id="imp-budget" type="number" min="0" step="500" `
      + `value="${candidateBudget || ''}" placeholder="${d.budget || 'e.g. 5000'}"></label>`
      + `<button class="ghost xsmall" data-apply-budget title="Recalculates the Budget check column and the 'One page per ${esc(rank)}' line `
      + `with the number in the What-if budget box in place of the group's own budget (the most bullets one list page should have). `
      + `Nothing is saved and no page is generated. With the box empty, the check uses the group's own budget again. `
      + `To save a budget, type it in Set budget and click Save to draft.">Check pages against what-if budget</button></div>`;

    // Tuning knobs → draft rules (size_budget on the group, category_split on the list entry).
    // The split <select> is pre-set to the group's current setting (from the draft), so it shows what's
    // in effect; saveKnobs only writes it when the user changes it (see data-current).
    const cur = d.currentSplit || '';
    const splitOpt = (val, label) =>
      `<option value="${val}"${val === cur ? ' selected' : ''}>${label}${val === cur ? ' (current)' : ''}</option>`;
    const knobs = `<div class="imp-controls">`
      + `<label>Set budget <input id="imp-knob-budget" type="number" min="0" step="500" placeholder="${ruleBudget || 'max_entries'}"></label>`
      + `<label>Category split <select id="imp-knob-split" data-current="${esc(cur)}">`
      + (cur ? '' : `<option value="" selected>(keep current)</option>`)
      + splitOpt('default', 'default (no category_split; pages from presets)')
      + splitOpt('separate', 'separate (one page per category)')
      + splitOpt('combined-threatened', 'combined-threatened (threatened, EX, EW, NT, DD, LC pages)')
      + splitOpt('merged', 'merged (threatened, extinct, NT, DD, LC pages)')
      + splitOpt('all-status', 'all-status (one page for all categories)') + `</select></label>`
      + `<button class="ghost xsmall" data-save-knobs>Save to draft</button>`
      + `<button class="ghost xsmall" data-regen-group title="Run generate-lists for this taxa group from source rules (Apply your draft first)">Regenerate group</button></div>`;

    return `<h4 class="grp-impact-title">Page-size impact for '${esc(group)}'${budgetNote}${candNote}</h4>`
      + `<p class="muted small">Bullets: entries on the list page, including subspecies and varieties listed separately. Species: species only, the number stated in the page's lead. The size budget applies to Bullets. Global assessments only, no subpopulations.</p>`
      + `<div class="feature-table-wrap"><table class="feature-table"><thead><tr>`
      + `<th class="wt-left">Page option</th><th>Bullets</th><th>Species</th><th>Budget check</th>`
      + `<th class="wt-left" title="The headings and wikitext file size of each page, from the last time wikipedia generate-lists `
      + `generated that page. Bullets, Species and Budget check are counted from the current IUCN data, so this column can be older `
      + `than those counts and the current rules. Level is the MediaWiki heading level (== is level 2). If the headings text is red, `
      + `the generator found a layout problem on that page, and its tooltip lists the problems. If the size is red, the file is over 2 MB. `
      + `A dash (—) means there is no stored record for that page: the page was never generated, or a later wikipedia generate-lists `
      + `run on a newer IUCN release dropped its record.">Headings as last generated</th><th></th></tr></thead>`
      + `<tbody>${opts}</tbody></table></div>${sub}`
      + whatIf + knobs
      + `<p class="muted small" id="imp-msg"></p>`;
  }

  function titleCase(s) {
    return s ? s.charAt(0).toUpperCase() + s.slice(1).toLowerCase() : s;
  }

  function renderCounts(data) {
    const head = ['', 'Sub-taxon', 'Group', ...data.columns, 'Total'];
    const rows = data.rows.map((r) => {
      // A sub-group from the Parent's sub_groups block is shown ticked and locked: saveChildren only
      // collects .grp-child boxes, and the block is edited in taxa-groups.yml.
      const cb = !isTickable(r, data.group) ? ''
        : r.inSubGroups
          ? `<input type="checkbox" checked disabled title="Set in sub_groups of ${esc(data.group)} in taxa-groups.yml. To remove it, edit that file in the Rules editor.">`
          : `<input type="checkbox" class="grp-child" value="${esc(r.existingGroup)}" ${r.isChild ? 'checked' : ''}>`;
      // Rows without a matching taxa-group get a "＋ define" button that pre-fills the create panel.
      const grpCell = r.existingGroup
        ? esc(r.existingGroup)
        : `<button class="ghost xsmall" data-make-group="${esc(r.key)}" title="Define a new taxa-group for ${esc(r.key)}">＋ define</button>`;
      const cells = r.counts.map((c) => `<td>${c}</td>`).join('');
      return `<tr><td>${cb}</td><td>${esc(r.key)}</td><td>${grpCell}</td>${cells}<td><strong>${r.total}</strong></td></tr>`;
    });
    $('#grp-counts').innerHTML =
      `<table><thead><tr>${head.map((h) => `<th>${esc(h)}</th>`).join('')}</tr></thead><tbody>${rows.join('')}</tbody></table>`;
  }

  // ---- create-group: dynamic filter rows (rank value/any-of/not, or system tags OR'd) ----

  const RANK_OPTS = ['class', 'order', 'family', 'genus', 'phylum', 'kingdom'];

  function filterRowEl() {
    const row = document.createElement('div');
    row.className = 'cg-filter-row filter-bar';
    row.innerHTML =
      `<select class="cgf-type"><option value="rank">rank</option><option value="system">system</option></select>`
      + `<span class="cgf-rank-fields">`
      + `<select class="cgf-rank">${RANK_OPTS.map((r) => `<option value="${r}">${r}</option>`).join('')}</select>`
      + `<select class="cgf-op"><option value="is">is</option><option value="any">any of</option><option value="not">not</option></select>`
      + `<input class="cgf-value" placeholder="MAGNOLIOPSIDA (comma-separate for any-of / not)">`
      + `</span>`
      + `<span class="cgf-system-fields" hidden><input class="cgf-systems" placeholder="Marine, Freshwater (comma = OR)"></span>`
      + `<button class="cgf-remove ghost xsmall" type="button" title="Remove filter">×</button>`;
    return row;
  }

  function syncRowType(row) {
    const isSystem = row.querySelector('.cgf-type').value === 'system';
    row.querySelector('.cgf-rank-fields').hidden = isSystem;
    row.querySelector('.cgf-system-fields').hidden = !isSystem;
  }

  function addFilterRow(opts) {
    const cont = $('#cg-filters');
    if (!cont) return null;
    const row = filterRowEl();
    cont.appendChild(row);
    if (opts) {
      if (opts.type) row.querySelector('.cgf-type').value = opts.type;
      if (opts.rank) row.querySelector('.cgf-rank').value = opts.rank;
      if (opts.op) row.querySelector('.cgf-op').value = opts.op;
      if (opts.value != null) row.querySelector('.cgf-value').value = opts.value;
      if (opts.systems != null) row.querySelector('.cgf-systems').value = opts.systems;
    }
    syncRowType(row);
    return row;
  }

  function onFiltersClick(ev) {
    const rm = ev.target.closest('.cgf-remove');
    if (rm) { const row = rm.closest('.cg-filter-row'); if (row) row.remove(); }
  }
  function onFiltersChange(ev) {
    if (ev.target.classList.contains('cgf-type')) syncRowType(ev.target.closest('.cg-filter-row'));
  }

  // Read the filter rows into the API shape: {rank, value|values|exclude} or {system|systems}.
  function collectFilters() {
    const out = [];
    for (const row of document.querySelectorAll('#cg-filters .cg-filter-row')) {
      if (row.querySelector('.cgf-type').value === 'system') {
        const tags = (row.querySelector('.cgf-systems').value || '').split(',').map((s) => s.trim()).filter(Boolean);
        if (tags.length) out.push(tags.length === 1 ? { system: tags[0] } : { systems: tags });
      } else {
        const rank = row.querySelector('.cgf-rank').value;
        const op = row.querySelector('.cgf-op').value;
        const vals = (row.querySelector('.cgf-value').value || '').split(',').map((s) => s.trim()).filter(Boolean);
        if (!vals.length) continue;
        if (op === 'is') out.push({ rank, value: vals[0] });
        else if (op === 'any') out.push({ rank, values: vals });
        else out.push({ rank, exclude: vals });
      }
    }
    return out;
  }

  // Pre-fill the create panel's FIRST filter row from a counts-table sub-taxon, and suggest key/name.
  function prefillCreate(value) {
    const panel = $('#grp-create');
    if (!panel) return;
    panel.open = true;
    let row = document.querySelector('#cg-filters .cg-filter-row') || addFilterRow();
    row.querySelector('.cgf-type').value = 'rank';
    syncRowType(row);
    // The rank the counts table was loaded at: the Child rank select may have changed since "Show counts".
    row.querySelector('.cgf-rank').value = (lastCounts && lastCounts.childRank) || $('#grp-rank').value;
    row.querySelector('.cgf-op').value = 'is';
    row.querySelector('.cgf-value').value = value || '';
    const slug = (value || '').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '');
    if (!$('#cg-key').value) $('#cg-key').value = slug;
    if (!$('#cg-name').value && value) {
      $('#cg-name').value = value.charAt(0).toUpperCase() + value.slice(1).toLowerCase();
    }
    $('#cg-key').focus();
  }

  function onCountsClick(ev) {
    const mk = ev.target.closest('[data-make-group]');
    if (mk) prefillCreate(mk.getAttribute('data-make-group'));
  }

  // Create a brand-new taxa-group (+ its list entry) in the draft, then refresh so it shows up as a
  // tickable sub-group of the selected parent.
  async function createGroup() {
    const key = $('#cg-key').value.trim();
    const name = $('#cg-name').value.trim();
    const filters = collectFilters();
    if (!key || !name) { $('#cg-msg').textContent = 'Key and Name are required.'; return; }
    if (!filters.length && !$('#cg-inherit').checked) {
      $('#cg-msg').textContent = 'Add at least one filter, or tick "Inherit parent\'s filters".';
      return;
    }
    const body = {
      key, name,
      adjective: $('#cg-adj').value.trim() || null,
      listingStyle: $('#cg-style').value || null,
      parentGroup: $('#grp-parent').value || null,
      inheritFilters: $('#cg-inherit').checked,
      filters,
      categorySplit: $('#cg-split').value || null,
    };
    $('#cg-msg').textContent = 'Creating…';
    const { ok, status, data } = await postJson('/api/grouping/create-group', body);
    if (!ok) {
      $('#cg-msg').textContent = `Group not created: ${errorWithHint(data) || `HTTP ${status}`}`;
      return;
    }
    const changedFiles = data.changed || [];
    // The server writes taxa-groups.yml first, then adds a list entry to wikipedia-lists.yml unless one
    // already exists or the append fails. Its hint (appended below) says the change is in the draft.
    const created = changedFiles.includes('wikipedia-lists.yml')
      ? `Added taxa group '${data.group}' to the draft taxa-groups.yml, and a list entry for it (category split ${data.pagePlan}) to the draft wikipedia-lists.yml.`
      : `Added taxa group '${data.group}' to the draft taxa-groups.yml. The draft wikipedia-lists.yml was not changed: check that it has a list entry for '${data.group}'. Without a list entry, '${data.group}' gets no Wikipedia list pages of its own.`;
    $('#cg-msg').textContent = `${created} ${data.hint || ''}`;
    // Reset for the next create.
    ['#cg-key', '#cg-name', '#cg-adj'].forEach((s) => { if ($(s)) $(s).value = ''; });
    $('#cg-filters').innerHTML = '';
    addFilterRow();
    const parent = body.parentGroup;
    await loadGroups();
    if (parent) $('#grp-parent').value = parent;
    await loadCounts();
  }

  // Adds the ticked rows' groups to the Parent's sub-groups and removes the unticked ones. The server
  // keeps every other existing sub-group (ones with no row in this table). Uses the group the table was
  // loaded for, since the Parent select may have changed since "Show counts".
  async function saveChildren() {
    if (!lastCounts) return;
    const group = lastCounts.group;
    const boxes = Array.from(document.querySelectorAll('#grp-counts .grp-child'));
    const add = boxes.filter((c) => c.checked).map((c) => c.value);
    const remove = boxes.filter((c) => !c.checked).map((c) => c.value);
    const { ok, status, data } = await postJson('/api/grouping/children', { group, add, remove });
    if (!ok) {
      setGrpMsg(`Save failed: ${errorWithHint(data) || `HTTP ${status}`}`);
      return;
    }
    const list = (data.children || []).join(', ') || 'none';
    const saved = data.changed
      ? `Saved to the draft taxa-groups.yml. Sub-groups of '${group}': ${list}. To copy the draft to rules/, click "Apply changed files to source" in the Rules editor.`
      : `No change to the draft taxa-groups.yml. Sub-groups of '${group}': ${list}.`;
    // Sub-groups that a list of this group cannot link (checked by the server against the draft rules).
    setGrpMsg(saved, data.warnings || []);
  }

  // ===================== Rules editor =====================

  async function loadLocations() {
    try {
      const loc = await getJson('/api/rules/locations');
      const warn = loc.isBuildOutputFallback
        ? ' <strong class="error">⚠ Project rules folder not found, so Source is the copy from the last dotnet build and "Apply changed files to source" is disabled. Set rules_source_dir under [Dirs] in paths.ini to the full path of the project rules folder, then restart serve.</strong>'
        : '';
      const drafts = loc.draftCount === 1 ? '1 file with unapplied edits' : `${loc.draftCount} files with unapplied edits`;
      $('#rules-locations').innerHTML =
        `Source: <code>${esc(loc.sourceRulesDir)}</code> &middot; Drafts: <code>${esc(loc.draftRoot)}</code> (${drafts})${warn}`;
      $('#rules-apply').disabled = !!loc.isBuildOutputFallback;
    } catch (e) {
      $('#rules-locations').textContent = 'Failed to load locations: ' + e.message;
    }
  }

  let currentMtime = null;

  async function loadFileList() {
    try {
      const { entries } = await getJson('/api/rules-draft/list');
      const sel = $('#rules-file');
      const previous = sel.value;
      sel.innerHTML = '';
      for (const e of entries.filter((x) => x.editable)) {
        const opt = document.createElement('option');
        opt.value = e.path;
        opt.textContent = e.hasDraft ? `${e.path} (draft)` : e.path;
        sel.appendChild(opt);
      }
      if (previous && entries.some((e) => e.path === previous)) sel.value = previous;
      if (sel.value) await loadFile();
    } catch (e) {
      $('#rules-msg').textContent = 'Failed to list the rules files: ' + e.message;
    }
  }

  async function loadFile() {
    const path = $('#rules-file').value;
    if (!path) return;
    try {
      const data = await getJson('/api/rules-draft/read?path=' + encodeURIComponent(path));
      $('#rules-text').value = data.content;
      currentMtime = data.modified;
      $('#rules-msg').textContent = data.hasDraft
        ? `Loaded your draft of ${path} (${data.size} bytes). It has edits that are not in rules/ yet.`
        : `Loaded ${path} from rules/ (${data.size} bytes).`;
    } catch (e) {
      $('#rules-msg').textContent = 'Failed to read: ' + e.message;
    }
  }

  async function saveFile() {
    const path = $('#rules-file').value;
    if (!path) return;
    const { ok, status, data } = await postJson('/api/rules-draft/write', {
      path, content: $('#rules-text').value, baseModifiedUtc: currentMtime,
    });
    if (ok) {
      currentMtime = data.modified;
      $('#rules-msg').textContent = data.hasDraft
        ? `Saved the draft of ${path} (${data.size} bytes). To copy it to rules/, click "Apply changed files to source".`
        : `${path} is the same as in rules/, so no draft was kept.`;
      await refreshDraftMarks();
    } else if (status === 409) {
      $('#rules-msg').textContent = `Not saved: ${path} changed after you loaded it. Copy your edits, click "Reload", redo only your edits in the reloaded text, then click "Save draft".`;
    } else {
      $('#rules-msg').textContent = 'Save failed: ' + (data.error || `HTTP ${status}`);
    }
  }

  async function discardDraft() {
    const path = $('#rules-file').value;
    if (!path) return;
    if (!confirm(`Discard your draft of ${path}? Its edits are deleted, and the editor shows the version in rules/.`)) return;
    const { ok, status, data } = await postJson('/api/rules-draft/revert', { path });
    if (!ok) { $('#rules-msg').textContent = 'Discard failed: ' + (data.error || `HTTP ${status}`); return; }
    await loadFile();
    $('#rules-msg').textContent = data.discarded
      ? `Discarded the draft of ${path}. Showing the version in rules/.`
      : `${path} has no draft. Showing the version in rules/.`;
    await refreshDraftMarks();
  }

  // Re-reads which files have drafts, for the "(draft)" marks in the file list and the count above it.
  async function refreshDraftMarks() {
    try {
      const { entries } = await getJson('/api/rules-draft/list');
      const drafted = new Set(entries.filter((e) => e.hasDraft).map((e) => e.path));
      for (const opt of $('#rules-file').options) {
        opt.textContent = drafted.has(opt.value) ? `${opt.value} (draft)` : opt.value;
      }
      await loadLocations();
    } catch (e) {
      // The marks are a convenience; the save or discard message above already says what happened.
    }
  }

  const DRAFT_STATUS = {
    'modified': 'edited',
    'draft-only': 'new file',
    'source-changed': 'rules/ changed after this draft was started',
    'unknown-base': 'may be an old copy of rules/',
  };

  async function showDiff() {
    try {
      const data = await getJson('/api/rules/diff');
      const changed = data.files;
      if (changed.length === 0) {
        $('#rules-diff-out').innerHTML = '<p class="muted small">No drafts. Every file is as it is in rules/.</p>';
        return;
      }
      const blocks = changed.map((f) => {
        const noDiff = f.status === 'draft-only'
          ? '(new file: the whole file will be copied to source)'
          : '(diff not available: git is not installed or returned no output)';
        const diff = f.diff ? `<pre class="terminal">${esc(f.diff)}</pre>` : `<p class="muted small">${noDiff}</p>`;
        const warn = f.status === 'source-changed' || f.status === 'unknown-base';
        const label = `<span class="small ${warn ? 'text-warn' : 'muted'}">[${esc(DRAFT_STATUS[f.status] || f.status)}]</span>`;
        return `<div><strong>${esc(f.path)}</strong> ${label}${diff}</div>`;
      });
      $('#rules-diff-out').innerHTML = blocks.join('');
    } catch (e) {
      $('#rules-diff-out').textContent = 'Diff failed: ' + e.message;
    }
  }

  async function applyToSource() {
    try {
      const data = await getJson('/api/rules/diff');
      const changed = data.files.map((f) => f.path);
      if (changed.length === 0) { $('#rules-msg').textContent = 'Nothing to apply: no file has a draft.'; return; }
      // A draft whose rules/ file changed after it was started (or that may be an old copy) would undo
      // that newer change, so it needs its own confirmation.
      const risky = data.files.filter((f) => f.status === 'source-changed' || f.status === 'unknown-base');
      if (!confirm(`Copy ${changed.length} draft(s) to rules/ and delete the drafts?\n\n${changed.join('\n')}`)) return;
      let force = false;
      if (risky.length > 0) {
        const others = changed.length - risky.length;
        const otherDrafts = others === 1 ? 'the other draft' : `the other ${others} drafts`;
        force = confirm(`Copying these drafts to rules/ may undo changes made to the same files in rules/ after the drafts were started:\n\n`
          + risky.map((f) => `${f.path}: ${DRAFT_STATUS[f.status]}`).join('\n')
          + (others
            ? `\n\nOK: copy these drafts and ${otherDrafts}.\nCancel: keep these drafts, and copy only ${otherDrafts}.`
            : `\n\nOK: copy these drafts.\nCancel: keep these drafts and copy nothing.`));
      }
      const res = await postJson('/api/rules/apply', { paths: changed, force });
      if (!res.ok) { $('#rules-msg').textContent = 'Apply failed: ' + (res.data.error || `HTTP ${res.status}`); return; }
      const applied = res.data.applied.length;
      const skipped = res.data.skipped || [];
      const skippedText = skipped.length
        ? ` Skipped ${skipped.length}, kept as drafts: ${skipped.map((s) => `${s.path} (${s.reason})`).join('; ')}.`
        : '';
      const useText = applied
        ? ' "Run generate-lists (from source)" and the "Generate" and "Regenerate group" buttons on the Taxa grouping page use the new files now.'
          + ' Commands started from "Run command" or "Workflows", and the page-size table on the Taxa grouping page, use them after dotnet build is run again.'
        : '';
      $('#rules-msg').textContent = `Applied ${applied} ${applied === 1 ? 'draft' : 'drafts'} to rules/.${skippedText}${useText}`;
      await refreshDraftMarks();
    } catch (e) {
      $('#rules-msg').textContent = 'Apply failed: ' + e.message;
    }
  }

  async function runGenerate() {
    // Trigger generation reading the SOURCE rules so applied edits take effect without a rebuild.
    const args = await sourceRulesArgs();
    await startGenerateLists(args, (text) => { $('#rules-msg').textContent = text; },
      'Started generate-lists for every list in wikipedia-lists.yml. The lists will be on "Wikitext outputs" when the job finishes.');
  }

  // ===================== wire up =====================

  function init() {
    if ($('#grp-load')) {
      loadGroups();
      $('#grp-load').addEventListener('click', loadCounts);
      $('#grp-save').addEventListener('click', saveChildren);
      // Counts table is re-rendered as innerHTML, so delegate its "＋ define" clicks from the container.
      const counts = $('#grp-counts');
      if (counts) counts.addEventListener('click', onCountsClick);
      if ($('#cg-create')) $('#cg-create').addEventListener('click', createGroup);
      if ($('#cg-add-filter')) {
        $('#cg-add-filter').addEventListener('click', () => addFilterRow());
        $('#cg-filters').addEventListener('click', onFiltersClick);
        $('#cg-filters').addEventListener('change', onFiltersChange);
        if (!document.querySelector('#cg-filters .cg-filter-row')) addFilterRow(); // one default row
      }
      // Impact panel is re-rendered as innerHTML, so delegate its button clicks from the container.
      const imp = $('#grp-impact');
      if (imp) imp.addEventListener('click', onImpactClick);
    }
    if ($('#rules-file')) {
      loadLocations();
      loadFileList();
      $('#rules-file').addEventListener('change', loadFile);
      $('#rules-reload').addEventListener('click', loadFile);
      $('#rules-save').addEventListener('click', saveFile);
      $('#rules-revert').addEventListener('click', discardDraft);
      $('#rules-diff').addEventListener('click', showDiff);
      $('#rules-apply').addEventListener('click', applyToSource);
      $('#rules-run').addEventListener('click', runGenerate);
    }
  }

  // Public surface: the Wikitext-outputs view deep-links here to combine/split a group's status lists.
  window.BeastieGrouping = { focus: focusGroup };

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
