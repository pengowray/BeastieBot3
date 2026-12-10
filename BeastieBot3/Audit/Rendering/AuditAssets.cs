// The CSS and JS for the static audit bundle, embedded so the generator emits a self-contained
// site (no build step, no external assets). audit.css has a light and a dark theme for a formal
// document; audit.js gives every table click-to-sort and a filter box with no dependencies;
// theme.js applies the Theme setting in the header (System, Light or Dark) before the page is drawn.

namespace BeastieBot3.Audit.Rendering;

internal static class AuditAssets {
    public const string Css = """
:root {
  --ink: #1d2125;
  --ink-soft: #4a5560;
  --line: #d9dee3;
  --line-soft: #eceff2;
  --bg: #ffffff;
  --bg-soft: #f6f8fa;
  --accent: #2a6f97;
  --accent-soft: #e7f0f5;
  --breaking: #b54034;
  --clear: #387547;
  --badge-by-hand-bg: #f7e4e1;
  --badge-mechanical-bg: #e2f0e6;
  --badge-policy-bg: #f6ecd6;
  --badge-policy-ink: #86601a;
  --badge-info-bg: #eceff1;
  --notice-bg: #fff8ec;
  --notice-border: #f0dca8;
  --notice-border-strong: #e3bf6a;
  --notice-ink: #5b4a25;
  --notice-strong: #4a3a18;
  --mark-bg: #fde7c2;
  --mark-ink: #5b4a25;
  --ws: #b9c1c9;
  --control-border: #767c84;
  --fade-start: rgba(255, 255, 255, 0);
  --fade-end: rgba(255, 255, 255, 0.88);
  --backdrop: rgba(20, 25, 30, 0.55);
  --shadow: rgba(0, 0, 0, 0.32);
  --badge-ring: transparent;
  --max: 1180px;
  --max-wide: 1680px;
  color-scheme: light;
}
/* Dark theme: the system setting unless the reader chose Light, or the reader chose Dark (theme.js
   sets data-theme on <html>). Keep the two blocks identical. Screen only, so a printed page is
   always light. --ws (the dots that show spaces) is deliberately faint in both themes. */
@media screen and (prefers-color-scheme: dark) {
  :root:not([data-theme="light"]) {
    --ink: #e6e8eb;
    --ink-soft: #aab1b9;
    --line: #3b424b;
    --line-soft: #2a3038;
    --bg: #181c21;
    --bg-soft: #111418;
    --accent: #7fb6d9;
    --accent-soft: #1b2a36;
    --breaking: #f0948a;
    --clear: #7cc790;
    --badge-by-hand-bg: #3d2421;
    --badge-mechanical-bg: #1d3325;
    --badge-policy-bg: #3a2e16;
    --badge-policy-ink: #e8bf6a;
    --badge-info-bg: #262c33;
    --notice-bg: #2a2516;
    --notice-border: #6b5a2c;
    --notice-border-strong: #a88a3c;
    --notice-ink: #e8d9b0;
    --notice-strong: #f3e6c4;
    --mark-bg: #5c4718;
    --mark-ink: #fbe9c4;
    --ws: #5d6670;
    --control-border: #6f7882;
    --fade-start: rgba(24, 28, 33, 0);
    --fade-end: rgba(24, 28, 33, 0.88);
    --backdrop: rgba(0, 0, 0, 0.65);
    --shadow: rgba(0, 0, 0, 0.6);
    --badge-ring: rgba(255, 255, 255, 0.35);
    color-scheme: dark;
  }
}
@media screen {
  :root[data-theme="dark"] {
    --ink: #e6e8eb;
    --ink-soft: #aab1b9;
    --line: #3b424b;
    --line-soft: #2a3038;
    --bg: #181c21;
    --bg-soft: #111418;
    --accent: #7fb6d9;
    --accent-soft: #1b2a36;
    --breaking: #f0948a;
    --clear: #7cc790;
    --badge-by-hand-bg: #3d2421;
    --badge-mechanical-bg: #1d3325;
    --badge-policy-bg: #3a2e16;
    --badge-policy-ink: #e8bf6a;
    --badge-info-bg: #262c33;
    --notice-bg: #2a2516;
    --notice-border: #6b5a2c;
    --notice-border-strong: #a88a3c;
    --notice-ink: #e8d9b0;
    --notice-strong: #f3e6c4;
    --mark-bg: #5c4718;
    --mark-ink: #fbe9c4;
    --ws: #5d6670;
    --control-border: #6f7882;
    --fade-start: rgba(24, 28, 33, 0);
    --fade-end: rgba(24, 28, 33, 0.88);
    --backdrop: rgba(0, 0, 0, 0.65);
    --shadow: rgba(0, 0, 0, 0.6);
    --badge-ring: rgba(255, 255, 255, 0.35);
    color-scheme: dark;
  }
}
* { box-sizing: border-box; }
html { -webkit-text-size-adjust: 100%; }
body {
  margin: 0;
  font: 16px/1.6 -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
  color: var(--ink);
  background: var(--bg-soft);
}
a { color: var(--accent); text-decoration: none; }
a:hover { text-decoration: underline; }
code { font-family: "SFMono-Regular", Consolas, "Liberation Mono", Menlo, monospace; font-size: 0.88em; }

.wrap { max-width: var(--max); margin: 0 auto; padding: 0 20px; }
/* Full-list pages opt into the wider measure so dense tables can use the page width. */
body.wide .wrap { max-width: var(--max-wide); }
header.site { background: var(--bg); border-bottom: 1px solid var(--line); }
header.site .wrap { padding-top: 22px; padding-bottom: 18px; }
header.site h1 { margin: 0 0 4px; font-size: 1.5rem; letter-spacing: -0.01em; }
header.site .release { color: var(--ink-soft); font-size: 0.95rem; }
/* Title and release on the left, the Theme setting on the right; on a narrow screen the setting
   moves under the title. */
.site-top { display: flex; flex-wrap: wrap; align-items: flex-start; justify-content: space-between; gap: 8px 20px; }
/* Hidden until theme.js has set data-theme on <html>, so there is no setting without JavaScript;
   invisible (but taking its space) until theme.js has selected the saved choice. */
.theme-control { display: none; align-items: center; gap: 6px; margin-left: auto; font-size: 0.88rem; color: var(--ink-soft); }
:root[data-theme] .theme-control { display: flex; visibility: hidden; }
:root[data-theme-ready] .theme-control { visibility: visible; }
.theme-control select { font: inherit; padding: 3px 6px; border: 1px solid var(--control-border); border-radius: 6px; background: var(--bg); color: var(--ink); }

nav.crumbs { font-size: 0.9rem; color: var(--ink-soft); margin: 14px 0 0; }
nav.crumbs a { color: var(--ink-soft); }

/* .limited-notice: the notice at the top of every page of a --limit run. */
.disclaimer, .limited-notice {
  background: var(--notice-bg);
  border: 1px solid var(--notice-border);
  border-radius: 8px;
  padding: 12px 16px;
  margin: 18px 0;
  font-size: 0.92rem;
  color: var(--notice-ink);
}
.disclaimer strong, .limited-notice strong { color: var(--notice-strong); }
.limited-notice { border-color: var(--notice-border-strong); font-size: 0.95rem; }
.limited-notice code { white-space: nowrap; }

main { padding: 8px 0 56px; }
section { background: var(--bg); border: 1px solid var(--line); border-radius: 10px; padding: 20px 22px; margin: 18px 0; }
section > h2 { margin-top: 0; font-size: 1.2rem; }
section p:first-child { margin-top: 0; }
h2, h3, h4 { line-height: 1.3; }
.lede { font-size: 1.02rem; color: var(--ink-soft); }

/* Label/value pairs, one per row. An auto-fit track count let a long value (the CoL release line)
   spill onto its own row in a 190px column and wrap to four lines. */
.meta-grid { display: grid; grid-template-columns: max-content minmax(0, 1fr); gap: 7px 22px; font-size: 0.92rem; align-items: baseline; }
.meta-grid dt { color: var(--ink-soft); }
.meta-grid dd { margin: 0; }

/* Report index cards */
.report-grid { display: grid; grid-template-columns: 1fr; gap: 0; }
table.index { width: 100%; border-collapse: collapse; }
table.index th, table.index td { text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--line-soft); vertical-align: top; }
table.index th { color: var(--ink-soft); font-size: 0.82rem; text-transform: uppercase; letter-spacing: 0.04em; }
table.index td.count, table.index th.count { text-align: right; white-space: nowrap; font-variant-numeric: tabular-nums; }
table.index .report-title { font-weight: 600; }
table.index .report-desc { color: var(--ink-soft); font-size: 0.9rem; margin-top: 2px; }
table.index .links { white-space: nowrap; font-size: 0.88rem; }
table.index td.kind, table.index th.kind { white-space: nowrap; width: 1%; }
p.legend { color: var(--ink-soft); font-size: 0.9rem; margin-top: 14px; padding-top: 12px; border-top: 1px solid var(--line-soft); }

.badge { display: inline-block; padding: 1px 8px; border-radius: 999px; font-size: 0.74rem; font-weight: 600; letter-spacing: 0.02em; vertical-align: middle; white-space: nowrap; }
.badge.by-hand { background: var(--badge-by-hand-bg); color: var(--breaking); }
.badge.mechanical { background: var(--badge-mechanical-bg); color: var(--clear); }
.badge.policy { background: var(--badge-policy-bg); color: var(--badge-policy-ink); }
.badge.informational { background: var(--badge-info-bg); color: var(--ink-soft); }
table.index td.since { white-space: nowrap; color: var(--ink-soft); }
table.index td.since.up { color: var(--breaking); }
table.index td.since.down { color: var(--clear); }
ol.triage { padding-left: 1.4em; margin: 10px 0 0; }
ol.triage li { margin: 0 0 10px; }
ol.triage .triage-count { color: var(--ink-soft); }
.patch-note { font-size: 0.9rem; color: var(--ink-soft); }
tr.appendix-head th { padding-top: 16px; font-weight: 600; color: var(--ink-soft); border-bottom: 0; }
.badge.tier { background: var(--accent-soft); color: var(--accent); }

/* The badge colours are inline (IucnStatusVisuals) and the same in both themes; the ring keeps a
   black EX badge visible on the dark page. */
.status-badge { display: inline-block; min-width: 2.6em; text-align: center; padding: 1px 7px; border-radius: 5px; font-size: 0.78rem; font-weight: 600; box-shadow: inset 0 0 0 1px var(--badge-ring); }

/* Data tables */
.table-controls { display: flex; align-items: center; gap: 14px; margin: 4px 0 10px; flex-wrap: wrap; }
.table-filter { flex: 1 1 240px; max-width: 360px; padding: 7px 10px; border: 1px solid var(--control-border); border-radius: 7px; font-size: 0.92rem; background: var(--bg); color: var(--ink); }
.row-count { color: var(--ink-soft); font-size: 0.88rem; font-variant-numeric: tabular-nums; }

.table-wrap { overflow-x: auto; border: 1px solid var(--line); border-radius: 8px; }
table.audit-table { border-collapse: collapse; width: 100%; font-size: 0.9rem; }
table.audit-table th, table.audit-table td { padding: 7px 11px; text-align: left; border-bottom: 1px solid var(--line-soft); vertical-align: top; }
table.audit-table thead th { background: var(--bg-soft); position: sticky; top: 0; z-index: 1; color: var(--ink-soft); font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.03em; white-space: nowrap; }
table.audit-table.sortable thead th { cursor: pointer; user-select: none; }
table.audit-table.sortable thead th:hover { color: var(--ink); }
table.audit-table.sortable thead th[aria-sort="ascending"]::after { content: " ▲"; font-size: 0.7em; }
table.audit-table.sortable thead th[aria-sort="descending"]::after { content: " ▼"; font-size: 0.7em; }
table.audit-table td.num, table.audit-table th.num { text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }
table.audit-table tbody tr:hover { background: var(--accent-soft); }
/* Large full lists: let the browser skip layout and paint for off-screen rows so big sortable
   tables stay responsive (a full list can run to many thousands of rows). Scoped to the sortable
   full-list tables; the short preview tables are left alone. contain-intrinsic-size supplies an
   approximate row height so the scrollbar and page length stay sensible before a row is rendered. */
table.audit-table.sortable tbody tr { content-visibility: auto; contain-intrinsic-size: auto 40px; }
/* Narrative cells stay on one line (ellipsis + full text on hover) so a long detail never
   stretches its row and leaves giant gaps beside the short rows around it. */
table.audit-table td.longtext { max-width: 620px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
table.audit-table td.ws-cell { font-family: "SFMono-Regular", Consolas, monospace; font-size: 0.82rem; white-space: pre-wrap; word-break: break-word; }
.ws { color: var(--ws); }
.ws-bad { color: var(--breaking); font-weight: 700; }
.ws-empty { color: var(--ink-soft); font-style: italic; }

table.summary { border-collapse: collapse; width: 100%; font-size: 0.9rem; margin: 6px 0 4px; }
table.summary th, table.summary td { padding: 6px 11px; border-bottom: 1px solid var(--line-soft); text-align: left; }
table.summary td.num, table.summary th.num { text-align: right; font-variant-numeric: tabular-nums; }
table.summary thead th { color: var(--ink-soft); font-size: 0.82rem; text-transform: uppercase; letter-spacing: 0.03em; }
table.summary.family td:first-child { white-space: normal; }
table.summary.family tr.here { background: var(--bg-soft); }
table.summary.family tr.here td:first-child { font-weight: 600; }
.group-counts { margin: 10px 0 4px; font-size: 0.92rem; line-height: 1.6; }
.group-counts strong { color: var(--ink-soft); font-weight: 600; }
.group-counts small { color: var(--ink-soft); }
.here-tag { color: var(--ink-soft); font-weight: 400; font-size: 0.82rem; }

/* Long aggregate tables are clamped to their first few rows by audit.js; the gradient over the
   cut-off row shows there is more, and the toggle button below opens it. */
.collapsible { position: relative; }
.collapsible.collapsed { overflow: hidden; }
/* Stops short of the solid section colour so the clipped row stays faintly readable: a ghost row reads as cut off, a blank strip reads as the end of the table. */
.collapsible.collapsed::after { content: ""; position: absolute; left: 0; right: 0; bottom: 0; height: 46px; background: linear-gradient(to bottom, var(--fade-start), var(--fade-end)); pointer-events: none; }
.collapse-toggle { margin: 8px 0 4px; padding: 4px 11px; font: inherit; font-size: 0.86rem; color: var(--accent); background: var(--bg); border: 1px solid var(--line); border-radius: 7px; cursor: pointer; }
.collapse-toggle:hover { background: var(--bg-soft); }

.commentary { background: var(--accent-soft); border-left: 3px solid var(--accent); border-radius: 0 8px 8px 0; padding: 12px 16px; margin: 16px 0; }
.commentary h3 { margin-top: 0; font-size: 0.95rem; color: var(--accent); }
.commentary p:last-child { margin-bottom: 0; }

.note-list { font-size: 0.92rem; color: var(--ink-soft); }
.preview-foot { margin: 12px 0 0; font-size: 0.92rem; }
.preview-foot a { font-weight: 600; }
blockquote { margin: 10px 0; padding: 2px 14px; border-left: 3px solid var(--line); color: var(--ink-soft); }

.group-nav { display: flex; flex-wrap: wrap; gap: 6px 8px; margin: 10px 0 4px; font-size: 0.9rem; }
.group-nav a { background: var(--bg-soft); border: 1px solid var(--line); border-radius: 6px; padding: 3px 9px; }

/* Modal viewer (HTML vs plain-text comparison) */
.view-cell { font: inherit; font-size: 0.82rem; padding: 2px 11px; border: 1px solid var(--line); border-radius: 6px; background: var(--bg-soft); color: var(--accent); cursor: pointer; white-space: nowrap; }
.view-cell:hover { background: var(--accent-soft); border-color: var(--accent); }
.audit-modal { position: fixed; inset: 0; z-index: 60; display: flex; align-items: center; justify-content: center; padding: 22px; }
.audit-modal[hidden] { display: none; }
.audit-modal-backdrop { position: absolute; inset: 0; background: var(--backdrop); }
.audit-modal-card { position: relative; background: var(--bg); border-radius: 10px; width: 100%; max-width: 1040px; max-height: 88vh; overflow: auto; padding: 20px 24px 26px; box-shadow: 0 12px 44px var(--shadow); }
.audit-modal-x { position: absolute; top: 8px; right: 12px; border: none; background: none; font-size: 1.6rem; line-height: 1; color: var(--ink-soft); cursor: pointer; }
.audit-modal-x:hover { color: var(--ink); }
.audit-modal-title { margin: 0 30px 4px 0; font-size: 1.05rem; }
.audit-modal-title em { font-style: italic; }
.audit-modal-meta { margin: 0 0 12px; color: var(--ink-soft); font-size: 0.88rem; }
/* Plain-language notes shown above the panes: what changed, and how the field compares with the API. */
.audit-modal-notes { margin: 0 0 16px; padding: 0; list-style: none; display: flex; flex-direction: column; gap: 6px; }
.audit-modal-notes[hidden] { display: none; }
.audit-modal-notes li { position: relative; padding: 8px 12px 8px 28px; font-size: 0.88rem; line-height: 1.45; border-radius: 7px; background: var(--accent-soft); color: var(--ink); }
.audit-modal-notes li::before { content: "•"; position: absolute; left: 11px; color: var(--accent); font-weight: 700; }
.audit-modal-notes li.audit-note-api { background: var(--bg-soft); color: var(--ink-soft); }
.audit-modal-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.audit-modal h4 { margin: 12px 0 6px; font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.03em; color: var(--ink-soft); }
.audit-pane { background: var(--bg-soft); border: 1px solid var(--line); border-radius: 7px; padding: 10px 12px; margin: 0; max-height: 40vh; overflow: auto; white-space: pre-wrap; word-break: break-word; font-family: "SFMono-Regular", Consolas, "Liberation Mono", Menlo, monospace; font-size: 0.8rem; line-height: 1.5; }
.audit-pane.html { max-height: 46vh; }
.audit-clean-note { margin: 0 0 8px; font-size: 0.82rem; color: var(--ink-soft); }
.audit-clean-note.warn { color: var(--breaking); }
.audit-pane mark { background: var(--mark-bg); color: var(--mark-ink); border-radius: 2px; }
.audit-pane .tok-tag { color: var(--accent); }
.audit-pane .audit-empty { color: var(--ink-soft); font-style: italic; }
@media (max-width: 720px) { .audit-modal-grid { grid-template-columns: 1fr; } }

footer.site { border-top: 1px solid var(--line); background: var(--bg); color: var(--ink-soft); font-size: 0.88rem; }
footer.site .wrap { padding: 22px 20px 40px; }
footer.site a { color: var(--accent); }

/* The unit of a count and the heading of the change since the previous release, for a stacked row
   (below). On a wider screen the column headings say the same. */
.stack-label { display: none; }

@media (max-width: 640px) {
  header.site h1 { font-size: 1.25rem; }
  section { padding: 16px; border-radius: 8px; }
  /* The report index and the list of crosscheck pages show each row as a block instead of
     columns, so a phone does not scroll the page sideways: the title on its own line, then the
     action, the count, the change since the previous release and the links. The column headings
     are hidden from view but kept for screen readers. */
  table.index, table.index tbody, table.summary.family, table.summary.family tbody { display: block; }
  table.index thead, table.summary.family thead { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; }
  table.index tr, table.summary.family tr { display: flex; flex-wrap: wrap; align-items: baseline; gap: 4px 14px; padding: 10px 0; border-bottom: 1px solid var(--line-soft); }
  table.index td, table.summary.family td, table.summary.family th { display: block; padding: 0; border-bottom: 0; text-align: left; }
  table.index td.kind, table.index td.count, table.summary.family td.num { width: auto; text-align: left; }
  table.index td:first-child, table.summary.family td:first-child, table.summary.family td:last-child { flex: 1 1 100%; }
  table.index td.since:empty, table.summary.family td.since:empty { display: none; }
  table.summary.family tr.here { padding-left: 8px; padding-right: 8px; }
  .stack-label { display: inline; }
}
@media print {
  body { background: var(--bg); }
  .table-controls, .group-nav, nav.crumbs, .view-cell, .audit-modal, :root[data-theme] .theme-control { display: none; }
  section { border: none; padding: 0; }
  .table-wrap { overflow: visible; }
}
""";

    // The Theme setting in the header (System, Light or Dark). Every page loads it in <head>
    // without defer, so data-theme is set on <html> before the page is drawn and a reader who chose
    // Dark never sees the light colours first. audit.css reads data-theme: "light" and "dark"
    // override the system setting, "system" follows it. The choice is kept in this browser's
    // localStorage for the site's origin; a browser that gives each local file its own origin keeps
    // it for that page only. The setting is hidden until setUp runs (audit.css), so without
    // JavaScript there is no setting and the site follows the system setting.
    public const string ThemeJs = """
(function () {
  "use strict";

  var KEY = "theme";
  var root = document.documentElement;

  function read() {
    try {
      var value = window.localStorage.getItem(KEY);
      return value === "light" || value === "dark" ? value : "system";
    } catch (e) {
      return "system";
    }
  }

  function save(value) {
    try {
      if (value === "system") {
        window.localStorage.removeItem(KEY);
      } else {
        window.localStorage.setItem(KEY, value);
      }
    } catch (e) {
      // Storage is blocked: the theme applies to this page only.
    }
  }

  function apply(value) {
    root.setAttribute("data-theme", value === "light" || value === "dark" ? value : "system");
  }

  apply(read());

  function setUp() {
    var select = document.getElementById("theme-select");
    if (!select) {
      return;
    }
    select.value = root.getAttribute("data-theme");
    select.addEventListener("change", function () {
      apply(select.value);
      save(select.value);
    });
    function refresh() {
      apply(read());
      select.value = root.getAttribute("data-theme");
    }
    // A choice made in another tab, or while this page was in the back/forward cache.
    window.addEventListener("storage", function (event) {
      if (event.key === KEY || event.key === null) {
        refresh();
      }
    });
    window.addEventListener("pageshow", function (event) {
      if (event.persisted) {
        refresh();
      }
    });
    root.setAttribute("data-theme-ready", "");
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", setUp);
  } else {
    setUp();
  }
})();
""";

    public const string Js = """
(function () {
  "use strict";

  function cmpFactory(colIndex, numeric, dir) {
    var sign = dir === "descending" ? -1 : 1;
    return function (a, b) {
      var ca = a.children[colIndex], cb = b.children[colIndex];
      var va = ca ? (ca.getAttribute("data-sort") || ca.textContent) : "";
      var vb = cb ? (cb.getAttribute("data-sort") || cb.textContent) : "";
      if (numeric) {
        var na = parseFloat(va), nb = parseFloat(vb);
        if (isNaN(na)) na = -Infinity;
        if (isNaN(nb)) nb = -Infinity;
        return (na - nb) * sign;
      }
      return va.localeCompare(vb) * sign;
    };
  }

  function sortBy(table, th) {
    var colIndex = parseInt(th.getAttribute("data-col"), 10);
    var numeric = th.getAttribute("data-numeric") === "true";
    var current = th.getAttribute("aria-sort");
    var dir = current === "ascending" ? "descending" : "ascending";
    table.querySelectorAll("thead th").forEach(function (h) { h.removeAttribute("aria-sort"); });
    th.setAttribute("aria-sort", dir);
    var tbody = table.tBodies[0];
    var rows = Array.prototype.slice.call(tbody.rows);
    rows.sort(cmpFactory(colIndex, numeric, dir));
    var frag = document.createDocumentFragment();
    rows.forEach(function (r) { frag.appendChild(r); });
    tbody.appendChild(frag);
  }

  document.querySelectorAll("table.audit-table.sortable thead th").forEach(function (th) {
    th.addEventListener("click", function () { sortBy(th.closest("table"), th); });
    th.addEventListener("keydown", function (e) {
      if (e.key === "Enter" || e.key === " " || e.key === "Spacebar") {
        e.preventDefault();
        sortBy(th.closest("table"), th);
      }
    });
  });

  document.querySelectorAll(".table-filter").forEach(function (input) {
    var id = input.getAttribute("data-table");
    var table = document.getElementById(id);
    if (!table) return;
    var counter = document.querySelector('.row-count[data-table="' + id + '"]');
    input.addEventListener("input", function () {
      var q = input.value.trim().toLowerCase();
      var shown = 0;
      var rows = table.tBodies[0].rows;
      for (var i = 0; i < rows.length; i++) {
        var match = q === "" || rows[i].textContent.toLowerCase().indexOf(q) !== -1;
        rows[i].style.display = match ? "" : "none";
        if (match) shown++;
      }
      if (counter) counter.textContent = q === "" ? rows.length.toLocaleString() + " rows" : shown.toLocaleString() + " of " + rows.length.toLocaleString() + " rows";
    });
  });

  // Long aggregate tables (a class breakdown runs to 15 rows) are clamped to their first few rows
  // with a fade and a toggle. The HTML carries every row, so with JS off the whole table shows.
  document.querySelectorAll("table.summary[data-collapse]").forEach(function (table) {
    var keep = parseInt(table.getAttribute("data-collapse"), 10);
    var body = table.tBodies[0];
    if (!body || !keep || body.rows.length <= keep) return;
    var cut = body.rows[keep];

    var wrap = document.createElement("div");
    wrap.className = "collapsible collapsed";
    table.parentNode.insertBefore(wrap, table);
    wrap.appendChild(table);

    var button = document.createElement("button");
    button.type = "button";
    button.className = "collapse-toggle";
    var openText = "Show all " + body.rows.length.toLocaleString() + " rows";
    var closeText = "Show fewer rows";
    button.textContent = openText;
    button.setAttribute("aria-expanded", "false");
    wrap.parentNode.insertBefore(button, wrap.nextSibling);

    // Half a row is left peeking under the gradient, so the cut is visibly a cut.
    function clamp() { wrap.style.maxHeight = (cut.offsetTop + 20) + "px"; }
    clamp();

    button.addEventListener("click", function () {
      var collapsed = wrap.classList.toggle("collapsed");
      button.textContent = collapsed ? openText : closeText;
      button.setAttribute("aria-expanded", collapsed ? "false" : "true");
      if (collapsed) { clamp(); } else { wrap.style.maxHeight = ""; }
    });
    window.addEventListener("resize", function () {
      if (wrap.classList.contains("collapsed")) clamp();
    });
  });

  // Modal viewer: compares a narrative field's plain-text export with the text from its HTML,
  // and shows the raw HTML source colour-coded so empty-tag runs are obvious. Built lazily.
  function escapeHtml(s) {
    return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  }
  function commonPrefixLen(a, b) {
    var n = Math.min(a.length, b.length), i = 0;
    while (i < n && a[i] === b[i]) i++;
    return i;
  }
  function splitHighlight(text, cut) {
    if (!text) return '<span class="audit-empty">(empty)</span>';
    var shared = escapeHtml(text.slice(0, cut));
    var rest = escapeHtml(text.slice(cut));
    return shared + (rest ? '<mark>' + rest + '</mark>' : '');
  }
  function highlightHtml(src) {
    if (!src) return '<span class="audit-empty">(empty)</span>';
    // Escape first, then wrap each tag (lazily, up to the first &gt;) so runs of empty markup show
    // up as coloured tokens. The lookahead lets attribute values that contain entities still match.
    return escapeHtml(src).replace(/&lt;(\/?[a-zA-Z](?:(?!&gt;)[\s\S])*?)&gt;/g, '<span class="tok-tag">&lt;$1&gt;</span>');
  }

  var modal = null;
  function ensureModal() {
    if (modal) return modal;
    modal = document.createElement("div");
    modal.className = "audit-modal";
    modal.setAttribute("hidden", "");
    modal.innerHTML =
      '<div class="audit-modal-backdrop" data-close></div>' +
      '<div class="audit-modal-card" role="dialog" aria-modal="true" aria-label="Field comparison">' +
        '<button type="button" class="audit-modal-x" data-close aria-label="Close">×</button>' +
        '<h3 class="audit-modal-title"></h3>' +
        '<p class="audit-modal-meta"></p>' +
        '<ul class="audit-modal-notes" hidden></ul>' +
        '<div class="audit-modal-grid">' +
          '<section><h4>assessments.csv (plain text, normalised)</h4><pre class="audit-pane plain"></pre></section>' +
          '<section><h4>Suggested plain text — extracted from assessments_with_html.csv</h4><pre class="audit-pane readable"></pre></section>' +
        '</div>' +
        '<section><h4>HTML source — assessments_with_html.csv</h4><pre class="audit-pane html"></pre></section>' +
        '<section class="audit-clean" hidden><h4>Suggested cleaned-up HTML</h4>' +
          '<p class="audit-clean-note"></p><pre class="audit-pane clean"></pre></section>' +
      '</div>';
    document.body.appendChild(modal);
    modal.querySelectorAll("[data-close]").forEach(function (el) {
      el.addEventListener("click", closeModal);
    });
    return modal;
  }
  function closeModal() {
    if (modal) modal.setAttribute("hidden", "");
  }
  function openModal(btn) {
    var m = ensureModal();
    var d = btn.dataset;
    var plain = d.viewPlain || "", readable = d.viewReadable || "";
    var cut = commonPrefixLen(plain, readable);
    var name = d.viewName || "(unnamed)";
    m.querySelector(".audit-modal-title").innerHTML =
      '<em>' + escapeHtml(name) + '</em>' + (d.viewField ? ' · ' + escapeHtml(d.viewField) : '');
    var meta = [];
    if (d.viewIssue) meta.push(escapeHtml(d.viewIssue));
    if (d.viewHtmllen) meta.push("HTML source " + escapeHtml(d.viewHtmllen) + " characters");
    if (d.viewRatio) meta.push("HTML " + escapeHtml(d.viewRatio) + " times as long as its readable text");
    m.querySelector(".audit-modal-meta").innerHTML = meta.join(" · ");

    // Plain-language notes above the panes: a one-line "what changed", then how the field compares
    // with the IUCN API. They save the reader from hunting through the diff for an invisible change.
    var notes = m.querySelector(".audit-modal-notes");
    notes.innerHTML = "";
    function addNote(text, cls) {
      if (!text) return;
      var li = document.createElement("li");
      if (cls) li.className = cls;
      li.textContent = text;
      notes.appendChild(li);
    }
    addNote(d.viewChangeNote, "audit-note-change");
    addNote(d.viewApi, "audit-note-api");
    if (notes.children.length) notes.removeAttribute("hidden"); else notes.setAttribute("hidden", "");

    m.querySelector(".audit-pane.plain").innerHTML = splitHighlight(plain, cut);
    m.querySelector(".audit-pane.readable").innerHTML = splitHighlight(readable, cut);
    m.querySelector(".audit-pane.html").innerHTML = highlightHtml(d.viewHtml || "");

    // Suggested cleaned-up HTML, shown only when a tidy was produced. The note states plainly that
    // it is a suggestion; when the cleaned text could not be confirmed to match, the note warns.
    var cleanSection = m.querySelector(".audit-clean");
    var clean = d.viewClean || "";
    if (clean) {
      m.querySelector(".audit-pane.clean").innerHTML = highlightHtml(clean);
      var note = m.querySelector(".audit-clean-note");
      if (d.viewCleanVerified === "yes") {
        note.className = "audit-clean-note";
        note.textContent = "The readable text is the same before and after this automatic clean-up, which removes only redundant markup, invisible characters and blank space at either end. No person has checked it.";
      } else {
        note.className = "audit-clean-note warn";
        note.textContent = "This automatic clean-up changed the readable text, so some text may have been altered or lost. Compare it with the HTML source above before using it; no person has checked it.";
      }
      cleanSection.removeAttribute("hidden");
    } else {
      cleanSection.setAttribute("hidden", "");
    }
    m.removeAttribute("hidden");
  }

  document.querySelectorAll(".view-cell").forEach(function (btn) {
    btn.addEventListener("click", function () { openModal(btn); });
  });
  document.addEventListener("keydown", function (e) {
    if (e.key === "Escape") closeModal();
  });
})();
""";
}
