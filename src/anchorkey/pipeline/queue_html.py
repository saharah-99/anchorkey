# anchorkey: research/educational reference implementation for a technical paper series.
# Provided as-is under Apache-2.0 (no warranty); a personal learning project, not a commercial product.
"""
The review queue as one self-contained HTML page, for the person who decides (D-106).

    html = render(build_queue(...))

Opened from disk, with no server and nothing fetched from the network. The page shows the items
(sortable, filterable), each box's channels with the guard answer, the ledger's warnings and the
notes, and per item the fields to decide, or a Defer switch with a reason (nothing is recorded; the
item comes back undecided). It never writes the ledger: it downloads a
`decisions.json`, which `anchorkey labels record` checks and writes, one batch per item. A unit
spelling (this typed unit means a unit the part has) is a rules change, exported apart under
`rules_changes` (D-107): the typed value is never rewritten.

Every value from the store (titles, typed names: free user text) is put on the page as text,
never as markup, and the queue is embedded as JSON with every "<" written as \u003c, so no title
can end the script block or open a comment. Work in progress is kept in the browser's local storage,
one set per store (the queue's `store_id`): pages opened from disk share one storage, and two stores
of one source ask the same questions, so a key by source alone mixed their decisions.
"""

from __future__ import annotations

import json

__all__ = ["render", "DECISIONS_FORMAT"]

DECISIONS_FORMAT = "anchorkey-decisions/1"


def render(doc: dict) -> str:
    data = json.dumps(doc, ensure_ascii=False, default=str, sort_keys=True)
    data = data.replace("<", "\\u003c")      # valid JSON; no "<" left to start a tag or comment
    title = f"anchorkey review queue: {doc.get('source', '')}"
    return (_PAGE.replace("__TITLE__", _esc(title))
                 .replace("__FORMAT__", DECISIONS_FORMAT)
                 .replace("__DATA__", data))


def _esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")


_PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>__TITLE__</title>
<style>
  :root { --ink:#1d2330; --muted:#5b6475; --line:#d9dde5; --bg:#f6f7f9; --card:#fff;
          --pass:#1f7a4a; --pass-bg:#e3f4ea; --mis:#a3261b; --mis-bg:#fbe5e2; --unk:#8a5a00; --unk-bg:#fdf1d8;
          --accent:#2f5fb3; }
  * { box-sizing: border-box; }
  body { margin:0; font:14px/1.45 system-ui, -apple-system, "Segoe UI", sans-serif; color:var(--ink); background:var(--bg); }
  header { padding:16px 24px; background:var(--card); border-bottom:1px solid var(--line); }
  h1 { font-size:18px; margin:0 0 4px; }
  .meta { color:var(--muted); font-size:12.5px; }
  .meta code { font-size:12px; }
  .summary { display:flex; gap:8px; flex-wrap:wrap; margin-top:10px; }
  .chip { background:var(--bg); border:1px solid var(--line); border-radius:999px; padding:2px 10px; font-size:12.5px; }
  main { padding:16px 24px 80px; }
  .controls { display:flex; gap:10px; flex-wrap:wrap; align-items:center; margin-bottom:12px; }
  .controls input[type=search] { min-width:260px; }
  input, select, textarea, button { font:inherit; color:inherit; }
  input, select, textarea { border:1px solid var(--line); border-radius:6px; padding:5px 8px; background:#fff; }
  button { border:1px solid var(--line); border-radius:6px; padding:5px 12px; background:#fff; cursor:pointer; }
  button.primary { background:var(--accent); border-color:var(--accent); color:#fff; }
  button:disabled { opacity:.5; cursor:default; }
  table.items { width:100%; border-collapse:collapse; background:var(--card); border:1px solid var(--line); }
  table.items th, table.items td { padding:7px 10px; border-bottom:1px solid var(--line); text-align:left; vertical-align:top; }
  table.items th { font-size:12px; text-transform:uppercase; letter-spacing:.03em; color:var(--muted); cursor:pointer; user-select:none; white-space:nowrap; }
  table.items tr.item { cursor:pointer; }
  table.items tr.item:hover { background:#f0f3f8; }
  td.num { text-align:right; font-variant-numeric:tabular-nums; }
  .kind { font-size:12px; padding:1px 7px; border-radius:4px; background:#eef1f6; white-space:nowrap; }
  .status { font-size:12px; white-space:nowrap; }
  .status.done { color:var(--pass); } .status.todo { color:var(--muted); } .status.bad { color:var(--mis); }
  .status.defer { color:var(--unk); }
  .agent { padding:6px 10px; border-radius:6px; margin:6px 0; font-size:13px; background:#eef1f6; }
  tr.detail > td { background:#fbfcfe; padding:14px 18px 18px; }
  .why { margin:0 0 10px; }
  .box { border:1px solid var(--line); border-radius:8px; background:#fff; margin:10px 0; }
  .box h4 { margin:0; padding:8px 12px; font-size:13px; border-bottom:1px solid var(--line); display:flex; gap:12px; flex-wrap:wrap; }
  .box table { width:100%; border-collapse:collapse; }
  .box td, .box th { padding:5px 12px; border-bottom:1px solid #eef0f4; font-size:13px; text-align:left; }
  .box th { color:var(--muted); font-weight:600; font-size:12px; }
  .g { font-size:12px; padding:1px 7px; border-radius:4px; white-space:nowrap; margin-right:4px; }
  .g.pass { color:var(--pass); background:var(--pass-bg); } .g.mismatch { color:var(--mis); background:var(--mis-bg); }
  .g.unknown { color:var(--unk); background:var(--unk-bg); }
  .note, .warn { padding:6px 10px; border-radius:6px; margin:6px 0; font-size:13px; }
  .note { background:var(--unk-bg); color:var(--unk); }
  .warn { background:var(--mis-bg); color:var(--mis); }
  fieldset { border:1px solid var(--line); border-radius:8px; padding:10px 12px 12px; margin:12px 0 0; background:#fff; }
  legend { font-weight:600; font-size:13px; padding:0 6px; }
  .grid { display:grid; grid-template-columns:repeat(auto-fill, minmax(210px, 1fr)); gap:8px 12px; }
  .grid label { display:flex; flex-direction:column; font-size:12px; color:var(--muted); gap:3px; }
  .grid label input, .grid label select { color:var(--ink); }
  .line { border:1px dashed var(--line); border-radius:6px; padding:8px; margin-top:8px; }
  .line .head { display:flex; justify-content:space-between; align-items:center; font-size:12px; color:var(--muted); margin-bottom:6px; }
  textarea { width:100%; min-height:48px; }
  .errors { color:var(--mis); font-size:13px; margin-top:6px; }
  footer { position:fixed; bottom:0; left:0; right:0; background:var(--card); border-top:1px solid var(--line);
           padding:10px 24px; display:flex; gap:12px; align-items:center; }
  footer .spacer { flex:1; }
  .muted { color:var(--muted); }
</style>
</head>
<body>
<header>
  <h1 id="h1"></h1>
  <div class="meta" id="meta"></div>
  <div class="summary" id="summary"></div>
  <div id="globalwarn"></div>
  <div id="orphans"></div>
</header>
<main>
  <div class="controls">
    <input type="search" id="q" placeholder="Filter: key, spelling, box, channel, title">
    <select id="kind"><option value="">All kinds</option></select>
    <label class="muted"><input type="checkbox" id="undecided"> Undecided only</label>
    <span class="muted" id="count"></span>
  </div>
  <table class="items">
    <thead><tr>
      <th data-sort="rows">Rows</th><th data-sort="kind">Kind</th><th data-sort="keys">Keys</th>
      <th data-sort="unit">Unit</th><th data-sort="boxes">Boxes</th><th data-sort="channels">Channels</th>
      <th data-sort="first">First seen</th><th data-sort="last">Last seen</th><th>Why</th><th data-sort="status">Decision</th>
    </tr></thead>
    <tbody id="tbody"></tbody>
  </table>
  <h3>Channels with no natural key <span class="muted" id="mkcount"></span></h3>
  <p class="muted">Shown so you know; the ledger cannot name them.</p>
  <div id="missing"></div>
</main>
<footer>
  <span id="decided"></span>
  <span class="spacer"></span>
  <label class="muted">Continue from a file <input type="file" id="load" accept=".json,application/json"></label>
  <button id="clear">Clear my edits</button>
  <button class="primary" id="download">Download decisions.json</button>
</footer>
<script type="application/json" id="queue">__DATA__</script>
<script>
"use strict";
const FORMAT = "__FORMAT__";
const Q = JSON.parse(document.getElementById("queue").textContent);
const ACTIONS = ["is_entity", "not_an_entity", "same_as", "distinct_from"];
const SCOPES = ["key", "title", "box", "box+title", "channel"];
const GRADES = ["", "High", "Medium", "Low"];
const TS = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/;

// ---- tiny DOM helpers: every value goes in as text, never as markup ----
function el(tag, attrs, ...kids) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (k === "class") e.className = v;
    else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
    else if (v !== undefined && v !== null && v !== false) e.setAttribute(k, v === true ? "" : v);
  }
  for (const c of kids.flat()) if (c !== null && c !== undefined) e.append(c instanceof Node ? c : document.createTextNode(String(c)));
  return e;
}
const day = s => s ? String(s).slice(0, 10) : "";
const ts = s => s ? String(s).replace(/\.\d{3}Z$/, "Z") : "";

// ---- decisions: kept per item id, in local storage ----
// Decisions are kept under the item id, and each also carries its question (kind, keys, unit), so it
// re-attaches when the id changes: an item's id includes its channels, and a later pull can add one.
const matchOf = x => JSON.stringify([x.kind, x.keys, x.unit || null]);
// One saved set per STORE (not per source): two stores of one source ask the same questions, so
// keyed by source alone a half-made decision on one store's page replaced the other's proposal.
// Pages opened from disk share one browser storage, so the key must say which store it is.
const SKEY = "anchorkey-decisions|" + Q.source + "|" + (Q.store_id || "no-store-id");
let D = {};
try { D = JSON.parse(localStorage.getItem(SKEY) || "{}"); } catch (e) { D = {}; }
function save() { try { localStorage.setItem(SKEY, JSON.stringify(D)); } catch (e) {} updateFooter(); }
let orphans = [];
function reattach() {
  // Move each saved decision whose id is not in this queue onto the item asking the same question.
  const ids = new Set(Q.items.map(it => it.id)), byMatch = {};
  for (const it of Q.items) byMatch[matchOf(it)] = it;
  orphans = [];
  for (const [id, d] of Object.entries(D)) {
    if (ids.has(id)) continue;
    const it = d.match && byMatch[matchOf(d.match)];
    if (it && !D[it.id]) { D[it.id] = d; delete D[id]; }
    else orphans.push(d.match || {kind: "?", keys: [id]});
  }
  const g = document.getElementById("orphans");
  g.replaceChildren();
  if (orphans.length) g.append(el("div", {class: "warn"}, orphans.length + " saved decision(s) match no item in this queue " +
    "(already recorded and no longer asked, or the question changed): " + orphans.map(m => m.kind + " " + m.keys.join("/") + (m.unit ? " " + m.unit : "")).join("; ") +
    ". They are kept, not lost; check them before recording."));
}

function seed(it) {
  // A new decision starts from the queue's proposal (filled in step 4), if any.
  const p = it.proposal || {};
  const lines = (p.lines || []).map(l => fromRecord(l));
  if (!lines.length && p.verdict) lines.push(newLine(it, {action: p.verdict, valid_from: p.valid_from}));
  return {correction_or_change: p.correction_or_change || "", evidence: p.evidence || "",
          evidence_accessed: p.evidence_accessed || "", evidence_grade: p.evidence_grade || "",
          justification: p.justification || "", lines, _valid_from_hint: p.valid_from || "",
          match: {kind: it.kind, keys: it.keys, unit: it.unit || null}, deferred: null,
          unit_spelling: it.kind === "unit_mismatch" ? {part: it.keys[0], spelling: it.unit,
                                                        means: (p.unit_spelling || {}).means || ""} : null};
}
// Opening an item starts its decision from the proposal and saves it at once, so it survives a
// reload and counts on the footer without an edit.
function decision(it) { if (!D[it.id]) { D[it.id] = seed(it); save(); } return D[it.id]; }
function fromRecord(r) {
  const scope = r.sensor_id ? "channel" : r.entity_id ? (r.label ? "box+title" : "box") : r.label ? "title" : "key";
  return {action: r.action || "is_entity", key: r.key || "", canonical: r.canonical || "", other: r.other || "",
          scope, label: r.label || "", entity_id: r.entity_id || "", sensor_id: r.sensor_id || "",
          valid_from: r.valid_from || "", valid_to: r.valid_to || "", note: r.note || ""};
}
function newLine(it, over) {
  return Object.assign({action: "is_entity", key: it.keys[0] || "", canonical: "", other: "", scope: "key",
                        label: "", entity_id: "", sensor_id: "", valid_from: "", valid_to: "", note: ""}, over || {});
}

// ---- validation, mirroring what the ledger will check first ----
const spells = d => !!(d.unit_spelling && d.unit_spelling.means);
const isDeferred = d => !!(d && d.deferred);
const hasDecision = d => !!d && !isDeferred(d) && (d.lines.length > 0 || spells(d));
function problems(it, d) {
  const out = [];
  if (isDeferred(d)) return d.deferred.reason.trim() ? out : ["say why it is deferred"];
  if (!hasDecision(d)) return out;
  if (!d.evidence.trim()) out.push("evidence URL is required");
  if (d.lines.length && !d.correction_or_change) out.push("say CORRECTION or CHANGE");
  if (spells(d) && d.unit_spelling.means === d.unit_spelling.spelling) out.push("the spelling already is that unit");
  d.lines.forEach((l, i) => {
    const n = "line " + (i + 1) + ": ";
    if (!l.key.trim()) out.push(n + "key is required");
    if (l.action === "same_as" && !l.canonical.trim()) out.push(n + "same_as needs the canonical key");
    if (l.action === "same_as" && l.canonical.trim() === l.key.trim()) out.push(n + "canonical is the key itself");
    if (l.action === "distinct_from" && !l.other.trim()) out.push(n + "distinct_from needs the other key");
    if ((l.scope === "title" || l.scope === "box+title") && !l.label.trim()) out.push(n + "a title scope needs the title");
    if ((l.scope === "box" || l.scope === "box+title" || l.scope === "channel") && !l.entity_id) out.push(n + "choose the box");
    if (l.scope === "channel" && !l.sensor_id) out.push(n + "choose the channel");
    for (const f of ["valid_from", "valid_to"]) if (l[f] && !TS.test(l[f])) out.push(n + f + " must look like 2026-12-01T00:00:00Z");
    if (l.valid_from && l.valid_to && l.valid_from >= l.valid_to) out.push(n + "valid_from must be before valid_to");
  });
  if (d.correction_or_change === "CHANGE" && !d.lines.some(l => l.valid_from || l.valid_to))
    out.push("a CHANGE bounds a verdict in time: give valid_from (and valid_to on the old one)");
  return out;
}
function status(it) {
  const d = D[it.id];
  if (isDeferred(d)) return problems(it, d).length ? ["bad", "deferred, no reason"] : ["defer", "deferred"];
  if (!hasDecision(d)) return ["todo", "undecided"];
  const what = [d.lines.length ? d.lines.length + " line(s)" : null, spells(d) ? "unit spelling" : null].filter(Boolean).join(" + ");
  return problems(it, d).length ? ["bad", "incomplete"] : ["done", what];
}

// ---- header ----
document.getElementById("h1").textContent = "Review queue: " + Q.source;
document.getElementById("meta").append(
  "Ledger as of ", el("code", {}, Q.as_of || "no ledger"), " · ledger sha256 ",
  el("code", {}, Q.ledger_sha256 ? Q.ledger_sha256.slice(0, 16) + "…" : "none"),
  " · ", String(Q.channels), " channels in the store");
const byKind = {};
for (const it of Q.items) byKind[it.kind] = (byKind[it.kind] || 0) + 1;
const summary = document.getElementById("summary");
for (const [k, n] of Object.entries(byKind)) summary.append(el("span", {class: "chip"}, k + ": " + n));
const vr = Q.value_range || {};
summary.append(el("span", {class: "chip"}, "value range: " + (vr.fit || 0) + " fit · " + (vr.misfit || 0) + " misfit · " + (vr.unknown || 0) + " unknown"));
const kindSel = document.getElementById("kind");
for (const k of Object.keys(byKind)) kindSel.append(el("option", {value: k}, k));
if ((Q.ledger_warnings || []).length) {
  const g = document.getElementById("globalwarn");
  g.append(el("div", {class: "warn"}, Q.ledger_warnings.length + " ledger warning(s): allowed, worth a look. They are shown on the items they concern."));
}

// ---- table ----
let sortKey = "rows", sortDir = -1, open = new Set();
const val = (it, k) => ({rows: it.impact.rows, kind: it.kind, keys: it.keys.join(" "), unit: it.unit || "",
  boxes: it.impact.boxes, channels: it.impact.channels, first: it.impact.first_seen || "", last: it.impact.last_seen || "",
  status: status(it)[1]})[k];
document.querySelectorAll("th[data-sort]").forEach(th => th.addEventListener("click", () => {
  const k = th.dataset.sort; sortDir = (sortKey === k) ? -sortDir : (k === "rows" ? -1 : 1); sortKey = k; draw();
}));
for (const id of ["q", "kind", "undecided"]) document.getElementById(id).addEventListener("input", draw);

function matches(it, q) {
  if (!q) return true;
  const hay = [it.kind, it.why, ...it.keys, it.unit || "", ...it.impact.spellings, ...it.impact.titles, ...it.impact.units,
    ...it.boxes.flatMap(b => [b.entity_id, ...b.channels.flatMap(c => [c.sensor_id, c.title || "", c.model || ""])])].join(" ").toLowerCase();
  return q.toLowerCase().split(/\s+/).every(w => hay.includes(w));
}
function draw() {
  const q = document.getElementById("q").value.trim(), kind = kindSel.value, und = document.getElementById("undecided").checked;
  const rows = Q.items.filter(it => (!kind || it.kind === kind) && matches(it, q) && (!und || status(it)[0] !== "done"));
  rows.sort((a, b) => { const x = val(a, sortKey), y = val(b, sortKey); return (x < y ? -1 : x > y ? 1 : 0) * sortDir; });
  const tb = document.getElementById("tbody"); tb.replaceChildren();
  for (const it of rows) {
    const [cls, txt] = status(it);
    tb.append(el("tr", {class: "item", onclick: () => {
        if (open.has(it.id)) open.delete(it.id); else { open.add(it.id); decision(it); }   // status right on this draw
        draw(); }},
      el("td", {class: "num"}, it.impact.rows.toLocaleString()), el("td", {}, el("span", {class: "kind"}, it.kind)),
      el("td", {}, it.keys.join(" ↔ ")), el("td", {}, it.unit || ""), el("td", {class: "num"}, it.impact.boxes),
      el("td", {class: "num"}, it.impact.channels), el("td", {}, day(it.impact.first_seen)), el("td", {}, day(it.impact.last_seen)),
      el("td", {}, it.why, (it.warnings || []).length ? el("span", {class: "g mismatch", style: "margin-left:6px"}, "⚠ " + it.warnings.length) : null),
      el("td", {}, el("span", {class: "status " + cls}, txt))));
    if (open.has(it.id)) tb.append(el("tr", {class: "detail"}, el("td", {colspan: 10}, detail(it))));
  }
  document.getElementById("count").textContent = rows.length + " of " + Q.items.length + " items";
}

function detail(it) {
  const wrap = el("div", {});
  wrap.append(el("p", {class: "why"}, it.why));
  if (it.change) wrap.append(el("p", {class: "muted"}, "Old identity last confirmed ", ts(it.change.last_confirmed_old) || "unknown",
    "; new identity first seen ", ts(it.change.first_seen_new) || "unknown", ". Readings in between keep the old identity, flagged."));
  for (const w of it.warnings || []) wrap.append(el("div", {class: "warn"}, "Ledger warning: " + w));
  const pr = it.proposal || {};
  if (pr.no_primary_source) wrap.append(el("div", {class: "agent"}, "Step 4: no primary source found. " + (pr.justification || "")));
  else if (pr.justification) wrap.append(el("div", {class: "agent"}, "Step 4 proposal (" + (pr.evidence_grade || "no grade") + "): " + pr.justification));
  const imp = it.impact;
  wrap.append(el("p", {class: "muted"}, "Spellings: " + (imp.spellings.join(", ") || "—") + " · titles: " + (imp.titles.join(", ") || "—") +
    " · units: " + (imp.units.join(", ") || "—")));
  for (const b of it.boxes) {
    const parts = Object.keys(b.suggested_scope);
    const t = el("table", {}, el("tr", {}, el("th", {}, "Channel"), el("th", {}, "Typed"), el("th", {}, "Title"),
      el("th", {}, "Unit"), el("th", {}, "Rows"), el("th", {}, "Guard (can the part produce this unit?)")));
    for (const c of b.channels) t.append(el("tr", {}, el("td", {}, el("code", {}, c.sensor_id)), el("td", {}, c.model || "—"),
      el("td", {}, c.title || "—"), el("td", {}, c.unit || "—"), el("td", {class: "num"}, c.rows.toLocaleString()),
      el("td", {}, parts.map(p => el("span", {class: "g " + c.guard[p], title: "as " + p}, p + ": " + c.guard[p])))));
    const box = el("div", {class: "box"}, el("h4", {}, el("span", {}, "Box ", el("code", {}, b.entity_id)),
      el("span", {class: "muted"}, "suggested scope: " + parts.map(p => p + " → " + b.suggested_scope[p]).join(", "))), t);
    for (const n of b.notes) box.append(el("div", {class: "note"}, n));
    wrap.append(box);
  }
  wrap.append(form(it));
  return wrap;
}

function field(labelText, input) { return el("label", {}, labelText, input); }
function bind(input, obj, key, redraw) {
  input.value = obj[key] || "";
  input.addEventListener("input", () => { obj[key] = input.value; save(); if (redraw) draw(); else refreshErrors(); });
  return input;
}
let refreshErrors = () => {};
function form(it) {
  const d = decision(it);
  const fs = el("fieldset", {onclick: e => e.stopPropagation()}, el("legend", {}, "Your decision"));
  const sel = (opts, cur) => { const s = el("select", {}); for (const o of opts) s.append(el("option", {value: o}, o || "—")); s.value = cur || ""; return s; };
  const deferBox = el("input", {type: "checkbox"});
  deferBox.checked = isDeferred(d);
  deferBox.addEventListener("change", () => {
    d.deferred = deferBox.checked ? {reason: (d.deferred_reason_draft || ""), at: new Date().toISOString().slice(0, 10)} : null;
    save(); draw(); });
  const deferRow = el("div", {class: "line"}, el("label", {}, deferBox, " Defer: not deciding this one now. It records nothing in the ledger, ",
    "the proposal below stays but is not used, and the item comes back undecided in the next queue."));
  if (isDeferred(d)) {
    const reason = el("input", {placeholder: "why (e.g. no primary source found)", style: "width:100%"});
    reason.value = d.deferred.reason;
    reason.addEventListener("input", () => { d.deferred.reason = reason.value; d.deferred_reason_draft = reason.value; save(); refreshErrors(); });
    deferRow.append(field("Reason (required)", reason));
  }
  fs.append(deferRow);
  fs.append(el("div", {class: "grid"},
    field("Correction or change", bind(sel(["", "CORRECTION", "CHANGE"], d.correction_or_change), d, "correction_or_change")),
    field("Evidence URL (manufacturer first)", bind(el("input", {type: "url", placeholder: "https://"}), d, "evidence")),
    field("Evidence accessed", bind(el("input", {type: "date"}), d, "evidence_accessed")),
    field("Evidence grade", bind(sel(GRADES, d.evidence_grade), d, "evidence_grade"))));
  fs.append(field("Justification (one line)", bind(el("textarea", {}), d, "justification")));
  if (d._valid_from_hint) fs.append(el("p", {class: "muted"}, "Proposed valid_from from the identity timeline: ", el("code", {}, ts(d._valid_from_hint))));
  if (it.kind === "unit_mismatch") {
    if (!d.unit_spelling) d.unit_spelling = {part: it.keys[0], spelling: it.unit, means: ""};
    const u = d.unit_spelling, means = sel([""].concat(it.part_units || []), u.means);
    fs.append(el("div", {class: "line"},
      el("div", {class: "head"}, "Unit spelling (a rules change, not a ledger line)"),
      el("p", {class: "muted", style: "margin:0 0 6px"}, "The typed unit stays as the box owner wrote it. If this spelling means a unit the part ",
        "already has, say which: the rules' unit list for ", el("code", {}, u.part), " gains ", el("code", {}, u.spelling),
        ", and silver is rebuilt in full."),
      el("div", {class: "grid"},
        field("Part", el("input", {value: u.part, disabled: true})),
        field("Typed spelling (its key)", el("input", {value: u.spelling, disabled: true})),
        field("Means the unit", bind(means, u, "means", true)))));
  }
  const linesBox = el("div", {});
  const errs = el("div", {class: "errors"});
  refreshErrors = () => { errs.replaceChildren(...problems(it, d).map(p => el("div", {}, p))); updateFooter(); };
  const boxes = it.boxes.map(b => b.entity_id);
  const chansOf = box => (it.boxes.find(b => b.entity_id === box) || {channels: []}).channels.map(c => c.sensor_id);
  function drawLines() {
    linesBox.replaceChildren();
    d.lines.forEach((l, i) => {
      const scopeSel = sel(SCOPES, l.scope), act = sel(ACTIONS, l.action);
      const boxSel = sel([""].concat(boxes), l.entity_id), chSel = sel([""].concat(chansOf(l.entity_id)), l.sensor_id);
      const g = el("div", {class: "grid"},
        field("Action", bind(act, l, "action", false)), field("Key", bind(el("input", {}), l, "key")),
        l.action === "same_as" ? field("Canonical key", bind(el("input", {}), l, "canonical")) : null,
        l.action === "distinct_from" ? field("Other key", bind(el("input", {}), l, "other")) : null,
        field("Scope", bind(scopeSel, l, "scope")),
        (l.scope === "title" || l.scope === "box+title") ? field("Title", bind(el("input", {}), l, "label")) : null,
        ["box", "box+title", "channel"].includes(l.scope) ? field("Box", bind(boxSel, l, "entity_id")) : null,
        l.scope === "channel" ? field("Channel", bind(chSel, l, "sensor_id")) : null,
        field("valid_from (UTC, optional)", bind(el("input", {placeholder: "2026-12-01T00:00:00Z"}), l, "valid_from")),
        field("valid_to (UTC, exclusive)", bind(el("input", {placeholder: "2026-12-01T00:00:00Z"}), l, "valid_to")),
        field("Note", bind(el("input", {}), l, "note")));
      for (const s of [act, scopeSel, boxSel]) s.addEventListener("change", drawLines);
      linesBox.append(el("div", {class: "line"}, el("div", {class: "head"}, "Ledger line " + (i + 1),
        el("button", {onclick: () => { d.lines.splice(i, 1); save(); drawLines(); }}, "Remove")), g));
    });
    refreshErrors();
  }
  drawLines();
  fs.append(linesBox, el("div", {style: "display:flex; gap:8px; margin-top:8px; flex-wrap:wrap"},
    el("button", {onclick: () => { d.lines.push(newLine(it)); save(); drawLines(); }}, "+ Line"),
    el("button", {onclick: () => {
      for (const b of it.boxes) for (const c of b.channels)
        d.lines.push(newLine(it, {key: (c.model || "").toLowerCase().replace(/\s+/g, "") || it.keys[0],
                                  scope: "channel", entity_id: b.entity_id, sensor_id: c.sensor_id}));
      save(); drawLines(); }}, "+ One line per listed channel")), errs);
  return fs;
}

// ---- missing keys ----
const mk = Q.missing_key || [];
document.getElementById("mkcount").textContent = "(" + mk.length + ")";
if (mk.length) {
  const t = el("table", {class: "items"}, el("tr", {}, el("th", {}, "Box"), el("th", {}, "Channel"), el("th", {}, "Typed"),
    el("th", {}, "Title"), el("th", {}, "Unit"), el("th", {}, "Rows")));
  for (const m of mk) t.append(el("tr", {}, el("td", {}, el("code", {}, m.entity_id)), el("td", {}, el("code", {}, m.sensor_id)),
    el("td", {}, m.typed === null ? "(nothing)" : JSON.stringify(m.typed)), el("td", {}, m.title || "—"), el("td", {}, m.unit || "—"),
    el("td", {class: "num"}, m.rows.toLocaleString())));
  document.getElementById("missing").append(t);
}

// ---- export, import, footer ----
function record(l, d) {
  const r = {source: Q.source, action: l.action, regime: "user_typed", key: l.key.trim()};
  if (l.action === "same_as") r.canonical = l.canonical.trim();
  if (l.action === "distinct_from") r.other = l.other.trim();
  if (l.scope === "title" || l.scope === "box+title") r.label = l.label;
  if (["box", "box+title", "channel"].includes(l.scope)) r.entity_id = l.entity_id;
  if (l.scope === "channel") r.sensor_id = l.sensor_id;
  if (l.valid_from) r.valid_from = l.valid_from;
  if (l.valid_to) r.valid_to = l.valid_to;
  r.evidence = d.evidence.trim();
  if (d.evidence_grade) r.evidence_grade = d.evidence_grade;
  if (l.note.trim()) r.note = l.note.trim();
  return r;
}
function decided() { return Q.items.filter(it => hasDecision(D[it.id])); }
function updateFooter() {
  const ds = decided(), df = Q.items.filter(it => isDeferred(D[it.id]));
  const bad = ds.concat(df).filter(it => problems(it, D[it.id]).length);
  document.getElementById("decided").textContent = ds.length + " item(s) decided, " + df.length + " deferred" +
    (bad.length ? ", " + bad.length + " incomplete" : "");
  document.getElementById("download").disabled = !(ds.length + df.length) || bad.length > 0;
}
document.getElementById("download").addEventListener("click", () => {
  const items = decided().filter(it => D[it.id].lines.length).map(it => { const d = D[it.id]; return {item: it.id, kind: it.kind, keys: it.keys,
    correction_or_change: d.correction_or_change, justification: d.justification.trim(),
    evidence_accessed: d.evidence_accessed || null, lines: d.lines.map(l => record(l, d))}; });
  const rules_changes = decided().filter(it => spells(D[it.id])).map(it => { const d = D[it.id], u = d.unit_spelling;
    return {item: it.id, change: "unit_spelling", field: "unit", part: u.part, spelling: u.spelling, means: u.means,
            evidence: d.evidence.trim(), evidence_grade: d.evidence_grade || null, evidence_accessed: d.evidence_accessed || null,
            justification: d.justification.trim()}; });
  const deferred = Q.items.filter(it => isDeferred(D[it.id])).map(it => ({item: it.id, kind: it.kind, keys: it.keys,
    unit: it.unit || null, reason: D[it.id].deferred.reason.trim(), deferred_on: D[it.id].deferred.at}));
  for (const x of items) x.unit = Q.items.find(it => it.id === x.item).unit || null;
  for (const x of rules_changes) x.unit = x.spelling;
  const out = {format: FORMAT, source: Q.source, queue_as_of: Q.as_of, ledger_sha256: Q.ledger_sha256,
               written_at: new Date().toISOString(), items, rules_changes, deferred};
  const a = el("a", {href: URL.createObjectURL(new Blob([JSON.stringify(out, null, 1) + "\n"], {type: "application/json"})),
                     download: "decisions-" + Q.source + ".json"});
  document.body.append(a); a.click(); a.remove();
});
document.getElementById("load").addEventListener("change", e => {
  const f = e.target.files[0]; if (!f) return;
  f.text().then(text => {
    const doc = JSON.parse(text);
    if (doc.format !== FORMAT || doc.source !== Q.source) { alert("Not a decisions file for this source."); return; }
    const blank = (x, extra) => Object.assign({correction_or_change: "", evidence: "", evidence_accessed: "", evidence_grade: "",
      justification: "", lines: [], unit_spelling: null, deferred: null,
      match: {kind: x.kind, keys: x.keys, unit: x.unit || null}}, extra);
    for (const x of doc.items) {
      const ev = (x.lines[0] || {}).evidence || "", gr = (x.lines[0] || {}).evidence_grade || "";
      D[x.item] = blank(x, {correction_or_change: x.correction_or_change || "", evidence: ev, evidence_accessed: x.evidence_accessed || "",
                            evidence_grade: gr, justification: x.justification || "", lines: x.lines.map(fromRecord)});
    }
    for (const r of doc.rules_changes || []) {
      const d = D[r.item] || (D[r.item] = blank({kind: "unit_mismatch", keys: [r.part], unit: r.spelling},
        {evidence: r.evidence || "", evidence_accessed: r.evidence_accessed || "", evidence_grade: r.evidence_grade || "",
         justification: r.justification || ""}));
      d.unit_spelling = {part: r.part, spelling: r.spelling, means: r.means};
    }
    for (const x of doc.deferred || []) {
      const d = D[x.item] || (D[x.item] = blank(x, {}));
      d.deferred = {reason: x.reason || "", at: x.deferred_on || ""};
    }
    reattach(); save(); draw();
  });
});
document.getElementById("clear").addEventListener("click", () => {
  if (confirm("Clear every decision you entered on this page? Downloaded files are not affected.")) { D = {}; save(); draw(); }
});
reattach(); save(); draw(); updateFooter();
</script>
</body>
</html>
"""
