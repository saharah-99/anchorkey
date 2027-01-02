# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
The review queue as one self-contained HTML page, for the person who decides (D-106).

    html = render(build_queue(...))

Opened from disk, with no server and nothing fetched from the network. The page shows the items
(sortable, filterable) and asks ONE QUESTION per item, each possible answer with what it saves; the
page writes the ledger lines from the answer. A pair is a question about two names, so its answer is
one line for the names. A part is confirmed per CHANNEL: a verdict on the name alone would also cover
boxes nobody has seen, where the same name can sit on a channel the part cannot produce. Channels
whose unit the part does not have start unticked. "Not sure yet" records nothing and the item comes
back. CORRECTION or CHANGE is worked out (a CHANGE has a date). Lines no answer would write can
still be written by hand under Advanced. It never writes the ledger: it downloads a
`decisions.json`, which `anchorkey labels record` checks and writes, each item whole or not at all. A unit
spelling (this typed unit means a unit the part has) is a rules change, exported apart under
`rules_changes` (D-107): the typed value is never rewritten.

The reviewer may give a name (optional). It goes with every answer given on the page. An answer loaded
from a file that names somebody else keeps that name until it is changed here; then it is this
reviewer's. The name is never filled in from a proposal.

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
  .g { font-size:12px; padding:1px 7px; border-radius:4px; white-space:nowrap; margin-right:4px; }
  .g.pass { color:var(--pass); background:var(--pass-bg); } .g.mismatch { color:var(--mis); background:var(--mis-bg); }
  .g.unknown { color:var(--unk); background:var(--unk-bg); }
  .note, .warn { padding:6px 10px; border-radius:6px; margin:6px 0; font-size:13px; }
  .note { background:var(--unk-bg); color:var(--unk); }
  .warn { background:var(--mis-bg); color:var(--mis); }
  .grid { display:grid; grid-template-columns:repeat(auto-fill, minmax(210px, 1fr)); gap:8px 12px; }
  .grid label { display:flex; flex-direction:column; font-size:12px; color:var(--muted); gap:3px; }
  .grid label input, .grid label select { color:var(--ink); }
  .line { border:1px dashed var(--line); border-radius:6px; padding:8px; margin-top:8px; }
  .line .head { display:flex; justify-content:space-between; align-items:center; font-size:12px; color:var(--muted); margin-bottom:6px; }
  textarea { width:100%; min-height:48px; }
  .errors { color:var(--mis); font-size:13px; } .ok { color:var(--pass); font-size:13px; font-weight:600; }
  .result { margin:10px 0; min-height:19px; }
  .ask { max-width:980px; } .ask h3 { margin:0 0 6px; font-size:16px; } .ask p { margin:0 0 10px; }
  .ask .grid { margin:10px 0; }
  .ask > label { display:flex; flex-direction:column; font-size:12px; color:var(--muted); gap:3px; } .ask textarea { color:var(--ink); }
  .names { display:flex; gap:12px; flex-wrap:wrap; margin:0 0 10px; }
  .names > div { flex:1 1 260px; border:1px solid var(--line); border-radius:8px; padding:8px 12px; background:#fff; }
  .answers { display:grid; gap:6px; }
  .answer { display:flex; gap:10px; align-items:flex-start; border:1px solid var(--line); border-radius:8px; padding:8px 12px; background:#fff; cursor:pointer; }
  .answer.on { border-color:var(--accent); background:#eef3fb; } .answer input { margin-top:4px; }
  .effect { display:block; color:var(--muted); font-size:13px; }
  details.channels, details.adv { margin-top:10px; } summary { cursor:pointer; font-weight:600; font-size:13px; }
  .pick { display:flex; gap:8px; margin:8px 0; }
  .scroll { max-height:420px; overflow:auto; border:1px solid var(--line); border-radius:8px; background:#fff; margin-top:8px; }
  .scroll table { width:100%; border-collapse:collapse; }
  .scroll td, .scroll th { padding:5px 10px; border-bottom:1px solid #eef0f4; font-size:13px; text-align:left; }
  .scroll th { position:sticky; top:0; background:#fff; color:var(--muted); font-size:12px; }
  .scroll td.num { text-align:right; }
  .status.info { color:var(--muted); font-style:italic; }
  tr.item:focus-visible { outline:2px solid var(--accent); outline-offset:-2px; }
  .how { margin-bottom:12px; } .how ol { margin:6px 0 0; padding-left:20px; }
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
  <details class="how">
    <summary>How this page works</summary>
    <ol>
      <li>Add your name under "Decided by" if you like. It is saved with your answers in the ledger, so use initials if the ledger will be public.</li>
      <li>Click a row. It asks one question; under each answer you see what it saves.</li>
      <li>Pick an answer and add the evidence. A part is confirmed channel by channel; two names are compared once.</li>
      <li>Not sure? Choose "Not sure yet" or leave it. Nothing is saved and it comes back next time.</li>
      <li>Download the file at the bottom. Nothing reaches the ledger until that file is recorded.</li>
    </ol>
  </details>
  <div class="controls">
    <input type="search" id="q" placeholder="Filter: key, spelling, box, channel, title">
    <select id="kind"><option value="">All kinds</option></select>
    <label class="muted"><input type="checkbox" id="undecided"> Undecided only</label>
    <span class="muted" id="count"></span>
    <label class="muted" style="margin-left:auto">Decided by (optional) <input id="who" size="16" maxlength="80" autocomplete="name" placeholder="name or initials"></label>
  </div>
  <table class="items">
    <thead><tr>
      <th data-sort="rows">Readings</th><th data-sort="kind">Question</th><th data-sort="keys">Name</th>
      <th data-sort="boxes">Boxes</th><th data-sort="channels">Channels</th><th data-sort="status">Your answer</th>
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
  <button id="clear">Clear my answers</button>
  <button class="primary" id="download">Download decisions.json</button>
</footer>
<script type="application/json" id="queue">__DATA__</script>
<script>
"use strict";
const FORMAT = "__FORMAT__";
const Q = JSON.parse(document.getElementById("queue").textContent);
const ACTIONS = ["is_entity", "not_an_entity", "same_as", "distinct_from"];
const SCOPES = ["key", "title", "box", "box+title", "channel"];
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
const plural = (n, w) => n.toLocaleString() + " " + w + (n === 1 ? "" : "s");
const KIND = {candidate_pair: "Two names", no_verdict: "Part not confirmed", unit_mismatch: "Odd unit",
              value_range: "Odd values", identity_change: "Label changed"};
const channelsOf = it => it.boxes.flatMap(b => b.channels.map(c => Object.assign({entity_id: b.entity_id}, c)));
// A label change is a question only when the model name changed; a new title or unit names no other part.
const swappable = it => it.kind === "identity_change" && it.keys.length === 2 && it.keys[0] !== it.keys[1];
const isInfo = it => it.kind === "value_range" || (it.kind === "identity_change" && !swappable(it));

// ---- the questions, their answers and what each answer does ----
function question(it) {
  const k = it.keys;
  if (it.kind === "candidate_pair") return "Are " + k[0] + " and " + k[1] + " the same part?";
  if (it.kind === "no_verdict") return "Are these channels really a " + k[0] + "?";
  if (it.kind === "unit_mismatch") return "The rules list no unit " + it.unit + " for a " + k[0] + ". What is going on?";
  if (swappable(it)) return "The label changed from " + k[0] + " to " + k[1] + ". Was the part swapped?";
  return "Nothing to decide here.";
}
function answers(it) {
  const k = it.keys, unsure = ["unsure", "Not sure yet", "Saves nothing. The question comes back next time."];
  if (it.kind === "candidate_pair") return [
    ["different", "Different parts", "Saves one line: " + k[0] + " and " + k[1] + " are never merged, in any box. It does not confirm any channel."],
    ["same", "Same part, one name is a misspelling", "Saves one line: every channel with the wrong name counts as the right one, in every box, including boxes pulled later."],
    unsure];
  const none = "Saves one line per ticked channel: silver keeps the readings but names no part for them.";
  if (it.kind === "no_verdict") return [
    ["yes", "Yes, the ticked channels are a " + k[0], "Saves one line per ticked channel. Unticked channels stay undecided, and new boxes will ask again."],
    ["other", "No, they are another part", "Saves one line per ticked channel: it counts as the part you name."],
    ["none", "No, " + k[0] + " is not a part name", none],
    unsure];
  if (it.kind === "unit_mismatch") return [
    ["means", "It is another way to write a unit this part has", "Saves a change to the rules file, for you to apply. The typed unit is never rewritten."],
    ["other", "The channel is another part", "Saves one line per ticked channel: it counts as the part you name."],
    ["none", "It is not a " + k[0] + ", and the real part is unknown", none],
    unsure];
  if (swappable(it)) return [
    ["swapped", "Yes, the part was swapped", "Saves two lines: " + k[0] + " before the date, " + k[1] + " from the date on."],
    ["label", "No, only the label was fixed", "Saves two lines: the channel was a " + k[1] + " all along, also under the old name."],
    unsure];
  return [];
}
const usesTicks = d => ["yes", "other", "none"].includes(d.answer);
const defaultTick = (it, answer, c) => answer !== "yes" || c.guard[it.keys[0]] !== "mismatch";
function setTicks(it, d) {
  // Every channel gets an explicit tick, so one that a later pull adds is seen to be new.
  d.ticks = {};
  for (const c of channelsOf(it)) d.ticks[c.sensor_id] = defaultTick(it, d.answer, c);
}
const ticked = (it, d) => channelsOf(it).filter(c => d.ticks[c.sensor_id]);
// How the ledger wants a typed name: lower case, no spaces, hyphens or underscores (it checks again).
const asKey = s => (s || "").toLowerCase().replace(/[\s_\-]+/g, "");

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
// Who is answering: one name per page, kept beside the answers (not in D, whose keys are item ids).
const who = document.getElementById("who");
try { who.value = localStorage.getItem(SKEY + "|decided_by") || ""; } catch (e) {}
who.addEventListener("input", () => { try { localStorage.setItem(SKEY + "|decided_by", who.value); } catch (e) {} });
// An answer loaded from a file keeps the name it came with; any other answer is this reviewer's.
const decidedBy = d => d.decided_by || who.value.trim();
function save() { try { localStorage.setItem(SKEY, JSON.stringify(D)); } catch (e) {} updateFooter(); }

function blank(it) {
  return {v: 2, match: {kind: it.kind, keys: it.keys, unit: it.unit || null}, answer: "", evidence: "", evidence_accessed: "",
          evidence_grade: "", justification: "", ticks: {}, part: "", right: "", means: "", swapped_at: ts((it.change || {}).first_seen_new),
          reason: "", lines: [], hint: ""};
}
function fromRecord(r) {
  const scope = r.sensor_id ? "channel" : r.entity_id ? (r.label ? "box+title" : "box") : r.label ? "title" : "key";
  return {action: r.action || "is_entity", key: r.key || "", canonical: r.canonical || "", other: r.other || "",
          scope, label: r.label || "", entity_id: r.entity_id || "", sensor_id: r.sensor_id || "",
          valid_from: r.valid_from || "", valid_to: r.valid_to || "", note: r.note || ""};
}
// Which answer do these ledger lines give? Lines no answer would write are kept as they are ("custom").
function readLines(it, d, lines) {
  if (!lines.length) return;
  const L = lines.map(fromRecord), k = it.keys, one = L[0];
  const plain = L.every(l => !l.valid_from && !l.valid_to && !l.note);
  const same = (a, b) => JSON.stringify([...a].sort()) === JSON.stringify([...b].sort());
  if (it.kind === "candidate_pair") {
    if (L.every(l => l.action === "is_entity")) {
      d.hint = "Your saved lines confirmed channels one by one, which does not say whether the two names are one part. Your evidence is kept; please choose an answer.";
      return;
    }
    if (plain && L.length === 1 && one.scope === "key") {
      if (one.action === "distinct_from" && same([one.key, one.other], k)) { d.answer = "different"; return; }
      if (one.action === "same_as" && same([one.key, one.canonical], k)) { d.answer = "same"; d.right = one.canonical; return; }
    }
  } else if (swappable(it)) {
    const c = channelsOf(it)[0], here = L.every(l => l.scope === "channel" && l.sensor_id === c.sensor_id && !l.note);
    const o = L.find(l => l.key === k[0]), n = L.find(l => l.key === k[1]);
    if (here && L.length === 2 && o && n && n.action === "is_entity" && !n.valid_to && !o.valid_from) {
      if (o.action === "is_entity" && o.valid_to && o.valid_to === n.valid_from) { d.answer = "swapped"; d.swapped_at = n.valid_from; return; }
      if (o.action === "same_as" && o.canonical === k[1] && plain) { d.answer = "label"; return; }
    }
  } else if (!isInfo(it)) {
    const known = new Set(channelsOf(it).map(c => c.sensor_id));
    const a = {is_entity: "yes", same_as: "other", not_an_entity: "none"}[one.action];
    if (a && !(a === "yes" && it.kind === "unit_mismatch") && plain &&
        L.every(l => l.action === one.action && l.canonical === one.canonical && l.key === k[0] && l.scope === "channel" && known.has(l.sensor_id))) {
      d.answer = a; d.part = one.canonical;
      const on = new Set(L.map(l => l.sensor_id));
      for (const s of known) d.ticks[s] = on.has(s);
      return;
    }
  }
  d.answer = "custom"; d.lines = L;
}
function seed(it) {
  // A new decision starts from the queue's proposal, if any, else from earlier evidence for the part.
  const d = blank(it), p = it.proposal || {}, ev = it.earlier_evidence;
  for (const f of ["evidence", "evidence_accessed", "evidence_grade", "justification"]) d[f] = p[f] || "";
  if (p.unit_spelling && p.unit_spelling.means) { d.answer = "means"; d.means = p.unit_spelling.means; }
  else if ((p.lines || []).length) readLines(it, d, p.lines);
  else if (p.verdict) {
    d.answer = {candidate_pair: {distinct_from: "different"}, no_verdict: {is_entity: "yes", not_an_entity: "none"}}[it.kind]?.[p.verdict] || "";
    if (usesTicks(d)) setTicks(it, d);
  }
  if (ev && !d.evidence) {
    d.evidence = ev.evidence || ""; d.evidence_grade = ev.evidence_grade || ""; d.evidence_accessed = ev.evidence_accessed || "";
    d.justification = "Same part and evidence as ledger line " + ev.seq + ".";
  }
  return d;
}
// Opening an item saves its decision at once, so it survives a reload.
function decision(it) { if (!D[it.id]) { D[it.id] = seed(it); save(); } return D[it.id]; }

// Work saved by the earlier page (lines, no answer): the evidence is kept and the answer read from the lines.
function upgrade(it, old) {
  const d = blank(it);
  for (const f of ["evidence", "evidence_accessed", "evidence_grade", "justification"]) d[f] = old[f] || "";
  if (old.deferred) { d.answer = "unsure"; d.reason = old.deferred.reason || ""; }
  else if (old.unit_spelling && old.unit_spelling.means && !(old.lines || []).length) { d.answer = "means"; d.means = old.unit_spelling.means; }
  else readLines(it, d, old.lines || []);
  return d;
}
function reattach() {
  // Move each saved decision whose id is not in this queue onto the item asking the same question.
  const ids = new Set(Q.items.map(it => it.id)), byMatch = {}, orphans = [];
  for (const it of Q.items) byMatch[matchOf(it)] = it;
  for (const [id, d] of Object.entries(D)) {
    if (ids.has(id)) continue;
    const it = d.match && byMatch[matchOf(d.match)];
    if (it && !D[it.id]) { D[it.id] = d; delete D[id]; }
    else orphans.push(d.match || {kind: "?", keys: [id]});
  }
  for (const it of Q.items) if (D[it.id] && D[it.id].v !== 2) D[it.id] = upgrade(it, D[it.id]);
  const g = document.getElementById("orphans");
  g.replaceChildren();
  if (orphans.length) g.append(el("div", {class: "warn"}, orphans.length + " saved decision(s) match no item in this queue " +
    "(already recorded and no longer asked, or the question changed): " + orphans.map(m => (KIND[m.kind] || m.kind) + " " + m.keys.join("/") + (m.unit ? " " + m.unit : "")).join("; ") +
    ". They are kept in this browser, but they are not in the downloaded file."));
}

// ---- from an answer to ledger lines ----
function buildLines(it, d) {
  const k = it.keys, line = (action, key, over) => Object.assign(fromRecord({action, key}), over || {});
  const at = c => ({scope: "channel", entity_id: c.entity_id, sensor_id: c.sensor_id});
  const c0 = channelsOf(it)[0];
  switch (d.answer) {
    case "different": return [line("distinct_from", k[0], {other: k[1]})];
    case "same": return d.right ? [line("same_as", k.find(x => x !== d.right), {canonical: d.right})] : [];
    case "yes": return ticked(it, d).map(c => line("is_entity", k[0], at(c)));
    case "other": return ticked(it, d).map(c => line("same_as", k[0], {canonical: asKey(d.part), ...at(c)}));
    case "none": return ticked(it, d).map(c => line("not_an_entity", k[0], at(c)));
    case "swapped": return [line("is_entity", k[0], {valid_to: d.swapped_at, ...at(c0)}), line("is_entity", k[1], {valid_from: d.swapped_at, ...at(c0)})];
    case "label": return [line("same_as", k[0], {canonical: k[1], ...at(c0)}), line("is_entity", k[1], at(c0))];
    case "custom": return d.lines;
  }
  return [];
}
// CORRECTION: it was always so. CHANGE: it became so on a date, so some line carries one.
const correctionOrChange = lines => lines.some(l => l.valid_from || l.valid_to) ? "CHANGE" : "CORRECTION";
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

// ---- validation, mirroring what the ledger will check first ----
function problems(it, d) {
  const out = [];
  if (!d || !d.answer || d.answer === "unsure") return out;
  if (d.answer === "same" && !d.right) out.push("choose which name is right");
  if (d.answer === "means" && !d.means) out.push("choose the unit it means");
  if (d.answer === "other" && !asKey(d.part)) out.push("name the part");
  if (d.answer === "other" && asKey(d.part) === it.keys[0]) out.push("that is the name it already has");
  if (usesTicks(d) && !ticked(it, d).length) out.push("tick at least one channel");
  if (d.answer === "swapped" && !TS.test(d.swapped_at)) out.push("the swap date must look like 2026-12-01T00:00:00Z");
  if (d.answer === "custom") {
    if (!d.lines.length) out.push("add at least one line");
    d.lines.forEach((l, i) => {
      const n = "line " + (i + 1) + ": ";
      if (!l.key.trim()) out.push(n + "key is required");
      if (l.action === "same_as" && !l.canonical.trim()) out.push(n + "same_as needs the right name");
      if (l.action === "same_as" && l.canonical.trim() === l.key.trim()) out.push(n + "the right name is the key itself");
      if (l.action === "distinct_from" && !l.other.trim()) out.push(n + "distinct_from needs the other name");
      if ((l.scope === "title" || l.scope === "box+title") && !l.label.trim()) out.push(n + "a title scope needs the title");
      if (["box", "box+title", "channel"].includes(l.scope) && !l.entity_id) out.push(n + "choose the box");
      if (l.scope === "channel" && !l.sensor_id) out.push(n + "choose the channel");
      for (const f of ["valid_from", "valid_to"]) if (l[f] && !TS.test(l[f])) out.push(n + f + " must look like 2026-12-01T00:00:00Z");
      if (l.valid_from && l.valid_to && l.valid_from >= l.valid_to) out.push(n + "valid_from must be before valid_to");
    });
  }
  if (!d.evidence.trim()) out.push("add the evidence link");
  if (!d.evidence_accessed) out.push("add the date you opened the evidence");
  if (!d.evidence_grade) out.push("choose how strong the evidence is");
  return out;
}
function status(it) {
  const d = D[it.id];
  if (!d || !d.answer) return isInfo(it) ? ["info", "for information"] : ["todo", "undecided"];
  if (d.answer === "unsure") return ["defer", "not sure yet"];
  if (problems(it, d).length) return ["bad", "incomplete"];
  const n = buildLines(it, d).length;
  return ["done", {different: "different parts", same: "same part: " + d.right, yes: plural(n, "channel") + " confirmed",
    other: plural(n, "channel") + " → " + asKey(d.part), none: plural(n, "channel") + ": no part", means: it.unit + " means " + d.means,
    swapped: "swapped " + day(d.swapped_at), label: "label fixed", custom: plural(n, "own line")}[d.answer]];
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
for (const [k, n] of Object.entries(byKind)) summary.append(el("span", {class: "chip"}, (KIND[k] || k) + ": " + n));
const vr = Q.value_range || {};
summary.append(el("span", {class: "chip"}, "value range: " + (vr.fit || 0) + " fit · " + (vr.misfit || 0) + " misfit · " + (vr.unknown || 0) + " unknown"));
const kindSel = document.getElementById("kind");
for (const k of Object.keys(byKind)) kindSel.append(el("option", {value: k}, KIND[k] || k));
if ((Q.ledger_warnings || []).length) {
  const g = document.getElementById("globalwarn");
  g.append(el("div", {class: "warn"}, Q.ledger_warnings.length + " ledger warning(s): allowed, worth a look. They are shown on the items they concern."));
}

// ---- table ----
let sortKey = "rows", sortDir = -1, open = new Set(), statusCells = {};
const val = (it, k) => ({rows: it.impact.rows, kind: KIND[it.kind] || it.kind, keys: it.keys.join(" "), unit: it.unit || "",
  boxes: it.impact.boxes, channels: it.impact.channels, status: status(it)[1]})[k];
document.querySelectorAll("th[data-sort]").forEach(th => th.addEventListener("click", () => {
  const k = th.dataset.sort; sortDir = (sortKey === k) ? -sortDir : (["rows", "boxes", "channels"].includes(k) ? -1 : 1); sortKey = k; draw();
}));
for (const id of ["q", "kind", "undecided"]) document.getElementById(id).addEventListener("input", draw);

function matches(it, q) {
  if (!q) return true;
  const hay = [KIND[it.kind], it.why, ...it.keys, it.unit || "", ...it.impact.spellings, ...it.impact.titles, ...it.impact.units,
    ...it.boxes.flatMap(b => [b.entity_id, ...b.channels.flatMap(c => [c.sensor_id, c.title || "", c.model || ""])])].join(" ").toLowerCase();
  return q.toLowerCase().split(/\s+/).every(w => hay.includes(w));
}
function drawStatus(it) {
  const [cls, txt] = status(it), cell = statusCells[it.id];
  if (cell) cell.replaceChildren(el("span", {class: "status " + cls}, txt));
}
function draw() {
  const q = document.getElementById("q").value.trim(), kind = kindSel.value, und = document.getElementById("undecided").checked;
  const rows = Q.items.filter(it => (!kind || it.kind === kind) && matches(it, q) && (!und || !["done", "info"].includes(status(it)[0])));
  rows.sort((a, b) => { const x = val(a, sortKey), y = val(b, sortKey); return (x < y ? -1 : x > y ? 1 : 0) * sortDir; });
  const tb = document.getElementById("tbody"); tb.replaceChildren(); statusCells = {};
  for (const it of rows) {
    statusCells[it.id] = el("td", {});
    const toggle = () => { if (open.has(it.id)) open.delete(it.id); else { open.add(it.id); decision(it); } draw(); };
    tb.append(el("tr", {class: "item", tabindex: "0", "aria-expanded": open.has(it.id) ? "true" : "false", onclick: toggle,
                        onkeydown: e => { if (e.key === "Enter") toggle(); }},
      el("td", {class: "num"}, it.impact.rows.toLocaleString()), el("td", {}, el("span", {class: "kind"}, KIND[it.kind] || it.kind)),
      el("td", {}, it.keys.join(" ↔ "), it.unit ? el("span", {class: "muted"}, " · " + it.unit) : null,
        (it.warnings || []).length ? el("span", {class: "g mismatch", style: "margin-left:6px"}, "⚠ " + it.warnings.length) : null),
      el("td", {class: "num"}, it.impact.boxes), el("td", {class: "num"}, it.impact.channels), statusCells[it.id]));
    drawStatus(it);
    if (open.has(it.id)) {
      const cell = el("td", {colspan: 6});
      drawDetail(it, cell);
      tb.append(el("tr", {class: "detail"}, cell));
    }
  }
  document.getElementById("count").textContent = rows.length + " of " + Q.items.length + " items";
}

// ---- one item: the question, the answers, the evidence, then the channels ----
function field(labelText, input) { return el("label", {}, labelText, input); }
const sel = (opts, cur) => { const s = el("select", {}); for (const [v, t] of opts) s.append(el("option", {value: v}, t)); s.value = cur || ""; return s; };

function drawDetail(it, cell) {
  const d = decision(it), mine = () => { delete d.decided_by; }, again = () => { mine(); save(); drawStatus(it); drawDetail(it, cell); };
  const foot = el("div", {class: "result"});
  const refresh = () => { mine(); save(); drawStatus(it); drawResult(it, d, foot); };
  const bind = (input, obj, key) => { input.value = obj[key] || ""; input.addEventListener("input", () => { obj[key] = input.value; refresh(); }); return input; };
  const wrap = el("div", {class: "ask"});

  for (const w of it.warnings || []) wrap.append(el("div", {class: "warn"}, "Ledger warning: " + w));
  wrap.append(el("h3", {}, question(it)));
  if (it.kind === "candidate_pair") wrap.append(names(it));
  else if (!swappable(it)) wrap.append(el("p", {class: "muted"}, it.why));
  if (it.kind === "value_range") wrap.append(el("p", {}, "The part name may well be right: the values or the unit are not. The readings stay in silver, flagged. No answer is needed."));
  else if (isInfo(it)) wrap.append(el("p", {}, "The model name is the same; only the title or unit changed."));
  if (swappable(it)) wrap.append(el("p", {class: "muted"}, "The old label was last seen " + (ts(it.change.last_confirmed_old) || "at an unknown time") +
    ", the new one first " + (ts(it.change.first_seen_new) || "at an unknown time") + "."));
  const pr = it.proposal || {};
  if (pr.no_primary_source) wrap.append(el("div", {class: "agent"}, "Prepared for you: no primary source found. " + (pr.justification || "")));
  else if (pr.justification) wrap.append(el("div", {class: "agent"}, "Prepared for you (" + (pr.evidence_grade || "no grade") + "): " + pr.justification));
  if (d.decided_by && d.answer && d.decided_by !== who.value.trim()) wrap.append(el("div", {class: "agent"}, "Answered by " + d.decided_by + " in the file you loaded. If you change it, it becomes your answer."));
  if (d.hint) wrap.append(el("div", {class: "note"}, d.hint));

  if (d.answer === "custom") wrap.append(advanced(it, d, bind, refresh, again));
  else if (!isInfo(it)) {
    const group = el("div", {class: "answers", role: "radiogroup", "aria-label": question(it)});
    for (const [v, label, effect] of answers(it)) {
      const r = el("input", {type: "radio", name: "a-" + it.id, value: v});
      r.checked = d.answer === v;
      r.addEventListener("change", () => { d.answer = v; d.hint = ""; if (usesTicks(d)) setTicks(it, d); again(); });
      group.append(el("label", {class: "answer" + (r.checked ? " on" : "")}, r, el("span", {}, el("b", {}, label), el("span", {class: "effect"}, effect))));
    }
    wrap.append(group);
  }
  const more = el("div", {class: "grid"});
  if (d.answer === "same") more.append(field("Which name is right?", bind(sel([["", "Choose"], ...it.keys.map(k => [k, k])]), d, "right")));
  if (d.answer === "other") more.append(field("Which part is it?", bind(el("input", {placeholder: "e.g. bme280"}), d, "part")));
  if (d.answer === "means") more.append(field("It means the unit", bind(sel([["", "Choose"], ...(it.part_units || []).map(u => [u, u])]), d, "means")));
  if (d.answer === "swapped") more.append(field("Swapped at (UTC)", bind(el("input", {placeholder: "2026-12-01T00:00:00Z"}), d, "swapped_at")));
  if (d.answer === "unsure") more.append(field("Why? (optional)", bind(el("input", {placeholder: "e.g. no primary source found"}), d, "reason")));
  if (more.children.length) wrap.append(more);

  if (d.answer && d.answer !== "unsure") {
    if (it.earlier_evidence && d.evidence === it.earlier_evidence.evidence) wrap.append(el("div", {class: "agent"},
      "Evidence filled in from ledger line " + it.earlier_evidence.seq + ", which confirmed this part before. Change it if it does not cover these channels."));
    wrap.append(el("div", {class: "grid"},
      field("Evidence link (manufacturer first)", bind(el("input", {type: "url", placeholder: "https://"}), d, "evidence")),
      field("Date you opened it", bind(el("input", {type: "date"}), d, "evidence_accessed")),
      field("How strong is it?", bind(sel([["", "Choose"], ["High", "High: the manufacturer says so"], ["Medium", "Medium: a copy or a seller says so"],
        ["Low", "Low: inferred"]]), d, "evidence_grade"))),
      field("Why, in one line", bind(el("textarea", {}), d, "justification")));
  }
  wrap.append(foot);
  wrap.append(channelTable(it, d, refresh, again));
  if (d.answer !== "custom") wrap.append(el("details", {class: "adv"}, el("summary", {}, "Advanced"),
    el("p", {class: "muted"}, "For rare cases, such as a verdict with an end date. You write the ledger lines yourself, starting from the answer above."),
    el("button", {onclick: () => { d.lines = buildLines(it, d); d.answer = "custom"; again(); }}, "Write the ledger lines myself")));
  cell.replaceChildren(wrap);
  drawResult(it, d, foot);
}
function names(it) {
  // Side by side, what each name is used for: often enough to tell two parts apart.
  const out = el("div", {class: "names"});
  for (const k of it.keys) {
    const cs = channelsOf(it).filter(c => c.key === k), units = {};
    for (const c of cs) units[c.unit || "no unit"] = (units[c.unit || "no unit"] || 0) + 1;
    out.append(el("div", {}, el("b", {}, k), " " + plural(cs.length, "channel") + ", " + plural(cs.reduce((n, c) => n + c.rows, 0), "reading"),
      el("div", {class: "muted"}, Object.entries(units).sort((a, b) => b[1] - a[1]).map(([u, n]) => u + " × " + n).join(" · "))));
  }
  return out;
}
function drawResult(it, d, foot) {
  foot.replaceChildren();
  if (!d.answer) return;
  const bad = problems(it, d);
  if (bad.length) { foot.append(el("div", {class: "errors"}, "Still needed: " + bad.join("; ") + ".")); return; }
  const lines = buildLines(it, d);
  const left = usesTicks(d) ? channelsOf(it).length - lines.length : 0;
  foot.append(el("div", {class: "ok"}, d.answer === "unsure" ? "Nothing will be saved for this one." :
    d.answer === "means" ? "Will save 1 rules change." : "Will save " + plural(lines.length, "ledger line") + (left ? "; " + plural(left, "channel") + " left undecided" : "") + "."));
}
function channelTable(it, d, refresh, again) {
  const cs = channelsOf(it), pick = usesTicks(d), pair = it.kind === "candidate_pair";
  const check = c => {
    if (pair) return c.key;
    const k = it.keys[it.keys.length - 1], g = c.guard[k];
    return el("span", {class: "g " + g}, g === "pass" ? "unit fits" : g === "mismatch" ? "a " + k + " has no unit " + (c.unit || "(none)") : "not checked: the rules list no units for " + k);
  };
  const t = el("table", {}, el("tr", {}, pick ? el("th", {}, "Use") : null, ...["Box", "Channel", "Title", "Unit", "Typed as", "Readings", pair ? "Name" : "Unit check"].map(h => el("th", {}, h))));
  for (const c of cs) {
    let box = null;
    if (pick) {
      box = el("input", {type: "checkbox", "aria-label": "Use channel " + c.sensor_id});
      box.checked = !!d.ticks[c.sensor_id];
      box.addEventListener("change", () => { d.ticks[c.sensor_id] = box.checked; refresh(); });
    }
    const fresh = pick && !(c.sensor_id in d.ticks);
    t.append(el("tr", {}, pick ? el("td", {}, box) : null, el("td", {}, el("code", {title: c.entity_id}, c.entity_id.slice(0, 8))),
      el("td", {}, el("code", {title: c.sensor_id}, c.sensor_id.slice(-6))), el("td", {}, c.title || "—"), el("td", {}, c.unit || "—"),
      el("td", {}, c.model || "—"), el("td", {class: "num"}, c.rows.toLocaleString()),
      el("td", {}, check(c), fresh ? el("span", {class: "g unknown"}, "new since you answered") : null)));
  }
  const all = v => () => { for (const c of cs) d.ticks[c.sensor_id] = v; again(); };
  const out = el("details", {class: "channels"}, el("summary", {}, plural(cs.length, "channel") + " in " + plural(it.boxes.length, "box").replace(/boxs$/, "boxes")),
    pick && cs.some(c => c.guard[it.keys[0]] === "unknown") ? el("div", {class: "note"}, "The rules list no units for " + it.keys[0] +
      ", so nothing was unticked for you. Untick any channel the part cannot measure.") : null,
    pick ? el("div", {class: "pick"}, el("button", {onclick: all(true)}, "Tick all"), el("button", {onclick: all(false)}, "Untick all")) : null,
    el("div", {class: "scroll"}, t));
  for (const b of it.boxes) for (const n of b.notes || []) out.append(el("div", {class: "note"}, "Box " + b.entity_id.slice(0, 8) + ": " + n));
  // Folded for a pair (the answer is about the names); open where ticks decide what is saved.
  out.open = d.unfolded !== undefined ? d.unfolded : !pair;
  out.addEventListener("toggle", () => { if (out.isConnected) d.unfolded = out.open; });
  return out;
}
const SCOPE_HELP = [["key", "every channel typed with this name, in every box, including boxes pulled later"], ["title", "every channel with this name and this title, in every box"],
  ["box", "every channel with this name in one box"], ["box+title", "the channels with this name and title in one box"], ["channel", "one channel"]];
function advanced(it, d, bind, refresh, again) {
  const boxes = it.boxes.map(b => b.entity_id), opts = a => a.map(x => [x, x || "—"]);
  const chansOf = box => (it.boxes.find(b => b.entity_id === box) || {channels: []}).channels.map(c => c.sensor_id);
  const out = el("div", {}, el("p", {}, "You are writing the ledger lines yourself. What each scope covers:"),
    el("ul", {class: "muted"}, SCOPE_HELP.map(([s, h]) => el("li", {}, el("b", {}, s), ": " + h))));
  d.lines.forEach((l, i) => {
    const act = bind(sel(opts(ACTIONS)), l, "action"), scope = bind(sel(opts(SCOPES)), l, "scope"), box = bind(sel(opts(["", ...boxes])), l, "entity_id");
    for (const s of [act, scope, box]) s.addEventListener("change", again);
    out.append(el("div", {class: "line"}, el("div", {class: "head"}, "Ledger line " + (i + 1),
      el("button", {onclick: () => { d.lines.splice(i, 1); again(); }}, "Remove")), el("div", {class: "grid"},
      field("Action", act), field("Name (key)", bind(el("input", {}), l, "key")),
      l.action === "same_as" ? field("Right name", bind(el("input", {}), l, "canonical")) : null,
      l.action === "distinct_from" ? field("Other name", bind(el("input", {}), l, "other")) : null,
      field("Scope", scope),
      (l.scope === "title" || l.scope === "box+title") ? field("Title", bind(el("input", {}), l, "label")) : null,
      ["box", "box+title", "channel"].includes(l.scope) ? field("Box", box) : null,
      l.scope === "channel" ? field("Channel", bind(sel(opts(["", ...chansOf(l.entity_id)])), l, "sensor_id")) : null,
      field("True from (UTC, optional)", bind(el("input", {placeholder: "2026-12-01T00:00:00Z"}), l, "valid_from")),
      field("True until (UTC, optional)", bind(el("input", {placeholder: "2026-12-01T00:00:00Z"}), l, "valid_to")),
      field("Note", bind(el("input", {}), l, "note")))));
  });
  out.append(el("div", {class: "pick"},
    el("button", {onclick: () => { d.lines.push(fromRecord({key: it.keys[0]})); again(); }}, "Add a line"),
    el("button", {onclick: () => { if (!d.lines.length || confirm("Drop the lines you wrote for this item?")) { d.lines = []; d.answer = ""; again(); } }}, "Back to the question")));
  return out;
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
const answered = () => Q.items.filter(it => (D[it.id] || {}).answer);
function exportDoc() {
  const items = [], rules_changes = [], deferred = [], today = new Date().toISOString();
  for (const it of answered()) {
    const d = D[it.id], base = {item: it.id, kind: it.kind, keys: it.keys, unit: it.unit || null}, by = decidedBy(d);
    if (by) base.decided_by = by;
    if (d.answer === "unsure") deferred.push({...base, reason: d.reason.trim() || "not sure yet", deferred_on: today.slice(0, 10)});
    else if (d.answer === "means") rules_changes.push({item: it.id, change: "unit_spelling", field: "unit", part: it.keys[0], spelling: it.unit, unit: it.unit,
      means: d.means, evidence: d.evidence.trim(), evidence_grade: d.evidence_grade || null, evidence_accessed: d.evidence_accessed || null, justification: d.justification.trim(), ...(by ? {decided_by: by} : {})});
    else {
      const lines = buildLines(it, d);
      items.push({...base, correction_or_change: correctionOrChange(lines), justification: d.justification.trim(),
                  evidence_accessed: d.evidence_accessed || null, lines: lines.map(l => record(l, d))});
    }
  }
  return {format: FORMAT, source: Q.source, queue_as_of: Q.as_of, ledger_sha256: Q.ledger_sha256, written_at: today, items, rules_changes, deferred};
}
function updateFooter() {
  const as = answered(), bad = as.filter(it => problems(it, D[it.id]).length), n = {};
  const add = (k, x) => { n[k] = (n[k] || 0) + x; };
  for (const it of as) if (!bad.includes(it)) {
    const d = D[it.id], lines = buildLines(it, d).length;
    if (d.answer === "different") add("pairs different", 1); else if (d.answer === "same") add("pairs the same", 1);
    else if (d.answer === "yes") add("channels confirmed", lines); else if (d.answer === "other") add("channels given another part", lines);
    else if (d.answer === "none") add("channels with no part", lines); else if (d.answer === "means") add("unit spellings", 1);
    else if (d.answer === "swapped" || d.answer === "label") add("label changes", 1); else if (d.answer === "custom") add("own ledger lines", lines);
    else if (d.answer === "unsure") add("not sure", 1);
  }
  const asked = Q.items.filter(it => !isInfo(it)).length, done = as.filter(it => !isInfo(it) && !bad.includes(it)).length;
  document.getElementById("decided").textContent = done + " of " + asked + " questions answered" +
    (Object.keys(n).length ? ": " + Object.entries(n).map(([k, x]) => x.toLocaleString() + " " + k).join(", ") : "") + "." +
    (bad.length ? " Incomplete: " + bad.map(it => it.keys.join("/")).join(", ") + "." : "");
  document.getElementById("download").disabled = !as.length || bad.length > 0;
}
document.getElementById("download").addEventListener("click", () => {
  const a = el("a", {href: URL.createObjectURL(new Blob([JSON.stringify(exportDoc(), null, 1) + "\n"], {type: "application/json"})),
                     download: "decisions-" + Q.source + ".json"});
  document.body.append(a); a.click(); a.remove();
});
function importDoc(doc) {
  // A question in the file replaces the answer here; every other answer stays.
  const byMatch = {}, byId = {};
  for (const it of Q.items) { byMatch[matchOf(it)] = it; byId[it.id] = it; }
  const missed = [];
  const place = (x, q) => {
    const it = byId[x.item] || byMatch[matchOf(q)];
    if (!it) { missed.push(q.keys.join("/")); return null; }
    const d = D[it.id] = blank(it), first = (x.lines || [])[0] || x;
    d.evidence = first.evidence || ""; d.evidence_grade = first.evidence_grade || "";
    d.evidence_accessed = x.evidence_accessed || ""; d.justification = x.justification || "";
    const by = x.decided_by || first.decided_by;
    if (by) d.decided_by = by;
    return [it, d];
  };
  for (const x of doc.items || []) { const p = place(x, x); if (p) readLines(p[0], p[1], x.lines || []); }
  for (const x of doc.rules_changes || []) {
    const p = place(x, {kind: "unit_mismatch", keys: [x.part], unit: x.spelling});
    if (p) { p[1].answer = "means"; p[1].means = x.means; }
  }
  for (const x of doc.deferred || []) { const p = place(x, x); if (p) { p[1].answer = "unsure"; p[1].reason = x.reason || ""; } }
  save(); draw();
  return missed;
}
document.getElementById("load").addEventListener("change", e => {
  const f = e.target.files[0]; if (!f) return;
  f.text().then(text => {
    let doc = null;
    try { doc = JSON.parse(text); } catch (err) { /* told below */ }
    if (!doc || doc.format !== FORMAT || doc.source !== Q.source) { alert("Not a decisions file for this source."); return; }
    const missed = importDoc(doc);
    if (missed.length) alert("Not in this queue, so not loaded: " + missed.join(", "));
  });
  e.target.value = "";
});
document.getElementById("clear").addEventListener("click", () => {
  if (confirm("Clear every answer you gave on this page? Downloaded files are not affected.")) { D = {}; save(); draw(); }
});
reattach(); save(); draw();
</script>
</body>
</html>
"""
