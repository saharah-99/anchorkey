# Changelog

All notable changes to anchorkey. Versions follow [Semantic Versioning](https://semver.org/);
while the version is 0.x, a minor release may contain breaking changes, and they are listed first.

## Unreleased (0.3.0)

### Breaking: missing input now has no key (NULL semantics)
- `natural_key(name)` returns **`None`** when nothing identity-bearing survives normalization
  (an empty string, whitespace only, separators only such as `"---"`, invisible characters only).
  It used to return the placeholder `"unknown"`, which made an empty cell collide with a real
  observed label `"Unknown"`. The literal `"Unknown"` still keys as `"unknown"`.
- `same_entity(a, b)` returns **`False`** when either input is missing, including when both are,
  the way SQL's `NULL = NULL` is not true. It used to return `True` for pairs such as
  `("", "   ")` and `("---", "")`, declaring two blank cells the same sensor.
- `needs_review(a, b)` follows: a pair involving a missing value is never "certainly the same".
- `describe(name)["natural_key"]` is `None` for missing input.

**Migrating:** code that relied on `natural_key(...)` always returning a string should handle
`None` explicitly (for example, keep missing values out of joins and counts rather than grouping
them under a placeholder).

### Added
- `anchorkey demo`: the whole loop (ingest, review page, decisions, silver, checks) on a small bundled
  sample of real openSenseMap readings. Offline, about a second, standard library only; it refuses a
  folder that is not empty.
- Tests on GitHub: Linux, macOS and Windows, on Python 3.11 and 3.14, plus a check that the demo's
  store and ledger are byte-identical on all of them.
- Packaging for PyPI: the source package and the wheel are built and checked on every push, and a
  release publishes exactly the files that were checked.
- `.gitattributes`: every checkout gets the same line endings. Builds record a fingerprint of the
  source rules, and a Windows checkout used to fingerprint the same rules differently.
- `anchorkey.labels`: the effective-dated label ledger. Human identity verdicts live in an
  append-only JSONL file, one per source, with a closed action set (`is_entity`, `not_an_entity`,
  `same_as`, `distinct_from`, `retract`). Each verdict has a valid-time range
  `[valid_from, valid_to)` and a `recorded_at` transaction time; every query takes a mandatory
  `as_of`. Keys are checked by identity regime (`user_typed`, `platform_keyed`, `curated`), and a
  verdict can be narrowed to one label or one entity to settle a key-versus-label conflict.
  `export_mapping(ledger, as_of=...)` returns the resolutions as a plain table, with the SHA-256
  of the ledger prefix visible at `as_of`, which later appends do not change.
- `anchorkey labels add` and `anchorkey labels validate` (console script, standard library only).
- Ledger scope and checks: a verdict can name one channel (`entity_id` + `sensor_id`, the most
  specific scope) and carry an optional `evidence_grade` (High, Medium, Low); both are in
  `export_mapping` (`specificity` 4 for a channel). The ledger enforces one-step resolution
  directly: wherever `a`'s winning verdict is `same_as a -> b`, `b`'s is nothing or `is_entity b`,
  checked exactly over the finite cells the verdicts name, so scopes that never meet no longer
  refuse each other and a fix in one box that an alias also reaches must be recorded for the
  alias too (the error names the missing line). `append_batch()` records several lines as one
  decision (all or nothing, one `recorded_at`, a `batch` stamp; retracting one line retracts the
  batch); `append_batches()` records independent decisions in one write, each withdrawn on its own;
  `withdrawn_by(ledger, seq)` lists what a retract would take, and `labels add --action retract`
  refuses to take more than the line it names unless given `--whole-batch`. Every write is a flushed
  temp file swapped in. `labels.warnings()` and
  `anchorkey labels warnings` list misspelling aliases that resolve differently from their
  canonical somewhere: allowed, shown, never errors.
- `decided_by`: any ledger line may say who made the decision. It is optional free text, set with
  `labels add --decided-by` or once at the top of the review page, and exported by `export_mapping`.
  It changes no resolution and is not copied to silver rows, which reach it through `verdict_seq`.
  On the page, an answer loaded from somebody else's file keeps their name until it is changed.
- `anchorkey.candidates`: the review queue. A deletion-neighbourhood index proposes every pair
  of keys within an edit distance (default: at most 2 edits, both keys at least 4 characters)
  without comparing all pairs, and returns exactly what the all-pairs comparison would.
  `CandidateIndex.add()` returns only the pairs a new key creates. Given a ledger, `as_of` and
  `valid_at`, `candidate_pairs()` drops pairs the ledger has decided (same canonical key, a
  `not_an_entity` side, or a `distinct_from` verdict); `split_decided()` also returns which
  ledger lines decided each dropped pair. Two keys that are both real parts are not assumed
  distinct.
- `anchorkey.manifest`: the capture record. A `Recorder` writes one run folder per capture of a
  public API (`captures.jsonl`, one line per request, and `manifest.json`), with sorted keys and
  `\n` line endings so the same content gives the same bytes; `verify_run` checks a folder
  against its own record (every stored response's hash, the log's hash, order and closed sets).
  The module does no networking. Host gaps are measured as idle time between one request
  finishing and the next starting, so retry backoff is not mistaken for the host being away; a
  5xx answer is a source gap and no answer is a network gap; clock skew is measured on the
  attempt that carried the server's `Date`. `derive_host_gaps` recomputes host gaps from an
  existing log under that rule.
- `anchorkey.rules`: one TOML rules file per source says where identity lives in its data. The
  file is closed (any unknown key is a load error, so no similarity-merge setting can be
  written), and each identity field declares one of three regimes: `user_typed` (the key is the
  natural key of a typed string), `platform_keyed` (the platform's code is the key, kept
  verbatim; the typed name beside it is recorded as a label and checked, never keyed) and
  `curated` (a controlled code; one outside the declared vocabulary is flagged). A redaction
  path that would remove an identity field is refused.
- `anchorkey.pipeline`: the reference adapters. Bundled rules files for openSenseMap
  (`user_typed`), Smart Citizen (`platform_keyed`) and Sensor.Community (`curated`, a control)
  run through one generic extractor; no per-source code. `redact()` removes declared fields in
  memory before anything is stored, so a capture records the hash of what was received and the
  hash of what was kept. `identity_report()` lists, per field, the spelling families, the labels
  under each key, key-versus-label conflicts, unseen codes and the pairs to review.
- openSenseMap's platform migration: box detail responses now include the owner's account id
  (`user`, `userId`) and MQTT settings (`integrations`); the openSenseMap rules file drops them
  before storage. `redact()` returns a response unchanged when none of the declared fields is
  present. `manifest.measurement_summary` reads both measurement formats (`createdAt` and the new
  `time`) and reports times as RFC 3339 UTC.
- `manifest.clock_verdict()`: which clock a capture may trust. If the source's clock differs from
  the local one by more than 2 minutes, an independent second server decides; if the two servers
  disagree, an authoritative UTC source breaks the tie; if no two agree, nothing time-based is
  computed.

- Rules files take two optional tables. `[cadence]`: how often to ask a source (`range_catchup` or
  `latest_state`, an interval, and a slower interval once nothing new has arrived for a while);
  the back-off reacts only to whether new readings arrived, never to their values, and there is no
  key that could make it. `[noise_filter]`: deadband bounds matched on identity keys, with optional
  range limits whose readings are counted and flagged. `anchorkey.pipeline.cadence` (`next_interval`,
  `replay`) and `anchorkey.pipeline.noise` (`deadband`, `bounds_for_sensors`) implement them. The
  bundled openSenseMap rules poll hourly (every 6 hours once silent for an hour) and carry deadband
  bounds from the HDC1080, AM2302 (DHT22), BME280 and SDS011 datasheets. Two typed units are read
  as the unit the part has: `%RF` on a BME280 (relative humidity) and `µg/cm³` on an SDS011 (`µg/m³`).

- `anchorkey.pipeline.sink`: a local JSON Lines store, one file per sensor per UTC day. A reading's
  key comes from the data alone (source, entity, sensor, time), so writing the same readings again,
  in any order or batching, leaves the files byte for byte unchanged. A reading that comes back with
  a different value is kept as first seen and logged to `conflicts.jsonl`; values are compared as
  numbers where possible. Files are replaced atomically. Given the capture that delivered them,
  new rows carry their lineage (`capture_run`, `capture_seq`, `capture_sha256` of the stored
  response, and `server_time`, its HTTP `Date`); a duplicate or a revision keeps the first.
  Identity rows keep the channel title as `label` (control and format characters cleaned out, a
  blank title is none) and as sent (`label_raw`); the openSenseMap rules read it with a new
  optional `label` path on `user_typed` fields.
- `anchorkey.pipeline.store`: the logs beside the local store, and crash safety. `changes.jsonl`
  gets one line per (box, channel, day) a pass added rows to; `identity_timeline.jsonl` one line
  whenever a channel's typed model, unit or title changes (a change back included), with the
  `Date` it was first seen and the `Date` the old identity was last confirmed. Both are read by
  position, never by time. Every writer holds an OS lock (`state/anchorkey.lock`, released by
  the OS if the process dies; a multi-pass run takes it per pass). A pass writes a `pulling`
  marker before its first write and removes it at the end; the next pull repairs a crashed run
  first. `anchorkey repair --run RUN` appends what a crashed run should have logged, counted from
  bronze rows' `capture_run` (detail requests included), and never rewrites a line;
  `anchorkey repair --rebuild` regenerates both logs from bronze and the captures, ordering
  captures by `seq` within a run, and renames the replaced files aside. `anchorkey run` stores
  each reading's lineage, counts fetched rows it skips by reason (`null_value`, `missing_field`)
  in the pass report, saves identity confirmations right after each detail request, and writes
  the run manifest as soon as the clock is checked; the conflict log names the capture that
  disagreed.
- `anchorkey.pipeline.queue` and `anchorkey queue`: the review queue for a local store, one item
  per identity question (never per row), sorted by rows affected: candidate key pairs and keys
  the ledger leaves open at some observed time (a verdict is checked at the ends of the observed
  span and at every verdict boundary inside it), units the rules do not list for a model, values
  whose 5th-95th percentile lies outside a recorded measurement range, and channel identity
  changes; channels with no natural key are listed apart. Each item shows its impact and, per
  box, every channel with the key and a guard answer (pass, mismatch, or unknown, never taken as a
  pass); the proposal fields are left for the person who verifies the item at the source.
  `anchorkey queue --html FILE` writes the queue as one self-contained page (no server, nothing
  fetched): sortable and filterable items, guard answers colour-coded, ledger warnings and notes
  on the items they concern, and per item the fields to decide; it downloads a `decisions.json`
  and never writes the ledger. Store values (free user text) are shown as text, never as markup.
  On a unit item the page also takes a unit spelling (this typed unit means a unit the part has),
  exported apart under `rules_changes`: a rules change, never a rewrite of the typed value.
  `anchorkey queue --proposals FILE` pre-fills items from prepared proposals
  (`anchorkey-proposals/1`), matched by kind, keys and unit; unmatched ones are reported.
  On the page, any item can be deferred with a reason (nothing is recorded; it comes back
  undecided), and saved decisions re-attach to their question by kind, keys and unit when a later
  pull changes an item's id; ones that match no item are shown, not dropped. Work in progress is
  kept per store (the queue's `store_id`, a hash of the store folder), so two stores of one source,
  which ask the same questions, never mix their decisions; opening an item saves it at once.
- The page asks one question per item and writes the ledger lines from the answer; under each answer
  it says what that answer saves. Two names are compared by one line for the names; a part is
  confirmed per channel, with channels whose unit the part does not have unticked at the start.
  CORRECTION or CHANGE is worked out. Lines no answer would write can be written under Advanced.
- The queue gives each channel its natural key and, for a part confirmed before, the earlier
  evidence. A confirmed channel without readings is no longer asked again, nor is an odd unit on a
  channel the ledger says is another part.
- `anchorkey labels record DECISIONS --ledger L --source S [--recorded-at TS] [--dry-run]`: records
  the page's decisions, each item whole or not at all, and each channel as a batch of its own so one
  can be corrected without the others; an item the ledger refuses is
  reported with the ledger's message and nothing is written for it. The justification, CORRECTION
  or CHANGE and evidence date go into each line's note. Deferred items record nothing; unit
  spellings are printed as the exact rules-file edit, never written. `recorded_at` comes from a
  clock checked against the source (refused if unresolved, unless given).
- `anchorkey.pipeline.checkpoint`: per-sensor `caught_up_to` and per-box probe times, saved
  atomically, refusing to move backwards. Written after the sink, so a crash between the two
  repeats a window instead of losing it.

- `anchorkey run --source S --entities FILE --out DIR [--passes N]`: polls a list of boxes on the rules'
  cadence into the local sink, on your own machine. Each pass is a recorded capture (anchorkey.manifest;
  detail responses redacted first) and starts by checking the local clock against the source's, a
  second server and NTP. Active boxes are caught up from each sensor's checkpoint; dormant boxes get
  one probe per box; a failed request never counts as silence. Late data: `[cadence]`
  `recheck_previous_day` fetches the previous day again daily and `sweep_days` the previous 2N days
  every N days, for sensors that reported in that window, so a reading up to N days late is caught
  wherever the sweep falls; neither reaches before a box's first lookback. Readings found that way are
  logged to `late_arrivals.jsonl`. New optional `[requests]` rules table (URL templates, chunk size, pacing).
  The run's schedule is `pipeline.cadence` itself, so it polls exactly when `replay` says.

- `anchorkey silver` (`anchorkey.pipeline.silver`): a local store's readings resolved to anchors, each
  at its own time: reading, then the identity in force, then the verdict in force, then the deadband.
  Every row points back to its bronze row, its two captures and its ledger line. A build rebuilds
  only what changed (found by log position, never by time) and leaves exactly the bytes a full build
  would; `--replay N --to DIR` makes any past build again from its manifest, or refuses and names the
  input that changed. `value` is always a JSON number where the reading is one. A build uses only
  verdicts recorded before it started; if it leaves any out, it says how many on standard error and
  from what time a new build will use them.
- `anchorkey silver --check-silver` makes the build a second time, compares the bytes, and checks the
  ledger's times for overlaps and gaps. It prints the results and exits 1 if one must not happen.
  Standard library only (`anchorkey.pipeline.check`); `run_bench.py --check-silver` uses the same code.
- `anchorkey export --out STORE --to FILE.parquet` writes silver to one Parquet file (needs the `duckdb`
  extra). The JSON Lines files stay the record. The file names the build it came from in its metadata,
  and a silver value that is not a number goes to `value_text` instead of being lost.
- `benchmarks/` (not part of the package; `pip install -e ".[bench]"`): `run_bench.py` runs any
  `anchorkey` command unchanged and writes `run_metrics.json` beside the store: stage timings, sampled
  peak memory, CPU and DuckDB spill, and bytes on disk. `--check-silver` replays a silver build and
  fills the invariants it can answer for.
  `monitor.py` also opens a DuckDB connection with memory, thread and spill limits and a JSON profile.
  What was not measured is `null`, never 0.
- See the data in SQL: `examples/duckdb_join.py` and `examples/sql/what_was_measured.sql` join what
  `anchorkey run` stored to a label ledger exported with `export_mapping`, in DuckDB: typed name, natural
  key, part (or "(awaiting review)"), unit, readings. The run now also stores what each sensor is
  (`identity/<source>/<entity>.jsonl`, keyed by the data like the readings). New optional extra:
  `pip install -e ".[duckdb]"`; the kernel and the pipeline still need nothing outside the standard library.

### Changed
- Python 3.11 or newer is required (was 3.10).
- Packaging metadata uses an SPDX licence expression (`Apache-2.0`) and ships `LICENSE` and `NOTICE`.

### Fixed
- The command line no longer stops halfway when the console cannot print a character (for
  example `μ` on a Windows cp1252 console); such characters are escaped.
- `late_arrivals.jsonl` and the pass report count a reading as late only if it is older than the
  sensor's checkpoint, that is, its time had been asked for and it was not there. The daily re-check
  used to log everything it added, including the new readings of a dormant box that had woken before
  its next probe. The readings themselves were always stored correctly.
- openSenseMap rules: HDC1080 humidity is flagged at its limit from 99.99 %, not 100. The part's full
  scale is 99.994 %, so a box sending two decimals never reached 100 and was never flagged. The
  queue's value-range check compares at the precision a channel reports, so 100.0 still fits.
- openSenseMap rules: both ends of the manufacturers' measurement ranges for the BME280, HDC1080 and
  DHT22 (only upper humidity limits were there), so a temperature stuck at -140 °C or a pressure sent
  in the wrong unit is flagged and queued. New: a noise bound and range for DPS310 pressure, and
  `%RH` read as `%` on the DHT22. A silver build after this change is a full one.
- openSenseMap rules: noise bounds and ranges for the DS18B20 and the AM2315, and `um` read as
  `µg/m³` on the SDS011. The AM2315's humidity limit of 99.9 % comes from observed data; its manual
  gives none.
- A typed sensor name or title holding U+2028, U+2029 or U+0085 no longer breaks a store: the first
  pull stored it and every later pull, repair and queue failed reading it back. Files already written
  are valid and read as they are.
- `pipeline.noise.deadband`: NaN and infinite values are not numbers to compare. A leading NaN used
  to become the reference value, after which every reading was dropped.
- `anchorkey run`, after an independent review: a late-data re-check or sweep whose fetch fails is no
  longer marked done (it is retried next pass); re-checks cover every day since the last successful one,
  so a host offline for days leaves no hole; a day both checks would fetch is fetched once; the shortcut
  for silent boxes now relies on the checkpoint, which makes it lossless; first sight marks days checked
  only if its catch-ups succeeded; `dormant_probe = "per_sensor"` is honoured (it was ignored); a
  buffered reading older than the checkpoint that appears in a detail response is logged as late.
- `anchorkey run`, after a second review: the sweep looked back N days every N days, so a reading
  taken just before a sweep and uploaded just after it (2 hours late was enough) was outside every
  later window and lost; it now looks back 2N days (a guarantee of G days with a sweep every P days
  needs a look-back of G + P), clamped to the box's first lookback. A pass that runs a little early
  decides dormancy for the time it was scheduled, as `replay` does. `conflicts.jsonl` and
  `late_arrivals.jsonl`: a half-written last line left by a crash is cut off before the next append
  (it used to stop the sink on the next conflict), and a revision is logged once even when the
  source changes its number format (`"14.00"`, then `14.0`).
- `anchorkey run`, after a third review: the first-lookback limit was a date, so the first sweep
  fetched the hours before it and logged on-time readings as late arrivals; it is now a timestamp.
  A sweep that runs late (host off, fetches failing) now starts N days before the previous sweep, so
  the N-day guarantee holds for the gap that actually passed. New data seen by a pass that runs a
  little early counts at its scheduled time, and a failed early pass retries one interval after its
  scheduled time. The sink compares values with one definition for both stored readings and logged
  conflicts, exact past 28 digits, with `-0` equal to `0`.
- `anchorkey run`, after a fourth review: whether a pass saw new data is now a flag, not a comparison
  of times. The comparison never held on a real clock (it carries microseconds; the checkpoint keeps
  milliseconds), so the early-pass rule above did not apply outside the tests. The early-pass
  tolerance is at most half the polling interval. Back from an outage, the days catch-up has just
  fetched count as checked instead of being fetched a second time in the same pass. A re-check or
  sweep date in the future (written by a wrong clock) is ignored, so the checks run, and the pass
  report lists it (`marks_reset`).
- HTTP transport: 429 responses are retried (Retry-After honoured up to a minute); when the second time
  server is unreachable, NTP stands in for it; the clock check is recorded before a refusal; the source's
  row cap (new optional `[requests]` `row_cap`) flags possibly truncated responses; the clock record
  states its sign convention. The CLI sleeps on a monotonic clock.
- Sink: a revised value is logged to `conflicts.jsonl` once, however often it is fetched again; NaN
  equals NaN; identity rows keep `None` and the text "None" apart. Atomic file replacement retries for
  a moment when Windows reports the target as locked (antivirus, indexer).
- `labels.append` creates the folder of a new ledger, as the CLI's "created if missing" promised.
- `candidates.levenshtein(a, b, limit)` returned the full distance instead of `limit + 1` when
  the distance exceeded the limit without any single row of the table doing so (for example
  `("1aaaa11", "1111aaaa", 3)` gave 5). The review queue was not affected: it only asks whether
  the result is within the limit.
- Docstrings and comments no longer describe typos as "handled by fuzzy matching"; per the
  series' Step 2 finding, unresolved pairs go to human review and are never auto-merged.

## 0.2.0
- Entity-resolution layer: `natural_key`, `same_entity`, `needs_review`, `describe`.

## 0.1.0
- Normalization layer: `normalize`.
