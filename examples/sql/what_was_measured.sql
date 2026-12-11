-- What was measured, by what: readings joined to identity, in plain SQL (DuckDB).
--
-- Input: the folder `anchorkey run` writes (readings + identity), plus mapping/opensensemap.csv,
-- the label ledger exported with anchorkey.labels.export_mapping. examples/duckdb_join.py makes
-- all three; or, in the DuckDB CLI:
--
--     SET VARIABLE out = 'path/to/anchorkey-out';
--     .read examples/sql/what_was_measured.sql
--
-- The join is the paper series in one query:
--   typed name (what an owner typed)  ->  natural key (anchorkey.normalize)  ->  part (the ledger)
-- A natural key nobody has adjudicated yet shows as "(awaiting review)": never guessed, never dropped.

WITH readings AS (
    SELECT source, entity_id, sensor_id, observed_at,
           -- values arrive as text ("13.50") or numbers (13.5) depending on the API version
           TRY_CAST(json_extract_string(value, '$') AS DOUBLE) AS value
    FROM read_json(getvariable('out') || '/readings/opensensemap/**/*.jsonl',
                   format = 'newline_delimited')
),
identity AS (
    SELECT source, entity_id, sensor_id,
           max(CASE WHEN field = 'sensor_model' THEN raw END) AS typed_name,
           max(CASE WHEN field = 'sensor_model' THEN key END) AS natural_key,
           max(CASE WHEN field = 'unit' THEN key END)         AS unit
    FROM read_json(getvariable('out') || '/identity/opensensemap/*.jsonl',
                   format = 'newline_delimited')
    GROUP BY ALL
),
mapping AS (
    -- key-level verdicts only (specificity 0); see export_mapping's docstring for the full rule
    SELECT key, canonical_key, valid_from, valid_to
    FROM read_csv(getvariable('out') || '/mapping/opensensemap.csv',
                  header = true, all_varchar = true, nullstr = '')
    WHERE label IS NULL AND entity_id IS NULL
)
SELECT * FROM (
    SELECT i.typed_name,
           i.natural_key,
           coalesce(m.canonical_key, '(awaiting review)')        AS part,
           i.unit,
           count(DISTINCT r.entity_id || '/' || r.sensor_id)     AS sensors,
           count(*)                                              AS readings,
           round(avg(r.value), 2)                                AS mean_value,
           -- times as ISO text in UTC: readable anywhere, and no time-zone database needed
           strftime(min(r.observed_at) AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS first_reading,
           strftime(max(r.observed_at) AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS last_reading
    FROM readings r
    JOIN identity i USING (source, entity_id, sensor_id)
    LEFT JOIN mapping m
           ON m.key = i.natural_key
          AND (m.valid_from IS NULL OR r.observed_at >= m.valid_from::TIMESTAMPTZ)
          AND (m.valid_to   IS NULL OR r.observed_at <  m.valid_to::TIMESTAMPTZ)
    GROUP BY ALL
)
-- resolved parts first, then those awaiting review
ORDER BY part = '(awaiting review)', part, unit, typed_name;
