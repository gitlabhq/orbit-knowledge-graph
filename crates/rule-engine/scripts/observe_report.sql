-- Saved queries over the CGI_OBSERVE_DIR streams. Run from the stream directory:
--   cd $CGI_OBSERVE_DIR && duckdb -c ".read ~/Desktop/codegraph-rule-engine/scripts/observe_report.sql" -c "FROM top_self"
-- Views: top_self, memo_waste_by_definition, memo_waste_by_tree, top_trees_by_memo_bytes,
-- memory_by_phase, kills.

CREATE OR REPLACE VIEW transitions AS FROM read_csv('transitions.tsv', delim = '\t', header = true);
CREATE OR REPLACE VIEW counters AS FROM read_csv('counters.tsv', delim = '\t', header = true);
CREATE OR REPLACE VIEW calls AS FROM read_csv('calls.tsv', delim = '\t', header = true);
CREATE OR REPLACE VIEW stacks AS FROM read_csv('stacks.tsv', delim = '\t', header = true);
CREATE OR REPLACE VIEW selects AS FROM read_csv('selects.tsv', delim = '\t', header = true);
CREATE OR REPLACE VIEW kills AS FROM read_csv('kills.tsv', delim = '\t', header = true,
    columns = {'tree': 'VARCHAR', 'phase': 'VARCHAR', 'cause': 'VARCHAR', 'spent': 'VARCHAR', 'budget': 'VARCHAR'});
CREATE OR REPLACE VIEW memory AS FROM read_csv('memory.tsv', delim = '\t', header = true);

CREATE OR REPLACE VIEW top_self AS
SELECT definition,
       round(sum(self_ms), 1) AS self_ms,
       sum(calls) AS calls,
       round(100 * sum(hits) / nullif(sum(calls), 0), 1) AS hit_pct,
       sum(cycles) AS cycles,
       count(DISTINCT tree) AS trees
FROM counters
GROUP BY definition
ORDER BY self_ms DESC
LIMIT 25;

-- Waste: kept results no read reused, and the bytes they held.
CREATE OR REPLACE VIEW memo_waste_by_definition AS
SELECT definition,
       sum(stored) AS stored,
       sum(never_reused) AS never_reused,
       round(100 * sum(never_reused) / nullif(sum(stored), 0), 1) AS never_pct,
       round(sum(bytes) / 1048576, 1) AS stored_mib,
       round(sum(bytes * never_reused / nullif(stored, 0)) / 1048576, 1) AS wasted_mib,
       sum(hits) AS hits
FROM counters
WHERE stored > 0
GROUP BY definition
ORDER BY wasted_mib DESC
LIMIT 25;

CREATE OR REPLACE VIEW memo_waste_by_tree AS
SELECT tree,
       sum(stored) AS stored,
       sum(never_reused) AS never_reused,
       round(100 * sum(never_reused) / nullif(sum(stored), 0), 1) AS never_pct,
       round(sum(bytes * never_reused / nullif(stored, 0)) / 1048576, 1) AS wasted_mib
FROM counters
WHERE stored > 0
GROUP BY tree
ORDER BY wasted_mib DESC
LIMIT 25;

CREATE OR REPLACE VIEW top_trees_by_memo_bytes AS
SELECT tree, phase,
       round(sum(bytes) / 1048576, 1) AS memo_mib,
       sum(stored) AS stored,
       round(sum(self_ms), 1) AS self_ms
FROM counters
GROUP BY tree, phase
ORDER BY memo_mib DESC
LIMIT 25;

-- Each memory sample with the phase that started last before it, per group.
CREATE OR REPLACE VIEW memory_by_phase AS
SELECT m.ts_ms, p."group", p.phase,
       round(m.rss_bytes / 1048576) AS rss_mib,
       round(m.footprint_bytes / 1048576) AS footprint_mib,
       m.memo_entries,
       round(m.memo_bytes / 1048576, 1) AS memo_mib
FROM memory m
ASOF LEFT JOIN (
    SELECT ts_ms, "group", phase FROM transitions
    WHERE event = 'phase' AND "to" = 'running' AND phase <> 'parse'
) p ON m.ts_ms >= p.ts_ms
ORDER BY m.ts_ms;
