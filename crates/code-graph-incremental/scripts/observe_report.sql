-- Reports over the TSV streams the index example writes when CGI_OBSERVE_DIR is set.
--   cd $CGI_OBSERVE_DIR && duckdb -c ".read crates/code-graph-incremental/scripts/observe_report.sql" -c "FROM by_name"
-- Views: progress, phases, by_phase, by_name, stored_reads, by_file, kills, by_rule, phase_split, graph, sccs, rerun_causes, stages.

CREATE OR REPLACE VIEW rows AS FROM read_csv('rows.tsv', delim = '\t', header = true, quote = '', types = {'id': 'BIGINT', 'kids': 'VARCHAR'});
CREATE OR REPLACE VIEW names AS FROM read_csv('names.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW rules AS FROM read_csv('rules.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW reruns AS FROM read_csv('reruns.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW kills AS FROM read_csv('kills.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW stages AS FROM read_csv('stages.tsv', delim = '\t', header = true, quote = '');
-- phases.tsv has a progress row about every second per phase; counts are cumulative, so the last row is the phase total.
CREATE OR REPLACE VIEW progress AS FROM read_csv('phases.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW phase_totals AS SELECT phase, max(ns) AS ns, max(items) AS items, max(reruns) AS reruns, max(rows) AS rows, max(edges) AS edges FROM progress GROUP BY phase;
CREATE OR REPLACE VIEW phases AS
SELECT phase, round(ns / 1e9, 2) AS wall_s, items, reruns, rows AS rows_stored, edges
FROM phase_totals;

CREATE OR REPLACE VIEW by_phase AS
SELECT phase, outcome,
       sum(calls) AS n,
       round(sum(self_ns) / 1e9, 2) AS self_s,
       round(sum(reads) / sum(calls), 1) AS avg_reads,
       round(sum(key) / sum(calls), 1) AS avg_key,
       round(sum(size) / sum(calls), 1) AS avg_size
FROM names
GROUP BY ALL
ORDER BY self_s DESC;

CREATE OR REPLACE VIEW by_name AS
SELECT phase, name,
       sum(calls) AS calls,
       sum(calls) FILTER (outcome = 'hit') AS hits,
       sum(calls) FILTER (outcome = 'miss') AS misses,
       sum(calls) FILTER (outcome = 'cycle') AS cycles,
       round(sum(self_ns) / 1e9, 3) AS self_s,
       round(sum(self_ns) FILTER (outcome = 'miss') / nullif(sum(calls) FILTER (outcome = 'miss'), 0) / 1e3, 1) AS us_per_miss,
       round(sum(self_ns) FILTER (outcome = 'hit') / nullif(sum(calls) FILTER (outcome = 'hit'), 0), 0) AS ns_per_hit,
       round(sum(reads) / sum(calls), 1) AS avg_reads,
       round(sum(key) / sum(calls), 1) AS avg_key
FROM names
GROUP BY ALL
ORDER BY self_s DESC
LIMIT 30;

-- Read-set entries the stored rows hold.
CREATE OR REPLACE VIEW stored_reads AS
SELECT phase, name,
       count(*) AS stored,
       sum(reads) AS read_entries,
       round(avg(reads), 1) AS avg_reads,
       round(100 * sum(reads) / sum(sum(reads)) OVER (), 1) AS pct
FROM rows
WHERE id IS NOT NULL
GROUP BY ALL
ORDER BY read_entries DESC
LIMIT 30;

CREATE OR REPLACE VIEW by_file AS
SELECT file, phase,
       count(*) AS misses,
       round(sum(self_ns) / 1e9, 3) AS self_s,
       sum(reads) AS read_entries
FROM rows
GROUP BY ALL
ORDER BY self_s DESC
LIMIT 30;

-- Rule self time excludes the define rows the rule called; those are in names.
CREATE OR REPLACE VIEW by_rule AS
SELECT phase, pass, rule,
       sum(attempts) AS attempts,
       sum(matches) AS matches,
       sum(builds) AS builds,
       round(sum(match_ns) / 1e9, 3) AS match_s,
       round(sum(build_ns) / 1e9, 3) AS build_s,
       round(sum(match_ns) / nullif(sum(attempts), 0), 0) AS ns_per_attempt
FROM rules
GROUP BY ALL
ORDER BY match_s + build_s DESC
LIMIT 30;

-- Phase wall split into define rows, rule matching, rule building and the walk outside rules.
CREATE OR REPLACE VIEW phase_split AS
WITH r AS (SELECT phase, sum(self_ns) AS ns FROM names GROUP BY ALL),
     m AS (SELECT phase, sum(match_ns) AS match_ns, sum(build_ns) AS build_ns FROM rules GROUP BY ALL)
SELECT p.phase,
       round(p.ns / 1e9, 2) AS wall_s,
       round(coalesce(r.ns, 0) / 1e9, 2) AS rows_s,
       round(coalesce(m.match_ns, 0) / 1e9, 2) AS match_s,
       round(coalesce(m.build_ns, 0) / 1e9, 2) AS build_s,
       round((p.ns - coalesce(r.ns, 0) - coalesce(m.match_ns, 0) - coalesce(m.build_ns, 0)) / 1e9, 2) AS walk_s
FROM phase_totals p
LEFT JOIN r USING (phase)
LEFT JOIN m USING (phase);

-- Row graph: one edge per (parent row, child row) within a phase; row ids restart at each phase.
CREATE OR REPLACE VIEW graph AS
SELECT r.phase, r.id AS parent, r.name AS parent_name, k.name AS child_name, CAST(kid AS BIGINT) AS child
FROM rows r, unnest(string_split(r.kids, ',')) AS t(kid)
LEFT JOIN rows k ON k.phase = r.phase AND k.id = CAST(kid AS BIGINT)
WHERE r.id IS NOT NULL AND kid <> '';

CREATE OR REPLACE VIEW sccs AS
SELECT phase, name, count(*) AS sccs,
       sum(members) AS members, max(members) AS max_members,
       round(avg(iterations), 2) AS avg_iterations, max(iterations) AS max_iterations,
       round(sum(self_ns) / 1e9, 3) AS root_self_s
FROM rows
WHERE members > 0 OR iterations > 1
GROUP BY ALL
ORDER BY members DESC;

CREATE OR REPLACE VIEW rerun_causes AS
SELECT phase, edge, cause, count(*) AS reruns, count(DISTINCT file) AS files
FROM reruns
GROUP BY ALL
ORDER BY reruns DESC
LIMIT 30;
