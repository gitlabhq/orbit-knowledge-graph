-- Reports over the TSV streams the index example writes when CGI_OBSERVE_DIR is set.
--   cd $CGI_OBSERVE_DIR && duckdb -c ".read crates/code-graph-incremental/scripts/observe_report.sql" -c "FROM by_name"
-- Views: phases, by_phase, by_name, stored_reads, by_file, kills, by_rule, phase_split.

CREATE OR REPLACE VIEW rows AS FROM read_csv('rows.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW phases AS
SELECT phase, round(ns / 1e9, 2) AS wall_s, items, reruns, rows AS rows_stored, edges
FROM read_csv('phases.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW rules AS FROM read_csv('rules.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW kills AS FROM read_csv('kills.tsv', delim = '\t', header = true, quote = '');

CREATE OR REPLACE VIEW by_phase AS
SELECT phase, outcome,
       count(*) AS n,
       round(sum(self_ns) / 1e9, 2) AS self_s,
       sum(reads) AS reads,
       round(avg(reads), 1) AS avg_reads,
       max(reads) AS max_reads,
       round(avg(key), 1) AS avg_key,
       round(avg(size), 1) AS avg_size
FROM rows
GROUP BY ALL
ORDER BY self_s DESC;

CREATE OR REPLACE VIEW by_name AS
SELECT phase, name,
       count(*) AS calls,
       count(*) FILTER (outcome = 'hit') AS hits,
       count(*) FILTER (outcome = 'miss') AS misses,
       count(*) FILTER (outcome = 'cycle') AS cycles,
       round(sum(self_ns) / 1e9, 3) AS self_s,
       round(sum(self_ns) FILTER (outcome = 'miss') / nullif(count(*) FILTER (outcome = 'miss'), 0) / 1e3, 1) AS us_per_miss,
       round(avg(reads), 1) AS avg_reads,
       max(reads) AS max_reads,
       round(avg(key), 1) AS avg_key,
       count(DISTINCT file) AS files
FROM rows
GROUP BY ALL
ORDER BY self_s DESC
LIMIT 30;

-- Read-set entries the stored rows hold: misses are the rows the memo keeps.
CREATE OR REPLACE VIEW stored_reads AS
SELECT phase, name,
       count(*) AS stored,
       sum(reads) AS read_entries,
       round(avg(reads), 1) AS avg_reads,
       round(100 * sum(reads) / sum(sum(reads)) OVER (), 1) AS pct
FROM rows
WHERE outcome = 'miss'
GROUP BY ALL
ORDER BY read_entries DESC
LIMIT 30;

CREATE OR REPLACE VIEW by_file AS
SELECT file, phase,
       count(*) FILTER (outcome = 'miss') AS misses,
       round(sum(self_ns) / 1e9, 3) AS self_s,
       sum(reads) FILTER (outcome = 'miss') AS read_entries
FROM rows
GROUP BY ALL
ORDER BY self_s DESC
LIMIT 30;

-- Rule self time excludes the define rows the rule called; those are in rows.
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
WITH r AS (SELECT phase, sum(self_ns) AS ns FROM rows GROUP BY ALL),
     m AS (SELECT phase, sum(match_ns) AS match_ns, sum(build_ns) AS build_ns FROM rules GROUP BY ALL)
SELECT p.phase,
       round(p.ns / 1e9, 2) AS wall_s,
       round(coalesce(r.ns, 0) / 1e9, 2) AS rows_s,
       round(coalesce(m.match_ns, 0) / 1e9, 2) AS match_s,
       round(coalesce(m.build_ns, 0) / 1e9, 2) AS build_s,
       round((p.ns - coalesce(r.ns, 0) - coalesce(m.match_ns, 0) - coalesce(m.build_ns, 0)) / 1e9, 2) AS walk_s
FROM read_csv('phases.tsv', delim = '\t', header = true, quote = '') p
LEFT JOIN r USING (phase)
LEFT JOIN m USING (phase);
