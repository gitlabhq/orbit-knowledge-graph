-- Reports over the TSV streams the index example writes when CGI_OBSERVE_DIR is set.
--   cd $CGI_OBSERVE_DIR && duckdb -c ".read crates/code-graph-incremental/scripts/observe_report.sql" -c "FROM by_name"
-- Views: phases, by_phase, by_name, stored_reads, by_file, kills.

CREATE OR REPLACE VIEW rows AS FROM read_csv('rows.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW phases AS
SELECT phase, round(ns / 1e9, 2) AS wall_s, items, reruns, rows AS rows_stored, edges
FROM read_csv('phases.tsv', delim = '\t', header = true, quote = '');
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
