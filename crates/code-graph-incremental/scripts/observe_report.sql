-- Reports over the TSV streams the index example writes when CGI_OBSERVE_DIR is set.
--   cd $CGI_OBSERVE_DIR && duckdb -c ".read crates/code-graph-incremental/scripts/observe_report.sql" -c "FROM by_name"
-- Views: progress, by_name, stored_reads, by_file, kills, by_rule, phase_split, graph, sccs, rerun_causes, stages, walk_by_pass, call_edges, lookups, memory.

CREATE OR REPLACE VIEW rows AS FROM read_csv('rows.tsv', delim = '\t', header = true, quote = '', types = {'id': 'BIGINT', 'kids': 'VARCHAR'});
CREATE OR REPLACE VIEW names AS FROM read_csv('names.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW rules AS FROM read_csv('rules.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW reruns AS FROM read_csv('reruns.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW kills AS FROM read_csv('kills.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW stages AS FROM read_csv('stages.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW spans AS FROM read_csv('spans.tsv', delim = '\t', header = true, quote = '');
-- phases.tsv has a progress row about every second per phase; counts are cumulative, so the last row is the phase total.
CREATE OR REPLACE VIEW progress AS FROM read_csv('phases.tsv', delim = '\t', header = true, quote = '');
CREATE OR REPLACE VIEW phase_totals AS SELECT phase, max(ns) AS ns, max(items) AS items, max(reruns) AS reruns, max(rows) AS rows, max(edges) AS edges FROM progress GROUP BY phase;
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

-- Phase wall in non-overlapping buckets. A span labelled by pass name is walk self time; items is item time outside the walk, rows and rules.
CREATE OR REPLACE VIEW phase_split AS
WITH s AS (SELECT phase, label, sum(ns) / 1e9 AS s FROM spans GROUP BY ALL),
     b AS (PIVOT s ON label IN ('stale', 'items', 'release', 'edges', 'output') USING sum(s)),
     w AS (SELECT phase, sum(s) AS walk FROM s WHERE label NOT IN ('stale', 'items', 'release', 'edges', 'output', 'cache', 'edge', 'tree', 'evicted') GROUP BY ALL),
     r AS (SELECT phase, sum(self_ns) / 1e9 AS rows FROM names GROUP BY ALL),
     m AS (SELECT phase, sum(match_ns) / 1e9 AS match, sum(build_ns) / 1e9 AS build FROM rules GROUP BY ALL),
     t AS (SELECT phase, ns / 1e9 AS wall, coalesce(stale, 0) AS stale, coalesce(walk, 0) AS walk, coalesce(match, 0) AS match, coalesce(build, 0) AS build,
                  coalesce(rows, 0) AS rows, coalesce(items, 0) AS items, coalesce(release, 0) AS release, coalesce(edges, 0) AS edges, coalesce(output, 0) AS output
           FROM (SELECT phase, ns FROM phase_totals) LEFT JOIN b USING (phase) LEFT JOIN w USING (phase) LEFT JOIN r USING (phase) LEFT JOIN m USING (phase))
SELECT phase, round(wall, 2) AS wall_s, round(stale, 2) AS stale_s, round(walk, 2) AS walk_s, round(match, 2) AS match_s, round(build, 2) AS build_s,
       round(rows, 2) AS rows_s, round(items - walk - match - build - rows, 2) AS item_other_s, round(release, 2) AS release_s, round(edges, 2) AS edges_s,
       round(output, 2) AS output_s, round(wall - stale - items - release - edges - output, 2) AS rest_s, round(100 * (wall - stale - items - release - edges - output) / wall, 1) AS rest_pct
FROM t ORDER BY wall DESC;

CREATE OR REPLACE VIEW walk_by_pass AS
SELECT phase, label AS pass, round(sum(ns) / 1e9, 3) AS walk_s, sum(count) AS nodes, count(*) AS runs, round(sum(ns) / nullif(sum(count), 0), 0) AS ns_per_node
FROM spans WHERE label NOT IN ('stale', 'items', 'release', 'edges', 'output', 'cache', 'edge', 'tree', 'evicted', 'rss', 'heap') GROUP BY ALL ORDER BY walk_s DESC LIMIT 30;

-- Caller is the define or pass that made the call; ns is inclusive, self_ns excludes timed children.
CREATE OR REPLACE VIEW call_edges AS
SELECT phase, caller, name, sum(calls) AS calls, sum(calls) FILTER (outcome = 'hit') AS hits, sum(calls) FILTER (outcome = 'miss') AS misses,
       round(sum(self_ns) / 1e9, 3) AS self_s, round(sum(ns) / 1e9, 3) AS incl_s
FROM names GROUP BY ALL ORDER BY self_s DESC;

-- For lookups, reads is the size of the index probed and size the rows returned; a miss is an index build.
CREATE OR REPLACE VIEW lookups AS
SELECT phase, caller, name, sum(calls) AS probes, sum(calls) FILTER (outcome = 'miss') AS builds, round(sum(self_ns) FILTER (outcome = 'miss') / 1e9, 3) AS build_s,
       round(sum(reads) / sum(calls), 0) AS index_size, sum(size) AS returned, round(sum(reads) / nullif(sum(size), 0), 1) AS index_per_row
FROM names WHERE name = 'reach' GROUP BY ALL ORDER BY index_per_row DESC;

-- Bytes held at phase end; evicted is cumulative rows evicted. heap (live allocator bytes, profile builds only) minus store is the unaccounted remainder; rss minus heap is freed-but-resident memory.
CREATE OR REPLACE VIEW memory AS
SELECT phase, round(max(count) FILTER (label = 'cache') / 1e6, 1) AS cache_mb, round(max(count) FILTER (label = 'edge') / 1e6, 1) AS edge_mb, round(max(count) FILTER (label = 'tree') / 1e6, 1) AS tree_mb, max(count) FILTER (label = 'evicted') AS evicted,
       round(max(count) FILTER (label = 'rss') / 1e6, 1) AS rss_mb, round(nullif(max(count) FILTER (label = 'heap'), 0) / 1e6, 1) AS heap_mb,
       round(heap_mb - cache_mb - edge_mb - tree_mb, 1) AS remainder_mb, round(rss_mb - heap_mb, 1) AS fragmentation_mb
FROM spans GROUP BY ALL HAVING cache_mb IS NOT NULL;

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
