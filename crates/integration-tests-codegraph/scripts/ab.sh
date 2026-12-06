#!/usr/bin/env bash
set -euo pipefail
out=${AB_OUT:-/tmp/ab-$$}
filter=${3:-all()}
for arm in a b; do
  dir=$([ $arm = a ] && echo "$1" || echo "$2")
  rm -rf "$out/$arm" && mkdir -p "$out/$arm"
  (cd "$dir" && CGI_OBSERVE_DIR="$out/$arm" timeout -s KILL 600 cargo nextest run -p integration-tests-codegraph \
    --features profile --cargo-profile gate --no-fail-fast -E "$filter" >"$out/$arm.log" 2>&1) || true
done
duckdb -no-agent -c "
create macro side(arm) as table
  select split_part(filename, '/', -2) fixture, 'counters' phase,
         sum(calls) calls, sum(misses) misses, sum(cycles) cycles, sum(stored) stored, null::bigint ns
  from read_csv('$out/' || arm || '/*/counters.tsv', delim='\t', header=true, filename=true, union_by_name=true)
  group by all
  union all
  select split_part(r.filename, '/', -2), coalesce(p.name, 'node ' || r.at), null, null, null, null, sum(r.ns)
  from read_csv('$out/' || arm || '/*/ran.tsv', delim='\t', header=true, filename=true, auto_detect=false, null_padding=true, quote='',
    columns={'ts_ms':'DOUBLE','group':'VARCHAR','at':'VARCHAR','part':'VARCHAR','pass':'VARCHAR','ns':'BIGINT'}) r
  left join read_csv('$out/' || arm || '/*/plan.tsv', delim='\t', header=true, filename=true, auto_detect=false, null_padding=true, quote='',
    columns={'group':'VARCHAR','at':'VARCHAR','name':'VARCHAR'}) p
    on p.at = r.at and split_part(p.filename, '/', -2) = split_part(r.filename, '/', -2)
  group by all
  union all
  select split_part(filename, '/', -2), 'requeued', count(*), null, null, null, null
  from read_csv('$out/' || arm || '/*/requeued.tsv', delim='\t', header=true, filename=true, auto_detect=false, null_padding=true, quote='',
    columns={'ts_ms':'DOUBLE','group':'VARCHAR','at':'VARCHAR','part':'VARCHAR','pass':'VARCHAR','by':'VARCHAR'})
  group by all;
with a as (from side('a')), b as (from side('b')),
long as (
  unpivot (select coalesce(a.fixture, b.fixture) fixture, coalesce(a.phase, b.phase) phase,
                  a.calls a_calls, b.calls b_calls, a.misses a_misses, b.misses b_misses,
                  a.cycles a_cycles, b.cycles b_cycles, a.stored a_stored, b.stored b_stored,
                  a.ns a_ns, b.ns b_ns
           from a full join b using (fixture, phase))
  on (a_calls, b_calls) as calls, (a_misses, b_misses) as misses, (a_cycles, b_cycles) as cycles,
     (a_stored, b_stored) as stored, (a_ns, b_ns) as ns
  into name metric value a, b)
select fixture, phase, metric, a, b, round((b + 1)::double / (a + 1), 2) ratio
from long where coalesce(a, 0) + coalesce(b, 0) > 0
order by greatest(ratio, 1 / ratio) desc limit ${AB_TOP:-40};"
