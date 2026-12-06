#!/usr/bin/env bash
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
failures=0

check() {
  if [[ "$2" == "$3" ]]; then printf '[ok] %s\n' "$1"; else printf '[fail] %s: expected %q, got %q\n' "$1" "$2" "$3"; failures=$((failures + 1)); fi
}

export FIXTURES
FIXTURES="$(mktemp -d)"
trap 'rm -rf "$FIXTURES"' EXIT
mkdir "$FIXTURES/bin" "$FIXTURES/api"
export GIT_AUTHOR_NAME=test GIT_AUTHOR_EMAIL=test@example.com GIT_COMMITTER_NAME=test GIT_COMMITTER_EMAIL=test@example.com

ORIGIN="$FIXTURES/origin.git"
SEED="$FIXTURES/seed"
git init --quiet --bare --initial-branch=main "$ORIGIN"
git -C "$ORIGIN" config uploadpack.allowAnySHA1InWant true
git init --quiet --initial-branch=main "$SEED"

commit_files() {
  local message="$1"
  shift
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--schema" ]; then
      set -- config/versions.yaml "schema: $2" config/graph.sql "tables $3" config/graph_persistent.sql persistent "${@:4}"
      continue
    fi
    mkdir -p "$SEED/$(dirname "$1")"
    printf '%s\n' "$2" > "$SEED/$1"
    shift 2
  done
  git -C "$SEED" add -A
  git -C "$SEED" commit --quiet -m "$message"
}

commit_files "base" --schema 5 a app.txt base
BASE="$(git -C "$SEED" rev-parse HEAD)"

declare -A HEADS

push_mr() {
  local iid="$1"
  shift
  git -C "$SEED" checkout --quiet --detach "${HEADS[$iid]:-$BASE}"
  commit_files "mr $iid" "$@"
  git -C "$SEED" push --quiet --force "$ORIGIN" "HEAD:refs/merge-requests/$iid/head"
  HEADS[$iid]="$(git -C "$SEED" rev-parse HEAD)"
}

at() { date -u -r "$(( $(date -u +%s) - $1 * 60 ))" +%Y-%m-%dT%H:%M:%S.000Z 2>/dev/null || date -u -d "-$1 minutes" +%Y-%m-%dT%H:%M:%S.000Z; }

version() { jq -n -c --arg sha "$1" --arg at "$(at "$2")" '{head_commit_sha: $sha, created_at: $at}'; }
add_version() { version "$2" "$3" >> "$FIXTURES/api/versions-$1.jsonl"; }

approve() {
  local iid="$1" left="$2" approvers='[]'
  shift 2
  while [ "$#" -gt 0 ]; do
    approvers="$(jq -c --argjson id "$1" --arg at "$(at "$2")" '. + [{user: {id: $id}, approved_at: $at}]' <<< "$approvers")"
    shift 2
  done
  jq -n -c --argjson left "$left" --argjson by "$approvers" \
    '{approved: ($left == 0 and ($by | length) > 0), approvals_left: $left, approved_by: $by}' > "$FIXTURES/api/approvals-$iid.json"
}

push_mr 1 feature1.txt one && add_version 1 "${HEADS[1]}" 60 && approve 1 0 50 30
push_mr 2 feature2.txt two && add_version 2 "${HEADS[2]}" 60 && approve 2 1 50 30
push_mr 3 feature3.txt three && add_version 3 "${HEADS[3]}" 60 && approve 3 0 103 30
push_mr 4 app.txt mr4 && add_version 4 "${HEADS[4]}" 60 && approve 4 0 50 30
push_mr 5 --schema 6 b && add_version 5 "${HEADS[5]}" 60 && approve 5 0 50 30
push_mr 6 --schema 6 c && add_version 6 "${HEADS[6]}" 60 && approve 6 0 50 30
push_mr 7 feature7.txt seven && APPROVED7="${HEADS[7]}" && add_version 7 "$APPROVED7" 60 && approve 7 0 50 30
push_mr 7 feature7.txt "seven, after approval" && add_version 7 "${HEADS[7]}" 10
push_mr 8 feature8.txt eight && add_version 8 "${HEADS[8]}" 60
push_mr 8 feature8.txt "eight, between approvals" && add_version 8 "${HEADS[8]}" 20 && approve 8 0 50 30 60 10
push_mr 9 feature9.txt nine && APPROVED9="${HEADS[9]}" && add_version 9 "$APPROVED9" 60 && approve 9 0 50 30
push_mr 9 feature9.txt "nine, same second as the approval"
jq -n -c --arg sha "${HEADS[9]}" --arg at "$(jq -r '.approved_by[0].approved_at | sub("\\.000Z$"; ".500Z")' "$FIXTURES/api/approvals-9.json")" '{head_commit_sha: $sha, created_at: $at}' >> "$FIXTURES/api/versions-9.jsonl"

git -C "$SEED" checkout --quiet --detach "$BASE"
commit_files "main moves" app.txt main
git -C "$SEED" push --quiet "$ORIGIN" HEAD:refs/heads/main

write_mrs() {
  jq -n -c '[$ARGS.positional[] | tonumber | {iid: ., author: {id: (. + 100)}}]' --args "$@" > "$FIXTURES/api/mrs.json"
}
write_mrs 1 2 3 4 5 6 7 8 9

cat > "$FIXTURES/bin/glab" <<'STUB'
#!/usr/bin/env bash
api="$FIXTURES/api"
args="$*"
iid="$(printf '%s' "$args" | sed -n 's#.*merge_requests/\([0-9]*\)/.*#\1#p')"
if [[ " $args " =~ \ --method\  ]]; then
  printf '%s\n' "$args" >> "$FIXTURES/writes.log"
  notes="$api/notes-$iid.json"
  [ -f "$notes" ] || echo '[]' > "$notes"
  jq --arg body "${args##*-f body=}" '. + [{body: $body}]' "$notes" > "$notes.tmp" && mv "$notes.tmp" "$notes"
  echo '{}'
  exit 0
fi
case "$args" in
  *"/merge_requests?state=opened"*) cat "$api/mrs.json" ;;
  *"/approvals") cat "$api/approvals-$iid.json" ;;
  *"/versions?"*) jq -s -c 'reverse' "$api/versions-$iid.jsonl" ;;
  *"/notes?"*) cat "$api/notes-$iid.json" 2>/dev/null || echo '[]' ;;
  *) echo "unexpected glab call: $args" >&2; exit 1 ;;
esac
STUB
chmod +x "$FIXTURES/bin/glab"

CLONE="$FIXTURES/clone"
git clone --quiet "$ORIGIN" "$CLONE"

run() {
  rm -f "$FIXTURES/writes.log"
  status=0
  (cd "$CLONE" && PATH="$FIXTURES/bin:$PATH" CI_PROJECT_ID=1 DRY_RUN="$1" ORBIT_NEXT_MAIN_INTERVAL_HOURS="${2:-4}" \
    bash "$HERE/rebuild.sh") > "$FIXTURES/run.log" 2>&1 || status=$?
}
writes() { cat "$FIXTURES/writes.log" 2>/dev/null || true; }
branch() { git -C "$ORIGIN" rev-parse --verify --quiet refs/heads/orbit-next || true; }
trailer() { git -C "$ORIGIN" log -1 --format="%(trailers:key=$1,valueonly)" refs/heads/orbit-next; }
comments() {
  for notes in "$FIXTURES"/api/notes-*.json; do
    [ -f "$notes" ] || continue
    printf '%s %s\n' "$(basename "$notes" .json | cut -d- -f2)" "$(jq -r '.[].body' "$notes" | sed -n 's#.*orbit-next-rebuild:\([a-z-]*\):[0-9a-f]*.*#\1#p')"
  done
}

run true
check "dry run succeeds" "0" "$status"
check "dry run makes no writes" "" "$(writes)"
check "dry run pushes nothing" "" "$(branch)"

run false
check "live run succeeds" "0" "$status"
check "merges fully approved merge requests at their approved commit, also when a commit lands in the same second as the approval" \
  "!1@${HEADS[1]} !5@${HEADS[5]} !7@$APPROVED7 !9@$APPROVED9" "$(trailer Orbit-Next-Merge-Requests)"
check "records the schema merge request" "5@${HEADS[5]}" "$(trailer Orbit-Next-Schema-MR)"
check "records the main commit it started from" "$(git -C "$ORIGIN" rev-parse refs/heads/main)" "$(trailer Orbit-Next-Main)"
check "starts from main" "0" "$(git -C "$ORIGIN" merge-base --is-ancestor refs/heads/main refs/heads/orbit-next; echo $?)"
check "comments on the conflicting and the second schema merge request" "4 conflict
6 schema" "$(comments)"

FIRST="$(branch)"
run false
check "rerun succeeds" "0" "$status"
check "rerun without changes pushes nothing" "$FIRST" "$(branch)"
check "rerun does not comment again" "" "$(writes)"

git -C "$SEED" fetch --quiet "$ORIGIN" main
git -C "$SEED" checkout --quiet --detach FETCH_HEAD
commit_files "main moves again" other.txt more
git -C "$SEED" push --quiet "$ORIGIN" HEAD:refs/heads/main
run false
check "main moving within the interval succeeds" "0" "$status"
check "main moving within the interval pushes nothing" "$FIRST" "$(branch)"
run false 0
check "main moving after the interval succeeds" "0" "$status"
check "main moving after the interval rebuilds from the new main" "$(git -C "$ORIGIN" rev-parse refs/heads/main)" "$(trailer Orbit-Next-Main)"

KEPT5="${HEADS[5]}"
push_mr 5 --schema 6 d && add_version 5 "${HEADS[5]}" 5 && approve 5 0 50 1
BEFORE="$(branch)"
run false
check "a schema change without a version bump succeeds" "0" "$status"
check "a schema change without a version bump keeps the commit already on orbit-next" "5@$KEPT5" "$(trailer Orbit-Next-Schema-MR)"
check "keeping the commit already on orbit-next pushes nothing" "$BEFORE" "$(branch)"
check "a schema change without a version bump gets a comment" "schema-version" "$(jq -r '.[].body' "$FIXTURES/api/notes-5.json" | sed -n 's#.*orbit-next-rebuild:\([a-z-]*\):.*#\1#p')"
run false
check "the next run also keeps the commit already on orbit-next" "5@$KEPT5" "$(git -C "$ORIGIN" log -1 --format='%(trailers:key=Orbit-Next-Schema-MR,valueonly)' refs/heads/orbit-next)"
check "the next run pushes nothing" "$BEFORE" "$(branch)"

push_mr 5 --schema 7 e && add_version 5 "${HEADS[5]}" 3 && approve 5 0 50 1
run false
check "a schema change with a version bump succeeds" "0" "$status"
check "a schema change with a version bump goes on" "5@${HEADS[5]}" "$(trailer Orbit-Next-Schema-MR)"

write_mrs 1
run false
check "a merge request that leaves succeeds" "0" "$status"
check "a merge request that leaves is dropped at once" "!1@${HEADS[1]}" "$(trailer Orbit-Next-Merge-Requests)"
check "no schema merge request is recorded once it leaves" "none" "$(trailer Orbit-Next-Schema-MR)"

write_mrs 1 6
run false
check "another schema merge request at a version orbit-next ran succeeds" "0" "$status"
check "another schema merge request at a version orbit-next ran with other tables is left out" "!1@${HEADS[1]}" "$(trailer Orbit-Next-Merge-Requests)"

if [ "$failures" -gt 0 ]; then
  printf '%d check(s) failed\n' "$failures"
  cat "$FIXTURES/run.log"
  exit 1
fi
