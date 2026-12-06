#!/usr/bin/env bash

set -euo pipefail

PROJECT_ID="${CI_PROJECT_ID:?CI_PROJECT_ID is required}"
DEFAULT_BRANCH="${CI_DEFAULT_BRANCH:-main}"
ORBIT_NEXT_BRANCH="${ORBIT_NEXT_BRANCH:-orbit-next}"
ORBIT_NEXT_LABEL="${ORBIT_NEXT_LABEL:-orbit-next}"
MAIN_INTERVAL_SECONDS=$(( ${ORBIT_NEXT_MAIN_INTERVAL_HOURS:-4} * 3600 ))
DRY_RUN="${DRY_RUN:-true}"
DDL_FILES=(config/graph.sql config/graph_persistent.sql)

log() { printf '==> %s\n' "$*" >&2; }

api() { glab api "$@"; }

schema_version() {
  local version
  version="$(git show "$1:config/versions.yaml" | awk '/^schema:/ { print $2 }')"
  if ! [[ "$version" =~ ^[0-9]+$ ]]; then
    log "FATAL: config/versions.yaml at $1 has no integer schema version"
    exit 1
  fi
  echo "$version"
}

changes_schema() {
  local from="$1" to="$2"
  [ "$(schema_version "$from")" != "$(schema_version "$to")" ] \
    || ! git diff --quiet "$from" "$to" -- "${DDL_FILES[@]}"
}

tables_id() {
  local files=()
  for file in "${DDL_FILES[@]}"; do files+=("$1:$file"); done
  git rev-parse "${files[@]}" | git hash-object --stdin | cut -c1-12
}

ran_with_other_tables() {
  local version known
  version="$(schema_version "$1")"
  known="$(tr " " "\n" <<< "$SCHEMAS" | sed -n "s/^$version=//p")"
  [ -n "$known" ] && [ "$known" != "$(tables_id "$1")" ]
}

trailer() {
  local value
  value="$(git log -1 --format="%(trailers:key=$1,valueonly)" "$2")"
  echo "${value:-none}"
}

approved_commit() {
  local iid="$1" author_id="$2" approvals versions
  approvals="$(api "projects/$PROJECT_ID/merge_requests/$iid/approvals")"
  versions="$(api --paginate "projects/$PROJECT_ID/merge_requests/$iid/versions?per_page=100" | jq -s -c 'add // []')"
  jq -n -r --argjson approvals "$approvals" --argjson versions "$versions" --argjson author "$author_id" '
    def epoch: (sub("\\.[0-9]+"; "") | fromdateiso8601) + ((capture("(?<fraction>\\.[0-9]+)").fraction)? // "0" | tonumber);
    if ($approvals.approved != true) or ($approvals.approvals_left != 0)
      or ([$approvals.approved_by[] | select(.user.id != $author)] | length) == 0
      or any($approvals.approved_by[]; .approved_at == null) then empty
    else
      [$approvals.approved_by[].approved_at | epoch] as $times
      | ($times | min) as $first | ($times | max) as $last
      | [$versions[] | {sha: .head_commit_sha, at: (.created_at | epoch)}] as $all
      | [$all[] | select(.at < $first)] | max_by(.at) as $approved
      | if $approved == null or any($all[]; .at >= $first and .at <= $last) then empty
        else $approved.sha end
    end'
}

comment_once() {
  local iid="$1" marker="$2" body="$3"
  if api --paginate "projects/$PROJECT_ID/merge_requests/$iid/notes?per_page=100" \
    | jq -s -e --arg marker "$marker" 'add // [] | any(.[]; .body | contains($marker))' >/dev/null; then
    return
  fi
  if [ "$DRY_RUN" = "true" ]; then
    log "DRY_RUN: would comment on !$iid: $body"
    return
  fi
  api --method POST "projects/$PROJECT_ID/merge_requests/$iid/notes" -f "body=$body

<!-- $marker -->"
}

git config user.name "Orbit automation bot"
git config user.email "orbit-automation-bot@noreply.${CI_SERVER_HOST:-gitlab.com}"
if [ -n "${AUTOMATION_BOT_TOKEN:-}" ]; then
  git remote set-url --push origin "https://oauth2:${AUTOMATION_BOT_TOKEN}@${CI_SERVER_HOST}/${CI_PROJECT_PATH}.git"
fi

git fetch --quiet origin "$DEFAULT_BRANCH"
git checkout --quiet --detach "origin/$DEFAULT_BRANCH"
MAIN_SHA="$(git rev-parse HEAD)"

PREVIOUS_SHA="$(git ls-remote origin "refs/heads/$ORBIT_NEXT_BRANCH" | cut -f1)"
PREVIOUS_MAIN=none
PREVIOUS_MERGE_REQUESTS=none
PREVIOUS_SCHEMA_MR=none
SCHEMAS=""
if [ -n "$PREVIOUS_SHA" ]; then
  git fetch --quiet origin "$ORBIT_NEXT_BRANCH"
  PREVIOUS_MAIN="$(trailer Orbit-Next-Main "$PREVIOUS_SHA")"
  PREVIOUS_MERGE_REQUESTS="$(trailer Orbit-Next-Merge-Requests "$PREVIOUS_SHA")"
  PREVIOUS_SCHEMA_MR="$(trailer Orbit-Next-Schema-MR "$PREVIOUS_SHA")"
  SCHEMAS="$(git log -1 --format='%(trailers:key=Orbit-Next-Schemas,valueonly)' "$PREVIOUS_SHA")"
fi
log "orbit-next-rebuild: main=$MAIN_SHA previous=${PREVIOUS_SHA:-none} previous_schema_mr=$PREVIOUS_SCHEMA_MR dry_run=$DRY_RUN"

MRS="$(api --paginate "projects/$PROJECT_ID/merge_requests?state=opened&target_branch=$(jq -rn --arg b "$DEFAULT_BRANCH" '$b|@uri')&labels=$(jq -rn --arg l "$ORBIT_NEXT_LABEL" '$l|@uri')&per_page=100" \
  | jq -s -c --arg previous "${PREVIOUS_SCHEMA_MR%@*}" \
    'add // [] | sort_by((.iid | tostring) != $previous, .iid) | .[]')"

INCLUDED=()
SCHEMA_MR=none
while IFS= read -r mr; do
  [ -z "$mr" ] && continue
  iid="$(printf '%s' "$mr" | jq -r '.iid')"
  author_id="$(printf '%s' "$mr" | jq -r '.author.id')"

  sha="$(approved_commit "$iid" "$author_id")"
  if [ -z "$sha" ]; then
    log "!$iid: skipped, no commit has every approval it needs"
    continue
  fi
  if ! git fetch --quiet origin "$sha"; then
    log "!$iid: skipped, approved commit $sha cannot be fetched"
    continue
  fi

  is_schema=false
  if changes_schema "$(git merge-base "$MAIN_SHA" "$sha")" "$sha"; then
    is_schema=true
    if [ "$SCHEMA_MR" != "none" ]; then
      log "!$iid: left out, !${SCHEMA_MR%@*} already changes the schema on $ORBIT_NEXT_BRANCH"
      comment_once "$iid" "orbit-next-rebuild:schema:$sha" \
        "This merge request changes the schema, and !${SCHEMA_MR%@*} already changes it on the \`$ORBIT_NEXT_BRANCH\` branch. Only one schema change runs on orbit-next at a time, so this one waits until !${SCHEMA_MR%@*} merges or loses the ~\"$ORBIT_NEXT_LABEL\" label."
      continue
    fi
  fi

  if ! git merge --quiet --no-ff --no-edit -m "Merge !$iid at $sha into $ORBIT_NEXT_BRANCH" "$sha" >/dev/null 2>&1; then
    git merge --abort
    log "!$iid: left out, it conflicts"
    comment_once "$iid" "orbit-next-rebuild:conflict:$sha" \
      "This merge request is left out of the \`$ORBIT_NEXT_BRANCH\` branch: commit $sha conflicts with \`$DEFAULT_BRANCH\` or with another merge request on orbit-next. Rebase it to bring it back."
    continue
  fi

  if $is_schema && ran_with_other_tables HEAD; then
    git reset --quiet --hard HEAD^
    log "!$iid: commit $sha left out, orbit-next already ran its schema version with other tables"
    comment_once "$iid" "orbit-next-rebuild:schema-version:$sha" \
      "Commit $sha is left out of the \`$ORBIT_NEXT_BRANCH\` branch: orbit-next already ran schema version $(schema_version "$sha") with other graph tables, and it only migrates forward. Bump the schema version to bring it in."
    kept="${PREVIOUS_SCHEMA_MR#*@}"
    if [ "${PREVIOUS_SCHEMA_MR%@*}" != "$iid" ] || [ "$kept" = "$sha" ] \
      || ! git merge --quiet --no-ff --no-edit -m "Merge !$iid at $kept into $ORBIT_NEXT_BRANCH" "$kept" >/dev/null 2>&1; then
      git merge --abort 2>/dev/null || true
      continue
    fi
    sha="$kept"
    log "!$iid: kept at $sha, the commit already on $ORBIT_NEXT_BRANCH"
  fi

  if $is_schema; then
    SCHEMA_MR="$iid@$sha"
  fi
  INCLUDED+=("!$iid@$sha")
  log "!$iid: merged at $sha"
done <<< "$MRS"

MERGE_REQUESTS=none
if [ "${#INCLUDED[@]}" -gt 0 ]; then
  MERGE_REQUESTS="$(printf '%s\n' "${INCLUDED[@]}" | sort -t@ -k1.2,1n | paste -sd' ' -)"
fi
if [ -n "$PREVIOUS_SHA" ] && [ "$MERGE_REQUESTS" = "$PREVIOUS_MERGE_REQUESTS" ]; then
  if [ "$MAIN_SHA" = "$PREVIOUS_MAIN" ]; then
    log "orbit-next-rebuild: nothing changed since $PREVIOUS_SHA"
    exit 0
  fi
  previous_age=$(( $(date -u +%s) - $(git log -1 --format=%ct "$PREVIOUS_SHA") ))
  if [ "$previous_age" -lt "$MAIN_INTERVAL_SECONDS" ]; then
    log "orbit-next-rebuild: only $DEFAULT_BRANCH moved, and the last build is ${previous_age}s old; waiting for ${MAIN_INTERVAL_SECONDS}s"
    exit 0
  fi
fi

HEAD_SCHEMA="$(schema_version HEAD)=$(tables_id HEAD)"
if ! tr " " "\n" <<< "$SCHEMAS" | grep -qx "$HEAD_SCHEMA"; then
  SCHEMAS="${SCHEMAS:+$SCHEMAS }$HEAD_SCHEMA"
fi

git commit --quiet --allow-empty \
  -m "chore(orbit-next): rebuild from $DEFAULT_BRANCH at ${MAIN_SHA:0:12} with ${#INCLUDED[@]} merge request(s)" \
  -m "Orbit-Next-Main: $MAIN_SHA
Orbit-Next-Merge-Requests: $MERGE_REQUESTS
Orbit-Next-Schema-MR: $SCHEMA_MR
Orbit-Next-Schemas: $SCHEMAS"
log "orbit-next-rebuild: merge_requests=$MERGE_REQUESTS schema_mr=$SCHEMA_MR"

if [ "$DRY_RUN" = "true" ]; then
  log "DRY_RUN: not pushing $(git rev-parse HEAD) to $ORBIT_NEXT_BRANCH"
  exit 0
fi
git push --quiet --force-with-lease="refs/heads/$ORBIT_NEXT_BRANCH:$PREVIOUS_SHA" origin "HEAD:refs/heads/$ORBIT_NEXT_BRANCH"
log "orbit-next-rebuild: pushed $(git rev-parse HEAD) to $ORBIT_NEXT_BRANCH"
