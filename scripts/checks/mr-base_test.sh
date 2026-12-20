#!/bin/sh
set -eu

HELPER="$(cd "$(dirname "$0")" && pwd)/mr-base.sh"
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@t GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@t
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=maintenance.auto GIT_CONFIG_VALUE_0=false
failures=0

git init -q "$WORK/origin"
cd "$WORK/origin"
git checkout -q -b main
distinct_date_clock=1700000000
next_distinct_date() { distinct_date_clock=$((distinct_date_clock + 60)); export GIT_AUTHOR_DATE="$distinct_date_clock +0000" GIT_COMMITTER_DATE="$distinct_date_clock +0000"; }
commit() { next_distinct_date; echo "$2" >"$1"; git add "$1"; git commit -q -m "$3"; }
commit f 0 base
for i in $(seq 1 5); do commit f "$i" "main $i"; done
OLD_BASE=$(git rev-parse HEAD)
for i in $(seq 6 120); do commit f "$i" "main $i"; done
MAIN_TIP=$(git rev-parse HEAD)

build_mr() {
    git checkout -q -b "mr$1" "${2:-$OLD_BASE}"
    for i in $(seq 1 "$1"); do commit "mr.txt" "$i" "mr $i"; done
    MR_HEAD=$(git rev-parse HEAD)
    git checkout -q main
}
build_mr 1 "$(git rev-parse main~2)"; SQUASHED=$MR_HEAD
build_mr 3; SHORT=$MR_HEAD
build_mr 30; LONG=$MR_HEAD

merge_commit() { git checkout -q -q --detach "$1"; git merge -q --no-ff -m merge "$2" >/dev/null; git rev-parse HEAD; }

run_case() {
    name=$1 head=$2 target=$3 want=$4
    clone="$WORK/clone-$name"
    git init -q "$clone"
    git -C "$clone" remote add origin "file://$WORK/origin"
    git -C "$clone" fetch -q --depth=20 origin "$head"
    git -C "$clone" checkout -q --detach FETCH_HEAD
    got=$(cd "$clone" && env CI_MERGE_REQUEST_IID=1 CI_MERGE_REQUEST_DIFF_BASE_SHA="$OLD_BASE" \
        CI_MERGE_REQUEST_TARGET_BRANCH_SHA="$target" sh -c '
            . "$0"
            base=$(mr_base_sha)
            git diff --name-only "$(mr_diff_range "$base")"' "$HELPER" 2>"$clone.err") || got="ERROR: $(cat "$clone.err")"
    if [ "$got" = "$want" ]; then echo "ok   $name"; else echo "FAIL $name: wanted '$want', got '$got'"; failures=$((failures + 1)); fi
}

next_distinct_date; LONG_MERGE=$(merge_commit "$MAIN_TIP" "$LONG")
next_distinct_date; SQUASHED_MERGE=$(merge_commit "$MAIN_TIP" "$SQUASHED")
run_case merged-results-long "$LONG_MERGE" "$MAIN_TIP" mr.txt
run_case merge-train-squashed "$SQUASHED_MERGE" "$MAIN_TIP" mr.txt
run_case detached-long "$LONG" "" mr.txt
run_case detached-short "$SHORT" "" mr.txt

if (unset CI_MERGE_REQUEST_DIFF_BASE_SHA CI_MERGE_REQUEST_TARGET_BRANCH_SHA CI_MERGE_REQUEST_IID
    . "$HELPER"
    ! mr_base_sha >/dev/null && [ "$(mr_diff_range origin/main)" = "origin/main...HEAD" ]); then
    echo "ok   local"
else
    echo "FAIL local"; failures=$((failures + 1))
fi

status_of() (
    unset CI_MERGE_REQUEST_DIFF_BASE_SHA CI_MERGE_REQUEST_TARGET_BRANCH_SHA
    export "$@"
    . "$HELPER"
    cd "$WORK/clone-detached-short"
    status=0
    mr_base_sha >/dev/null 2>&1 || status=$?
    echo "$status"
)
if [ "$(status_of CI_MERGE_REQUEST_DIFF_BASE_SHA=)" = 1 ] && [ "$(status_of CI_MERGE_REQUEST_DIFF_BASE_SHA=$(printf 'a%.0s' $(seq 40)))" = 2 ]; then
    echo "ok   missing and unfetchable base"
else
    echo "FAIL missing and unfetchable base"; failures=$((failures + 1))
fi

exit "$failures"
