#!/bin/sh

mr_base_sha() {
    _base="${CI_MERGE_REQUEST_TARGET_BRANCH_SHA:-${CI_MERGE_REQUEST_DIFF_BASE_SHA:-}}"
    [ -n "$_base" ] || return 1
    git cat-file -e "${_base}^{commit}" 2>/dev/null || git fetch origin "$_base" --depth=1 >&2 || {
        echo "Could not fetch the merge request base commit $_base." >&2
        return 2
    }
    printf '%s\n' "$_base"
}

mr_diff_range() {
    if [ -n "${CI_MERGE_REQUEST_IID:-}" ]; then
        printf '%s..HEAD\n' "$1"
    else
        printf '%s...HEAD\n' "$1"
    fi
}
