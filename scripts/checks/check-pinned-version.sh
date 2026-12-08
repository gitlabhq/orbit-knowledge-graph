#!/usr/bin/env bash
set -euo pipefail

BASE_REF="${1:-origin/main}"

source "$(dirname "$0")/ci-skip-utils.sh"
DIFF_RANGE=$(mr_diff_range "$BASE_REF")
if ci_skip_requested "pinned-version-check"; then
    echo "✅ [skip pinned-version-check] requested — skipping."
    exit 0
fi

COVERS='
query_dsl          ^(config/schemas/graph_query\.schema\.json|crates/query-engine/compiler/src/(input\.rs|passes/validate(\.rs|/[^/]+\.rs)))$
raw_output_format  ^(crates/query-engine/formatters/src/(graph|lib)\.rs|config/schemas/query_response\.json)$
toon_output_format ^(crates/query-engine/formatters/src/(toon|graph|lib|text)\.rs)$
gql_output_format  ^(crates/query-engine/formatters/src/gql/[^/]+\.rs|crates/query-engine/formatters/src/(graph|lib|text)\.rs)$
'

changed_files=$(git diff --name-only "$DIFF_RANGE")
versions_diff=$(git diff "$DIFF_RANGE" -- config/versions.yaml)
failed=()

while read -r pin pattern; do
    [ -n "$pin" ] || continue
    if ! grep -qE "$pattern" <<<"$changed_files"; then
        echo "✅ $pin: no covered files changed."
    elif grep -qE "^\+${pin}:" <<<"$versions_diff"; then
        echo "✅ $pin: covered files changed and the pin was bumped."
    else
        echo "❌ $pin: covered files changed but the pin was not bumped."
        failed+=("$pin")
    fi
done <<<"$COVERS"

if [ "${#failed[@]}" -eq 0 ]; then
    exit 0
fi

echo ""
echo "Bump in config/versions.yaml: ${failed[*]}"
echo "If the change does not affect the shape (comments, refactoring, tests),"
echo "add [skip pinned-version-check] to the MR description or set"
echo "SKIP_PINNED_VERSION_CHECK=1 locally."
exit 1
