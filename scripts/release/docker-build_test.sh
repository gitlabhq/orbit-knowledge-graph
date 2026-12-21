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
mkdir "$FIXTURES/bin"
touch "$FIXTURES/sccache-key"

cat > "$FIXTURES/bin/docker" <<'STUB'
#!/bin/sh
[ "$1" = buildx ] && [ "$2" = build ] || exit 0
printf '%s\n' "$*" > "$FIXTURES/build-args"
metadata="$(printf '%s' "$*" | sed -n 's/.*--metadata-file \([^ ]*\).*/\1/p')"
printf '{"containerimage.digest": "sha256:%064d"}' 0 > "$metadata"
STUB
chmod +x "$FIXTURES/bin/docker"

build() {
  (cd "$FIXTURES" && env PATH="$FIXTURES/bin:$PATH" CI_REGISTRY_IMAGE=registry.example/gkg \
    CI_COMMIT_REF_PROTECTED="$1" SCCACHE_GCS_KEY="$FIXTURES/sccache-key" ${2:+SHARED_CACHE_WRITE="$2"} \
    sh "$HERE/docker-build.sh" registry.example/gkg:test) > /dev/null 2>&1
  for flag in READ_WRITE --cache-to sccache_gcs_key --cache-from; do
    grep -c -- "$flag" "$FIXTURES/build-args" || true
  done | paste -sd' ' -
}

check "a protected build writes the shared caches" "1 1 1 1" "$(build true)"
check "a protected build with shared cache writes off only reads the registry cache" "0 0 0 1" "$(build true false)"
check "an unprotected build only reads the registry cache" "0 0 1 1" "$(build false)"

if [ "$failures" -gt 0 ]; then
  printf '%d check(s) failed\n' "$failures"
  exit 1
fi
