#!/usr/bin/env bash

set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

VERSIONS="$E2E_DIR/config/versions.yaml"
GKG_PROJECT="77960826"
CHART_PROJECT="79421572"

command -v yq >/dev/null 2>&1 || { echo "yq (mikefarah v4+) required"; exit 1; }

log "Finding latest gkg release"
RELEASE_TAG=$(curl -sSL --fail \
  "https://gitlab.com/api/v4/projects/${GKG_PROJECT}/releases?per_page=1" \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d[0]["tag_name"] if d else "")')
[[ "$RELEASE_TAG" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] \
  || { echo "Unexpected gkg release tag: '$RELEASE_TAG'"; exit 1; }
IMAGE_TAG="${RELEASE_TAG#v}"
log "  image tag: $IMAGE_TAG"

IMAGE_TAG="$IMAGE_TAG" yq -i '.gkg.image.tag = strenv(IMAGE_TAG)' "$VERSIONS"

log "Finding latest orbit chart release"
CHART_TAG=$(curl -sSL --fail \
  "https://gitlab.com/api/v4/projects/${CHART_PROJECT}/releases?per_page=1" \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d[0]["tag_name"] if d else "")')
[[ "$CHART_TAG" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] \
  || { echo "Unexpected orbit chart release tag: '$CHART_TAG'"; exit 1; }
CHART_VERSION="${CHART_TAG#v}"
log "  chart version: $CHART_VERSION"

CHART_VERSION="$CHART_VERSION" yq -i '.gkg.chart = strenv(CHART_VERSION)' "$VERSIONS"

log "Updated $VERSIONS"
log "Review with:"
log "  git diff -- e2e/config/versions.yaml"
