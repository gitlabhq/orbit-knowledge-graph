#!/usr/bin/env bash
set -euo pipefail

: "${AUTOMATION_BOT_TOKEN:?}"
: "${CI_COMMIT_SHA:?}" "${CI_COMMIT_SHORT_SHA:?}" "${CI_PROJECT_PATH:?}" "${CI_SERVER_HOST:?}"

BRANCH="${DEPLOY_BRANCH:-deploy/staging}"
CHART_REPO="oci://registry.gitlab.com/gitlab-org/orbit/orbit-helm-charts/orbit"
CHART_VERSION="$(yq '.gkg.chart' e2e/config/versions.yaml)"
IMAGE_TAG="${DEV_PREFIX:-dev}-${CI_COMMIT_SHORT_SHA}"
REMOTE="https://gkg-automation:${AUTOMATION_BOT_TOKEN}@${CI_SERVER_HOST}/${CI_PROJECT_PATH}.git"

log() { printf '%s\n' "$*" >&2; }

workdir="$(mktemp -d)"
trap 'rm -rf "$workdir"' EXIT
deploy="$workdir/deploy"

if git clone --quiet --depth 1 --branch "$BRANCH" "$REMOTE" "$deploy" 2>/dev/null; then
  deployed="$(cat "$deploy/SOURCE_COMMIT" 2>/dev/null || true)"
  if [[ -n "$deployed" ]]; then
    git fetch --quiet origin "$deployed" 2>/dev/null || true
    status=0
    git merge-base --is-ancestor "$deployed" "$CI_COMMIT_SHA" || status=$?
    if [[ "$status" -eq 1 ]]; then
      log "${BRANCH} runs ${deployed}, which is not an ancestor of ${CI_COMMIT_SHA}; leaving it."
      exit 0
    elif [[ "$status" -ne 0 ]]; then
      log "Cannot compare ${deployed} with ${CI_COMMIT_SHA}."
      exit 1
    fi
  fi
else
  git init --quiet -b "$BRANCH" "$deploy"
  git -C "$deploy" remote add origin "$REMOTE"
fi

rm -rf "$deploy/orbit"
helm pull "$CHART_REPO" --version "$CHART_VERSION" --untar --untardir "$deploy"
IMAGE_TAG="$IMAGE_TAG" yq -i '.image.tag = strenv(IMAGE_TAG)' "$deploy/orbit/values.yaml"
printf '%s\n' "$CI_COMMIT_SHA" > "$deploy/SOURCE_COMMIT"

git -C "$deploy" add -A
if git -C "$deploy" diff --cached --quiet; then
  log "${BRANCH} already runs ${CI_COMMIT_SHA} with chart ${CHART_VERSION}."
  exit 0
fi

git -C "$deploy" -c user.name="Orbit automation bot" -c user.email="orbit-automation-bot@noreply.${CI_SERVER_HOST}" \
  commit --quiet \
  -m "Deploy ${CI_COMMIT_SHORT_SHA} with chart ${CHART_VERSION}" \
  -m "Image: registry.gitlab.com/${CI_PROJECT_PATH}/gkg:${IMAGE_TAG}" \
  -m "Source: ${CI_PROJECT_URL:-}/-/commit/${CI_COMMIT_SHA}" \
  -m "Pipeline: ${CI_PIPELINE_URL:-}"
git -C "$deploy" push --quiet -o ci.skip origin "HEAD:refs/heads/${BRANCH}"
log "Pushed ${CI_COMMIT_SHORT_SHA} (chart ${CHART_VERSION}, image ${IMAGE_TAG}) to ${BRANCH}."
