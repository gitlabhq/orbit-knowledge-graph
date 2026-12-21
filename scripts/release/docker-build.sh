#!/bin/sh

set -e

IMAGE_NAME="${IMAGE_NAME:-gkg}"

if [ "$#" -eq 0 ]; then
  echo "Usage: $0 <tag> [tag...]"
  exit 1
fi

if [ -n "$CI_REGISTRY_USER" ] && [ -n "$CI_REGISTRY_PASSWORD" ] && [ -n "$CI_REGISTRY" ]; then
  echo "$CI_REGISTRY_PASSWORD" | docker login -u "$CI_REGISTRY_USER" --password-stdin "$CI_REGISTRY"
fi

ARCH=$(uname -m)
case "$ARCH" in
  aarch64) PLATFORM="linux/arm64" ;;
  *)       PLATFORM="linux/amd64" ;;
esac

BUILD_ARGS=""
if [ -n "$GKG_VERSION" ]; then
  BUILD_ARGS="--build-arg GKG_VERSION=$GKG_VERSION"
fi
if [ -n "$ORBIT_BILLING_ENFORCED" ]; then
  BUILD_ARGS="$BUILD_ARGS --build-arg ORBIT_BILLING_ENFORCED=$ORBIT_BILLING_ENFORCED"
fi
CACHE_REF="${CI_REGISTRY_IMAGE}/cache/${IMAGE_NAME}:${PLATFORM##*/}"
CACHE_TO=""
SHARED_CACHE_WRITE="${SHARED_CACHE_WRITE:-true}"
if [ "${CI_COMMIT_REF_PROTECTED:-}" = "true" ] && [ "$SHARED_CACHE_WRITE" = "true" ]; then
  BUILD_ARGS="$BUILD_ARGS --build-arg SCCACHE_GCS_RW_MODE=READ_WRITE"
  CACHE_TO="--cache-to type=registry,mode=max,compression=zstd,oci-mediatypes=true,ref=${CACHE_REF}"
fi

SECRET_ARGS=""
if [ "$SHARED_CACHE_WRITE" = "true" ] && [ -n "$SCCACHE_GCS_KEY" ] && [ -f "$SCCACHE_GCS_KEY" ]; then
  SECRET_ARGS="--secret id=sccache_gcs_key,src=$SCCACHE_GCS_KEY"
fi

TAGS=""
for tag in "$@"; do
  TAGS="$TAGS -t $tag"
done

echo "Building for ${PLATFORM}:$TAGS"

docker buildx create --use 2>/dev/null || true

METADATA_FILE=$(mktemp)

docker buildx build \
  --platform "$PLATFORM" \
  --output type=image,push=true,oci-mediatypes=true,compression=zstd,compression-level=19,force-compression=true \
  --metadata-file "$METADATA_FILE" \
  --cache-from "type=registry,ref=${CACHE_REF}" \
  $CACHE_TO \
  --label "com.gitlab/ci-pipeline-url=${CI_PIPELINE_URL}" \
  --label "com.gitlab/ci-job-url=${CI_JOB_URL}" \
  --label "com.gitlab/commit-sha=${CI_COMMIT_SHA}" \
  --provenance=true \
  $BUILD_ARGS \
  $SECRET_ARGS \
  $TAGS \
  .

DIGEST=$(grep -oE '"containerimage\.digest": *"sha256:[0-9a-f]{64}"' "$METADATA_FILE" | head -n1 | grep -oE 'sha256:[0-9a-f]{64}')
if [ -z "$DIGEST" ]; then
  echo "buildx reported no image digest" >&2
  exit 1
fi
mkdir -p image-digests
printf '%s\n' "$DIGEST" > "image-digests/${PLATFORM##*/}"
echo "Pushed ${DIGEST} as:${TAGS}"
