#!/bin/sh
set -eu
IFS="$(printf '\n\t')"
if [ -z "$(ls /dashboards 2>/dev/null)" ]; then
  echo "no dashboards extracted; skipping apply and prune"
  exit 0
fi
applied=""
for f in /dashboards/*.json; do
  file=$(basename "$f")
  cm="${NAME_PREFIX}-dashboard-${file%.dashboard.json}"
  kubectl create configmap "$cm" --from-file="$file=$f" --dry-run=client -o yaml >"/tmp/${cm}.yaml"
  kubectl apply --server-side --force-conflicts -f "/tmp/${cm}.yaml"
  kubectl label configmap "$cm" --overwrite \
    grafana_dashboard=1 \
    "app.kubernetes.io/name=$APP_NAME" \
    "app.kubernetes.io/instance=$INSTANCE" \
    app.kubernetes.io/component=dashboards \
    app.kubernetes.io/part-of=orbit
  kubectl annotate configmap "$cm" --overwrite grafana_folder=Orbit
  applied="$applied $cm"
done
existing_cms=$(kubectl get configmaps -l "app.kubernetes.io/name=$APP_NAME,app.kubernetes.io/instance=$INSTANCE,app.kubernetes.io/component=dashboards" -o name) || {
  echo "failed to list existing dashboard ConfigMaps" >&2
  exit 1
}
# Chart 3.x dashboards carry the old part-of label; without this they stay as duplicates.
legacy_cms=$(kubectl get configmaps -l "app.kubernetes.io/part-of=gkg,app.kubernetes.io/component=dashboards,app.kubernetes.io/instance=$INSTANCE" -o name) || {
  echo "failed to list chart 3.x dashboard ConfigMaps" >&2
  exit 1
}
# A 3.x ConfigMap of this release matches both selectors.
existing_cms=$(printf '%s\n%s\n' "$existing_cms" "$legacy_cms" | sort -u)
for existing in $existing_cms; do
  short="${existing#configmap/}"
  case " $applied " in
  *" $short "*) ;;
  *)
    echo "pruning stale dashboard ConfigMap $short"
    kubectl delete configmap "$short"
    ;;
  esac
done
echo "applied:$applied"
