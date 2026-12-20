#!/bin/bash
set -euo pipefail
IFS=$'\n\t'
if compgen -G '/usr/share/gkg/dashboards/dedicated/*.json' >/dev/null; then
  cp /usr/share/gkg/dashboards/dedicated/*.json /dashboards/
  echo "extracted $(find /dashboards -name '*.json' | wc -l) dashboards"
else
  echo "image ships no dashboards under /usr/share/gkg/dashboards/dedicated; existing ConfigMaps left untouched"
fi
