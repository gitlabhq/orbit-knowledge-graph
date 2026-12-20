{{- $by := join ", " .Values.alerts.aggregationLabels -}}
{{- $byContainer := join ", " (concat .Values.alerts.aggregationLabels (list "container")) -}}
{{- $sev := .Values.alerts.severities -}}
{{- $ruleLabels := .Values.alerts.additionalRuleLabels | default (dict) -}}
{{- $critical := merge (dict "alert_type" "cause" "severity" $sev.critical) $ruleLabels | toYaml -}}
{{- $warning := merge (dict "alert_type" "cause" "severity" $sev.warning) $ruleLabels | toYaml -}}
{{- /* Several releases can share a namespace and a Prometheus, so every rule matches only this release's pods. */ -}}
{{- $release := printf "namespace=\"%s\", pod=~\"%s-(webserver|gateway|dispatcher|health-check|indexer)-.+\"" .Release.Namespace (include "orbit.fullname" .) -}}
groups:
  - name: orbit-alerts
    rules:
      - alert: OrbitAuthFilterMissing
        expr: sum by ({{ $by }}) (rate(gkg_query_engine_compiler_rejected_total{failure_reason="security", {{ $release }}}[5m])) > 0
        for: 1m
        labels:
          {{- $critical | nindent 10 }}
        annotations:
          description: A query reached the compiler without a valid security context; the compiler rejected it, but this path means authorization filtering would have been bypassed.
          runbook_url: https://runbooks.gitlab.com/orbit/alerts/OrbitAuthFilterMissing/
          title: An Orbit query reached the compiler without a security context
      - alert: OrbitContainerOOMKilled
        expr: sum by ({{ $byContainer }}) ((increase(kube_pod_container_status_restarts_total{container=~"{{ include "orbit.name" . }}-.*", {{ $release }}}[10m]) > 0) and on (namespace, pod, container) (kube_pod_container_status_last_terminated_reason{reason="OOMKilled", container=~"{{ include "orbit.name" . }}-.*", {{ $release }}} == 1)) > 0
        for: 1m
        labels:
          {{- $warning | nindent 10 }}
        annotations:
          description: An Orbit container was OOM killed; its memory limit is too small for the workload.
          runbook_url: https://runbooks.gitlab.com/orbit/alerts/OrbitContainerOOMKilled/
          title: "{{ `{{ $labels.container }}` }} containers are being OOM killed"
      - alert: OrbitPipelineInvariantViolated
        expr: sum by ({{ $by }}) (rate(gkg_query_engine_compiler_rejected_total{failure_reason=~"lowering|enforcement|codegen|pipeline", {{ $release }}}[5m])) > 0
        for: 1m
        labels:
          {{- $critical | nindent 10 }}
        annotations:
          description: The query compiler reached a state that upstream validation should have prevented; the generated SQL could have been incorrect.
          runbook_url: https://runbooks.gitlab.com/orbit/alerts/OrbitPipelineInvariantViolated/
          title: The Orbit query compiler violated an internal invariant
