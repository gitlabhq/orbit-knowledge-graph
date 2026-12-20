{{/*
Expand the name of the chart.
*/}}
{{- define "orbit.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
Truncated to 63 chars for DNS naming spec compliance.
*/}}
{{- define "orbit.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if or (eq $name .Release.Name) (hasSuffix $name .Release.Name) }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "orbit.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels.
*/}}
{{- define "orbit.labels" -}}
helm.sh/chart: {{ include "orbit.chart" . }}
{{ include "orbit.selectorLabels" . }}
app.kubernetes.io/version: {{ include "orbit.versionLabel" .Values.image.tag | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels.
*/}}
{{- define "orbit.selectorLabels" -}}
app.kubernetes.io/name: {{ include "orbit.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
An image tag as a label value: without a digest suffix, at most 63 characters.
Usage: {{ include "orbit.versionLabel" .Values.image.tag }}
*/}}
{{- define "orbit.versionLabel" -}}
{{- . | toString | splitList "@" | first | trunc 63 | trimSuffix "-" | trimSuffix "." | trimSuffix "_" -}}
{{- end }}

{{/*
Component labels - include chart-level metadata plus component identity.
When serviceTag is passed, the version label reflects the resolved per-service tag.
Usage: {{ include "orbit.componentLabels" (dict "root" . "component" "webserver" "serviceTag" .Values.webserver.image.tag) }}
*/}}
{{- define "orbit.componentLabels" -}}
helm.sh/chart: {{ include "orbit.chart" .root }}
{{ include "orbit.componentSelectorLabels" . }}
app.kubernetes.io/version: {{ include "orbit.versionLabel" (include "orbit.serviceImageTag" (dict "root" .root "serviceTag" .serviceTag)) | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
{{- end }}

{{/*
Component selector labels.
Usage: {{ include "orbit.componentSelectorLabels" (dict "root" . "component" "webserver") }}
*/}}
{{- define "orbit.componentSelectorLabels" -}}
app.kubernetes.io/name: {{ include "orbit.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end }}

{{/*
Service account name.
*/}}
{{- define "orbit.serviceAccountName" -}}
{{- if .Values.serviceAccount.name }}
{{- .Values.serviceAccount.name }}
{{- else }}
{{- include "orbit.fullname" . }}
{{- end }}
{{- end }}

{{/*
Resolve the effective image tag for a given service.
Prefers the per-service tag (e.g. webserver.image.tag) when non-empty;
falls back to the global image.tag otherwise.

Usage: {{ include "orbit.serviceImageTag" (dict "root" . "serviceTag" .Values.webserver.image.tag) }}
*/}}
{{- define "orbit.serviceImageTag" -}}
{{- .serviceTag | default .root.Values.image.tag -}}
{{- end }}

{{/*
Resolve the effective image repository for a given service.
Prefers the per-service repository when non-empty;
falls back to the global image.repository otherwise.

Usage: {{ include "orbit.serviceImageRepository" (dict "root" . "serviceRepository" .Values.webserver.image.repository) }}
*/}}
{{- define "orbit.serviceImageRepository" -}}
{{- .serviceRepository | default .root.Values.image.repository -}}
{{- end }}

{{/*
Schedule config block for config files.
Renders explicit task keys with serde(flatten)-compatible structure.
Usage: {{ include "orbit.scheduleConfig" . }}
*/}}
{{- define "orbit.scheduleConfig" -}}
{{- toYaml .Values.schedule.tasks -}}
{{- end }}

{{/*
The root namespace allowlist keys of the app `schedule:` section, left out while
unset so images without the setting still load their config.
Usage: {{- with (include "orbit.scheduleAllowlistConfig" . | trim) }}{{ . | nindent 6 }}{{- end }}
*/}}
{{- define "orbit.scheduleAllowlistConfig" -}}
{{- with .Values.schedule.rootNamespaceAllowlist }}
root_namespace_allowlist: {{ toJson . }}
{{- end }}
{{- if .Values.schedule.requireRootNamespaceAllowlist }}
require_root_namespace_allowlist: true
{{- end }}
{{- end }}

{{/*
NATS connection URL. Parent charts depending on this chart can override
this template in their own _helpers.tpl to derive the URL from their own
release (e.g. a bundled NATS subchart).
Usage: {{ include "orbit.natsUrl" . }}
*/}}
{{- define "orbit.natsUrl" -}}
{{- required "nats.url is required: the JetStream connection URL, e.g. nats://nats.nats.svc.cluster.local:4222" .Values.nats.url -}}
{{- end }}

{{/*
GitLab base URL. Parent charts depending on this chart can override this
template in their own _helpers.tpl to derive the URL from their own release
(e.g. a bundled GitLab subchart).
Usage: {{ include "orbit.gitlabBaseUrl" . }}
*/}}
{{- define "orbit.gitlabBaseUrl" -}}
{{- required "gitlab.baseUrl is required: the GitLab instance URL, e.g. https://gitlab.example.com" .Values.gitlab.baseUrl -}}
{{- end }}

{{/*
ClickHouse datalake URL. Parent charts depending on this chart can override
this template in their own _helpers.tpl to derive the URL from their own
release (e.g. a bundled ClickHouse subchart).
Usage: {{ include "orbit.clickhouseDatalakeUrl" . }}
*/}}
{{- define "orbit.clickhouseDatalakeUrl" -}}
{{- $c := .Values.clickhouse.datalake -}}
{{- $host := required "clickhouse.datalake.host is required: the ClickHouse host serving the datalake database" $c.host -}}
{{- printf "%s://%s:%v" (ternary "https" "http" $c.ssl) $host $c.httpPort -}}
{{- end }}

{{/*
ClickHouse graph URL. Parent charts depending on this chart can override
this template in their own _helpers.tpl to derive the URL from their own
release (e.g. a bundled ClickHouse subchart).
Usage: {{ include "orbit.clickhouseGraphUrl" . }}
*/}}
{{- define "orbit.clickhouseGraphUrl" -}}
{{- $c := .Values.clickhouse.graph -}}
{{- $host := required "clickhouse.graph.host is required: the ClickHouse host serving the graph database" $c.host -}}
{{- printf "%s://%s:%v" (ternary "https" "http" $c.ssl) $host $c.httpPort -}}
{{- end }}

{{/*
ClickHouse config block for config files (HTTP connection, no password).
The `url` is provided by the caller so the URL template can be overridden
independently of the rest of the config. `name` is the values path of the
config block, used to name the setting in required-value errors. `context` is an
optional suffix for those errors, so a caller passing a per-pool merged config can
say which pool it was resolving.
`ha` is clickhouse.ha.enabled; it turns `replicated` on for every connection.
Usage: {{ include "orbit.clickhouseConfig" (dict "name" "clickhouse.datalake" "ha" .Values.clickhouse.ha.enabled "url" (include "orbit.clickhouseDatalakeUrl" .) "config" .Values.clickhouse.datalake) }}
*/}}
{{- define "orbit.clickhouseConfig" -}}
{{- $ctx := .context | default "" -}}
url: {{ .url | quote }}
database: {{ required (printf "%s.database is required%s: the ClickHouse database name" .name $ctx) .config.database | quote }}
username: {{ required (printf "%s.user is required%s: the ClickHouse user to connect as" .name $ctx) .config.user | quote }}
{{- if or .ha .config.replicated }}
{{- if eq (toString (dig "insert_quorum" "" (.config.sessionSettings | default dict))) "0" }}
{{- fail (printf "%s is replicated but sessionSettings.insert_quorum is 0" .name) }}
{{- end }}
replicated: true
{{- end }}
{{- if .config.sessionSettings }}
session_settings:
  {{- toYaml .config.sessionSettings | nindent 2 }}
{{- end }}
{{- if .config.insertSettings }}
insert_settings:
  {{- toYaml .config.insertSettings | nindent 2 }}
{{- end }}
{{- end }}

{{/*
ClickHouse graph config for read-only consumers (webserver, health-check).
Same connection as the write path, but as `clickhouse.graph.readUser`. That
falls back to `clickhouse.graph.user` when unset, so a single-user setup needs
no second value.
Usage: {{ include "orbit.clickhouseGraphReadConfig" . }}
*/}}
{{- define "orbit.clickhouseGraphReadConfig" -}}
{{- $g := .Values.clickhouse.graph -}}
{{- $read := mustMergeOverwrite (dict) (deepCopy $g) (dict "user" ($g.readUser | default $g.user)) -}}
{{- include "orbit.clickhouseConfig" (dict "name" "clickhouse.graph" "ha" .Values.clickhouse.ha.enabled "url" (include "orbit.clickhouseGraphUrl" .) "config" $read) -}}
{{- end }}

{{- define "orbit.expandedLogsConfig" -}}
{{- with .Values.metrics.expandedLogs }}
expanded_logs:
  global_override: {{ .globalOverride }}
  root_namespace_ids: {{ .rootNamespaceIds | toJson }}
{{- end }}
{{- end }}

{{/*
The analytics consent: never, always, or follow_gitlab. Unset means never. The
deprecated `analytics.enabled` maps true to always and false to never, and fails
beside any consent. A null `analytics.enabled` counts as unset.
Usage: {{ include "orbit.analyticsConsent" . }}
*/}}
{{- define "orbit.analyticsConsent" -}}
{{- $analytics := .Values.analytics -}}
{{- $consent := $analytics.consent | default "" -}}
{{- $legacy := kindIs "bool" $analytics.enabled -}}
{{- if and $legacy $consent -}}
{{- fail (printf "analytics.consent is %q and the deprecated analytics.enabled is set; remove analytics.enabled or set it to null" $consent) -}}
{{- else if $legacy -}}
{{- ternary "always" "never" $analytics.enabled -}}
{{- else -}}
{{- $consent | default "never" -}}
{{- end -}}
{{- end }}

{{/*
Analytics (Snowplow) config block for config files. Every supported Orbit
version reads `enabled`, and an unset `enabled` follows the GitLab product
usage data setting, so follow_gitlab renders no `enabled` key.
`collector_url` is omitted when the consent is never.
Usage: {{ include "orbit.analyticsConfig" . }}
*/}}
{{- define "orbit.analyticsConfig" -}}
{{- $consent := include "orbit.analyticsConsent" . -}}
{{- if ne $consent "follow_gitlab" -}}
enabled: {{ eq $consent "always" }}
{{ end -}}
{{- if ne $consent "never" -}}
collector_url: {{ required (printf "analytics.collector_url is required when analytics.consent is %s" $consent) .Values.analytics.collector_url | quote }}
{{ end -}}
{{- if and .Values.analytics.local_collector.enabled (eq .Values.analytics.deployment.type "self_managed") -}}
local_collector_url: {{ required "analytics.local_collector.url is required when analytics.local_collector.enabled is true" .Values.analytics.local_collector.url | quote }}
{{ end -}}
deployment:
  type: {{ .Values.analytics.deployment.type | quote }}
  environment: {{ .Values.analytics.deployment.environment | quote }}
{{- end }}

{{/*
Billing (Snowplow events) config block for config files.
`collector_url` is omitted when billing is disabled.
Both `auth_mode` keys render only when set, so an unset mode keeps the server default.
Usage: {{ include "orbit.billingConfig" . }}
*/}}
{{- define "orbit.billingConfig" -}}
enabled: {{ .Values.billing.enabled }}
{{- if .Values.billing.enabled }}
collector_url: {{ required "billing.collector_url is required when billing.enabled is true" .Values.billing.collector_url | quote }}
{{- end }}
{{- with .Values.billing.auth_mode }}
auth_mode: {{ . | quote }}
{{- end }}
{{- with .Values.billing.quota }}
quota:
  enabled: {{ .enabled }}
  {{- if .enabled }}
  customers_dot_url: {{ required "billing.quota.customers_dot_url is required when billing.quota.enabled is true" .customers_dot_url | quote }}
  {{- end }}
  {{- with .auth_mode }}
  auth_mode: {{ . | quote }}
  {{- end }}
  {{- if and .enabled (include "orbit.quotaUsesAdminToken" $) }}
  api_user: {{ required "billing.quota.api_user is required when billing.quota.enabled is true and auth_mode is admin_token" .api_user | quote }}
  {{- end }}
{{- end }}
{{- end }}

{{/*
Non-empty when the quota check authenticates with the CustomersDot admin token.
An empty mode counts too, since Orbit's default is admin_token.
Usage: {{ if include "orbit.quotaUsesAdminToken" . }}
*/}}
{{- define "orbit.quotaUsesAdminToken" -}}
{{- if has (.Values.billing.quota.auth_mode | default "") (list "" "admin_token") }}true{{- end }}
{{- end }}

{{/*
Feature flags config block. Passes every key under `.Values.features` straight
through to the Orbit `features:` config section, so new flags need no chart change.
Empty by default, so the default render omits the block and stays valid against
image tags whose config schema predates a flag; callers guard the `features:`
parent on a non-empty result.
Usage: {{ include "orbit.featuresConfig" . }}
*/}}
{{- define "orbit.featuresConfig" -}}
{{- with .Values.features }}
{{- toYaml . }}
{{- end }}
{{- end }}

{{/*
Container security context - hardened defaults.
*/}}
{{- define "orbit.securityContext" -}}
runAsNonRoot: true
runAsUser: 65532
readOnlyRootFilesystem: true
allowPrivilegeEscalation: false
capabilities:
  drop:
    - ALL
seccompProfile:
  type: RuntimeDefault
{{- end }}

{{/*
Pod security context.
*/}}
{{- define "orbit.podSecurityContext" -}}
fsGroup: 65532
runAsNonRoot: true
seccompProfile:
  type: RuntimeDefault
{{- end }}

{{/*
Mount path (under /etc/secrets) for a logical secret key.
Usage: {{ include "orbit.secretKeyPath" "gitlabJwtVerifyingKey" }}
*/}}
{{- define "orbit.secretKeyPath" -}}
{{- $paths := dict
    "gitlabJwtVerifyingKey" "gitlab/jwt/verifying_key"
    "gitlabJwtSigningKey"   "gitlab/jwt/signing_key"
    "datalakePassword"      "datalake/password"
    "graphPassword"         "graph/password"
    "graphReadPassword"     "graph/password"
    "quotaApiToken"         "billing/quota/api_token"
    "natsPassword"          "nats/password"
-}}
{{- index $paths . -}}
{{- end }}

{{/*
Volume name for a per-key Secret mount.
Usage: {{ include "orbit.perKeyVolumeName" "gitlabJwtVerifyingKey" }}
*/}}
{{- define "orbit.perKeyVolumeName" -}}
{{- printf "secret-%s" (kebabcase .) -}}
{{- end }}

{{/*
Resolve the Kubernetes Secret backing one logical credential.
Reads the advertised flat shape `secrets.<name>.{secretName,key}` and falls back
to the legacy `secrets.perKey.<name>.{secretName,key}`; the flat shape wins field
by field. `key` defaults to `secrets.keys.<name>`. `secretName` is required.
Returns JSON; consume with `fromJson`.
Usage: {{ $entry := include "orbit.secretEntry" (dict "root" . "name" "graphPassword") | fromJson }}
*/}}
{{- define "orbit.secretEntry" -}}
{{- $name := .name -}}
{{- $s := .root.Values.secrets | default dict -}}
{{- $flat := get $s $name | default dict -}}
{{- $legacy := get ($s.perKey | default dict) $name | default dict -}}
{{- $secretName := $flat.secretName | default $legacy.secretName -}}
{{- $key := $flat.key | default $legacy.key | default (get ($s.keys | default dict) $name) -}}
{{- $_ := required (printf "secrets.%s.secretName is required: the name of an existing Kubernetes Secret holding this credential" $name) $secretName -}}
{{- dict "secretName" $secretName "key" $key | toJson -}}
{{- end }}

{{/*
Secret volume definitions. Accepts a list of logical credential names.
One volume per requested name, resolved through `orbit.secretEntry`.
Usage: {{ include "orbit.secretVolume" (dict "root" . "keys" (list "gitlabJwtVerifyingKey" "datalakePassword" "graphPassword")) }}
*/}}
{{- define "orbit.secretVolume" -}}
{{- $root := .root -}}
{{- range $key := .keys }}
{{- $entry := include "orbit.secretEntry" (dict "root" $root "name" $key) | fromJson }}
- name: {{ include "orbit.perKeyVolumeName" $key }}
  secret:
    secretName: {{ $entry.secretName }}
    items:
      - key: {{ $entry.key }}
        path: {{ base (include "orbit.secretKeyPath" $key) }}
{{- end }}
{{- end }}

{{/*
Secret volume mounts matching `orbit.secretVolume`.
One subPath mount per key at its canonical /etc/secrets/<path>.
Usage: {{ include "orbit.secretVolumeMount" (dict "root" . "keys" (list "datalakePassword" "graphPassword")) }}
*/}}
{{- define "orbit.secretVolumeMount" -}}
{{- range $key := .keys }}
- name: {{ include "orbit.perKeyVolumeName" $key }}
  mountPath: /etc/secrets/{{ include "orbit.secretKeyPath" $key }}
  subPath: {{ base (include "orbit.secretKeyPath" $key) }}
  readOnly: true
{{- end }}
{{- end }}

{{/*
NATS client certificate volume. Only rendered when nats.tls.enabled is true and
nats.tls.existingSecret names a Secret. The server CA is not mounted here: it
goes through the OS trust store (trust.extraCAs, or the deprecated
nats.tls.keys.caCert), because async-nats skips the OS store as soon as a CA
file path is configured.
Usage: {{ include "orbit.natsTlsVolume" . }}
*/}}
{{- define "orbit.natsTlsVolume" -}}
{{- if and .Values.nats.tls.enabled .Values.nats.tls.existingSecret -}}
- name: nats-tls
  secret:
    secretName: {{ .Values.nats.tls.existingSecret }}
    items:
      - key: {{ .Values.nats.tls.keys.clientCert }}
        path: client.pem
      - key: {{ .Values.nats.tls.keys.clientKey }}
        path: client-key.pem
{{- end }}
{{- end }}

{{/*
NATS client certificate volume mount, matching orbit.natsTlsVolume.
Usage: {{ include "orbit.natsTlsVolumeMount" . }}
*/}}
{{- define "orbit.natsTlsVolumeMount" -}}
{{- if and .Values.nats.tls.enabled .Values.nats.tls.existingSecret -}}
- name: nats-tls
  mountPath: /etc/nats-tls
  readOnly: true
{{- end }}
{{- end }}

{{/*
NATS connection URL for the app config. With tls.enabled the scheme is forced
to tls:// so the client verifies the server against the OS trust store even
when no client certificate is configured.
Usage: {{ include "orbit.natsConnectionUrl" (dict "root" . "tls" .Values.nats.tls) }}
*/}}
{{- define "orbit.natsConnectionUrl" -}}
{{- $url := include "orbit.natsUrl" .root -}}
{{- if .tls.enabled -}}
{{- printf "tls://%s" ($url | trimPrefix "nats://" | trimPrefix "tls://") -}}
{{- else -}}
{{- $url -}}
{{- end -}}
{{- end }}

{{/*
Private CAs for the OS trust store: trust.extraCAs plus, while the deprecated
nats.tls.keys.caCert is set together with nats.tls.existingSecret, that key as
nats-ca. Validates the entries and returns a JSON list of {volume, mount}
pairs; consume with fromJsonArray.
Usage: {{ range include "orbit.trustCAs" . | fromJsonArray }}
*/}}
{{- define "orbit.trustCAs" -}}
{{- $entries := list -}}
{{- range .Values.trust.extraCAs -}}
{{- $entries = append $entries . -}}
{{- end -}}
{{- $tls := .Values.nats.tls -}}
{{- if and $tls.enabled $tls.existingSecret $tls.keys.caCert -}}
{{- $entries = append $entries (dict "name" "nats-ca" "secret" $tls.existingSecret "key" $tls.keys.caCert) -}}
{{- end -}}
{{- $seen := dict -}}
{{- $out := list -}}
{{- range $entries -}}
{{- $name := .name -}}
{{- if hasKey $seen $name -}}
{{- fail (printf "trust.extraCAs: name %q is not unique (nats-ca is reserved while nats.tls.keys.caCert is set)" $name) -}}
{{- end -}}
{{- $_ := set $seen $name true -}}
{{- if or (and .secret .configMap) (not (or .secret .configMap)) -}}
{{- fail (printf "trust.extraCAs[%s]: set exactly one of secret or configMap" $name) -}}
{{- end -}}
{{- if not .key -}}
{{- fail (printf "trust.extraCAs[%s]: key is required" $name) -}}
{{- end -}}
{{- $file := printf "%s.pem" $name -}}
{{- $volumeName := printf "trust-%s" $name -}}
{{- $items := list (dict "key" .key "path" $file) -}}
{{- $volume := dict "name" $volumeName -}}
{{- if .secret -}}
{{- $_ := set $volume "secret" (dict "secretName" .secret "items" $items) -}}
{{- else -}}
{{- $_ := set $volume "configMap" (dict "name" .configMap "items" $items) -}}
{{- end -}}
{{- $mount := dict "name" $volumeName "mountPath" (printf "/etc/pki/tls/certs/%s" $file) "subPath" $file "readOnly" true -}}
{{- $out = append $out (dict "volume" $volume "mount" $mount) -}}
{{- end -}}
{{- toJson $out -}}
{{- end }}

{{/*
Volumes for orbit.trustCAs, one per CA. Renders nothing when there are none, so
callers pass the indent instead of piping through nindent.
Usage: {{ include "orbit.trustVolumes" (dict "root" . "indent" 8) }}
*/}}
{{- define "orbit.trustVolumes" -}}
{{- range include "orbit.trustCAs" .root | fromJsonArray }}
{{- list .volume | toYaml | nindent $.indent }}
{{- end }}
{{- end }}

{{/*
Read-only subPath mounts for orbit.trustCAs at /etc/pki/tls/certs/<name>.pem,
where rustls-native-certs loads the file next to the platform roots.
Usage: {{ include "orbit.trustVolumeMounts" (dict "root" . "indent" 12) }}
*/}}
{{- define "orbit.trustVolumeMounts" -}}
{{- range include "orbit.trustCAs" .root | fromJsonArray }}
{{- list .mount | toYaml | nindent $.indent }}
{{- end }}
{{- end }}

{{/*
URL scheme of the internal listeners: the probe server and the health-check API.
Usage: {{ include "orbit.internalScheme" . }}
*/}}
{{- define "orbit.internalScheme" -}}
{{- ternary "https" "http" .Values.tls.internal.enabled -}}
{{- end }}

{{/*
Health-check API base URL. The namespaced name is one a certificate can carry.
Usage: {{ include "orbit.healthCheckUrl" . }}
*/}}
{{- define "orbit.healthCheckUrl" -}}
{{- printf "%s://%s-health-check.%s.svc:%v" (include "orbit.internalScheme" .) (include "orbit.fullname" .) .Release.Namespace .Values.healthCheck.port -}}
{{- end }}

{{/*
Certificate volume for the internal listeners. Renders nothing while
tls.internal is off, so callers pass the indent instead of piping through nindent.
Usage: {{ include "orbit.internalTlsVolume" (dict "root" . "indent" 8) }}
*/}}
{{- define "orbit.internalTlsVolume" -}}
{{- $internal := .root.Values.tls.internal }}
{{- if $internal.enabled }}
{{- $secret := required "tls.internal.existingSecret is required when tls.internal.enabled is true; name a Secret whose certificate covers the internal Service names, see Internal listener TLS in the README" $internal.existingSecret }}
{{- list (dict "name" "tls-internal" "secret" (dict "secretName" $secret)) | toYaml | nindent .indent }}
{{- end }}
{{- end }}

{{/*
Read-only mount matching orbit.internalTlsVolume.
Usage: {{ include "orbit.internalTlsVolumeMount" (dict "root" . "indent" 12) }}
*/}}
{{- define "orbit.internalTlsVolumeMount" -}}
{{- if .root.Values.tls.internal.enabled }}
{{- list (dict "name" "tls-internal" "mountPath" "/etc/tls-internal" "readOnly" true) | toYaml | nindent .indent }}
{{- end }}
{{- end }}

{{/*
The `tls:` block of a component config, empty when no listener serves TLS.
The server turns gRPC TLS on as soon as the shared pair is set, so only the
webserver (`grpc`) renders it, and only under tls.enabled.
Usage: {{ include "orbit.tlsConfig" (dict "root" . "grpc" true "indent" 4) }}
*/}}
{{- define "orbit.tlsConfig" -}}
{{- $tls := .root.Values.tls }}
{{- $config := dict }}
{{- if and .grpc $tls.enabled }}
{{- $_ := set $config "cert_path" "/etc/tls/tls.crt" }}
{{- $_ := set $config "key_path" "/etc/tls/tls.key" }}
{{- end }}
{{- if $tls.internal.enabled }}
{{- $_ := set $config "internal" (dict "enabled" true "cert_path" "/etc/tls-internal/tls.crt" "key_path" "/etc/tls-internal/tls.key") }}
{{- end }}
{{- with $config }}
{{- dict "tls" . | toYaml | nindent $.indent }}
{{- end }}
{{- end }}

{{/*
The podMetricsEndpoints list of a PodMonitor: the probe server endpoint with
metrics.prometheus.podMonitor.endpointConfig merged over it. Prometheus scrapes
the pod IP, so over TLS a tlsConfig without ca and serverName fails every
target; the render fails instead.
Usage: {{ include "orbit.podMetricsEndpoints" . | nindent 4 }}
*/}}
{{- define "orbit.podMetricsEndpoints" -}}
{{- $endpointConfig := .Values.metrics.prometheus.podMonitor.endpointConfig | default dict }}
{{- if .Values.tls.internal.enabled }}
{{- $tlsConfig := $endpointConfig.tlsConfig | default dict }}
{{- $verified := and $tlsConfig.ca $tlsConfig.serverName }}
{{- if not (or $tlsConfig.insecureSkipVerify $verified) }}
{{- fail "metrics.prometheus.podMonitor.endpointConfig.tlsConfig needs ca and serverName, or insecureSkipVerify: true, when tls.internal.enabled, metrics.prometheus.enabled and metrics.prometheus.podMonitor.enabled are true: Prometheus scrapes the pod IP, so serverName must be a name in the certificate" }}
{{- end }}
{{- end }}
{{- $endpoint := dict "port" "metrics" "path" "/-/metrics" "scheme" (include "orbit.internalScheme" .) }}
{{- list (mergeOverwrite $endpoint (deepCopy $endpointConfig)) | toYaml }}
{{- end }}

{{/*
The podMetricsEndpoints list of the Gateway PodMonitor: orbit.podMetricsEndpoints
with Envoy's /stats/prometheus path. The chart's path wins over endpointConfig.
Usage: {{ include "orbit.gatewayPodMetricsEndpoints" . | nindent 4 }}
*/}}
{{- define "orbit.gatewayPodMetricsEndpoints" -}}
{{- $endpoints := include "orbit.podMetricsEndpoints" . | fromYamlArray }}
{{- range $endpoints }}
{{- $_ := set . "path" "/stats/prometheus" }}
{{- end }}
{{- $endpoints | toYaml }}
{{- end }}

{{/*
Indexer pool resource name: <fullname>-indexer-<pool>.
Usage: {{ include "orbit.indexerPoolName" (dict "root" $ "pool" "default") }}
*/}}
{{- define "orbit.indexerPoolName" -}}
{{- printf "%s-indexer-%s" (include "orbit.fullname" .root) .pool | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{/*
Classify an indexer pool by its modules list. Used for labels and warnings.
- universal: empty/omitted, OR contains all of {code, sdlc, namespace_deletion}
- code:      contains "code" and not "sdlc"
- sdlc:      contains "sdlc" and not "code"
- custom:    anything else
Usage: {{ include "orbit.indexerPoolKind" (list "code") }}
*/}}
{{- define "orbit.indexerPoolKind" -}}
{{- $m := . | default (list) -}}
{{- if not $m -}}universal
{{- else -}}
{{- $hasCode := has "code" $m -}}
{{- $hasSdlc := has "sdlc" $m -}}
{{- $hasNs := has "namespace_deletion" $m -}}
{{- if and $hasCode $hasSdlc $hasNs -}}universal
{{- else if and $hasCode (not $hasSdlc) -}}code
{{- else if and $hasSdlc (not $hasCode) -}}sdlc
{{- else -}}custom
{{- end -}}
{{- end -}}
{{- end }}

{{/*
Whether a pool is enabled. Pool is on iff indexer.enabled AND pool.enabled is not explicitly false.
Sprig's `default` treats `false` as "empty" and returns the default, so we test explicit presence.
A null pool body counts as absent: `pools.<name>: null` is how a chart-shipped pool is
removed, and Helm only drops the key when the chart itself defines it, so values that
null a pool the chart does not ship leave a nil entry behind.
Returns "true" or "" (Helm-falsy) — use with `if`.
Usage: {{ if eq (include "orbit.indexerPoolEnabled" (dict "root" $ "pool" $pool)) "true" }}
*/}}
{{- define "orbit.indexerPoolEnabled" -}}
{{- if and .root.Values.indexer.enabled (kindIs "map" .pool) -}}
{{- if hasKey .pool "enabled" -}}
{{- if .pool.enabled -}}true{{- end -}}
{{- else -}}true{{- end -}}
{{- end -}}
{{- end }}

{{/*
Pool config with indexer top-level defaults merged in. Pool fields override.
Returns YAML; consume with `fromYaml`.
Usage: {{ $merged := include "orbit.indexerPoolMerged" (dict "root" $ "pool" $pool) | fromYaml }}
*/}}
{{- define "orbit.indexerPoolMerged" -}}
{{- $i := .root.Values.indexer -}}
{{- $defaults := dict
    "replicas" $i.replicas
    "logLevel" $i.logLevel
    "image" (deepCopy $i.image)
    "probes" (deepCopy $i.probes)
    "tmpEnabled" $i.tmpEnabled
    "tmpSizeLimit" $i.tmpSizeLimit
    "resources" (deepCopy $i.resources)
    "nodeSelector" (deepCopy $i.nodeSelector)
    "tolerations" (deepCopy $i.tolerations)
    "affinity" (deepCopy $i.affinity)
    "modules" (list)
    "engine" (dict)
    "keda" (deepCopy $i.keda)
-}}
{{- $merged := mustMergeOverwrite $defaults (deepCopy .pool) -}}
{{- toYaml $merged -}}
{{- end }}

{{/*
Effective NATS config for a pool: top-level .nats deep-merged with pool.nats.
Returns YAML; consume with `fromYaml`. Mirrors orbit.indexerPoolEngine.
Usage: {{ $nats := include "orbit.indexerPoolNats" (dict "root" $ "pool" $pool) | fromYaml }}
*/}}
{{- define "orbit.indexerPoolNats" -}}
{{- $base := deepCopy (.root.Values.nats | default dict) -}}
{{- $override := deepCopy (.pool.nats | default dict) -}}
{{- toYaml (mustMergeOverwrite $base $override) -}}
{{- end }}

{{/*
Effective ClickHouse graph config for a pool: top-level .clickhouse.graph deep-merged
with pool.clickhouse.graph. Lets pools tune insert/query settings while inheriting the
shared connection details (host, database, user). Mirrors orbit.indexerPoolNats.
Returns YAML; consume with `fromYaml`.
Usage: {{ $graph := include "orbit.indexerPoolClickhouseGraph" (dict "root" $ "pool" $pool) | fromYaml }}
*/}}
{{- define "orbit.indexerPoolClickhouseGraph" -}}
{{- $base := deepCopy (.root.Values.clickhouse.graph | default dict) -}}
{{- $override := deepCopy ((.pool.clickhouse | default dict).graph | default dict) -}}
{{- toYaml (mustMergeOverwrite $base $override) -}}
{{- end }}

{{/*
Effective pod annotations for a pool: top-level .podAnnotations merged with pool.podAnnotations.
Lets one pool carry annotations the other pools must not have, such as
cluster-autoscaler.kubernetes.io/safe-to-evict. Mirrors orbit.indexerPoolNats.
Returns YAML; consume with `fromYaml`.
Usage: {{ $ann := include "orbit.indexerPoolPodAnnotations" (dict "root" $ "pool" $pool) | fromYaml }}
*/}}
{{- define "orbit.indexerPoolPodAnnotations" -}}
{{- $base := deepCopy (.root.Values.podAnnotations | default dict) -}}
{{- $override := deepCopy (.pool.podAnnotations | default dict) -}}
{{- toYaml (mustMergeOverwrite $base $override) -}}
{{- end }}

{{/*
Effective engine config for a pool: top-level .engine deep-merged with pool.engine,
then `modules` set from pool.modules (if non-empty).
Returns YAML for direct embedding inside a configmap.
Usage: {{ include "orbit.indexerPoolEngine" (dict "root" $ "pool" $pool) }}
*/}}
{{- define "orbit.indexerPoolEngine" -}}
{{- $base := deepCopy (.root.Values.engine | default dict) -}}
{{- $override := deepCopy (.pool.engine | default dict) -}}
{{- $merged := mustMergeOverwrite $base $override -}}
{{- $modules := .pool.modules | default (list) -}}
{{- if $modules -}}
{{- $_ := set $merged "modules" $modules -}}
{{- end -}}
{{- toYaml $merged -}}
{{- end }}

{{/*
Pool labels: component=indexer, plus pool name and pool kind for log/metric slicing.
Usage: {{ include "orbit.indexerPoolLabels" (dict "root" $ "pool" $name "kind" $kind "serviceTag" $tag) }}
*/}}
{{- define "orbit.indexerPoolLabels" -}}
{{- include "orbit.componentLabels" (dict "root" .root "component" "indexer" "serviceTag" .serviceTag) }}
{{ .root.Values.indexer.poolLabelPrefix }}/indexer-pool: {{ .pool | quote }}
{{ .root.Values.indexer.poolLabelPrefix }}/indexer-modules: {{ .kind | quote }}
{{- end }}

{{/*
Pool selector labels: must include the pool name so each Deployment selects only its own pods.
Usage: {{ include "orbit.indexerPoolSelectorLabels" (dict "root" $ "pool" $name) }}
*/}}
{{- define "orbit.indexerPoolSelectorLabels" -}}
{{- include "orbit.componentSelectorLabels" (dict "root" .root "component" "indexer") }}
{{ .root.Values.indexer.poolLabelPrefix }}/indexer-pool: {{ .pool | quote }}
{{- end }}

{{/*
Indexer module coverage across all enabled pools. Used by NOTES.txt for warnings.
Returns JSON with three keys:
  covered: dict of bool per module (code, sdlc, namespace_deletion)
  kinds:   dict of bool per pool kind (universal, code, sdlc, custom)
  count:   number of enabled pools
Usage: {{ $cov := include "orbit.indexerCoverage" . | fromJson }}
*/}}
{{- define "orbit.indexerCoverage" -}}
{{- $covered := dict "code" false "sdlc" false "namespace_deletion" false -}}
{{- $kinds := dict "universal" false "code" false "sdlc" false "custom" false -}}
{{- $state := dict "count" 0 -}}
{{- $allModules := list "code" "sdlc" "namespace_deletion" -}}
{{- if .Values.indexer.enabled -}}
{{- range $name, $pool := .Values.indexer.pools -}}
  {{- if eq (include "orbit.indexerPoolEnabled" (dict "root" $ "pool" $pool)) "true" -}}
    {{- $_ := set $state "count" (add (get $state "count") 1) -}}
    {{- $modules := $pool.modules | default (list) -}}
    {{- $effective := ternary $allModules $modules (empty $modules) -}}
    {{- range $effective -}}
      {{- if hasKey $covered . -}}{{- $_ := set $covered . true -}}{{- end -}}
    {{- end -}}
    {{- $kind := include "orbit.indexerPoolKind" $modules -}}
    {{- $_ := set $kinds $kind true -}}
  {{- end -}}
{{- end -}}
{{- end -}}
{{- dict "covered" $covered "kinds" $kinds "count" (get $state "count") | toJson -}}
{{- end }}

{{/*
PDB spec body. Emits exactly one of minAvailable/maxUnavailable.
minAvailable wins when both are set on the same dict.
Usage: {{ include "orbit.pdbSpec" $pdb | nindent 2 }}
*/}}
{{- define "orbit.pdbSpec" -}}
{{- if .minAvailable -}}
minAvailable: {{ .minAvailable }}
{{- else if .maxUnavailable -}}
maxUnavailable: {{ .maxUnavailable }}
{{- end -}}
{{- end }}

{{/*
Default health-check targets when healthCheck.targets is not user-overridden.
Emits one entry per enabled indexer pool, plus the dispatcher when enabled.
Used by health-check templates so adding a pool auto-enrolls it for liveness probing.
Usage: {{ include "orbit.healthCheckDefaultDeployments" . }}
*/}}
{{- define "orbit.healthCheckDefaultDeployments" -}}
{{- $names := list -}}
{{- if .Values.indexer.enabled -}}
{{- range $name, $pool := .Values.indexer.pools -}}
{{- if eq (include "orbit.indexerPoolEnabled" (dict "root" $ "pool" $pool)) "true" -}}
{{- $names = append $names (include "orbit.indexerPoolName" (dict "root" $ "pool" $name)) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if .Values.dispatcher.enabled -}}
{{- $names = append $names (printf "%s-dispatcher" (include "orbit.fullname" .)) -}}
{{- end -}}
{{- toYaml $names -}}
{{- end }}

{{/*
The version in an image tag, without a leading "v" or a digest suffix. Empty for
tags outside semver, such as branch builds and "latest".
Usage: {{ include "orbit.imageTagVersion" .Values.image.tag }}
*/}}
{{- define "orbit.imageTagVersion" -}}
{{- /* semver.org's pattern. A looser one lets "0.125.0-" through, and semverCompare then aborts the render. */ -}}
{{- $semver := "^(0|[1-9][0-9]*)[.](0|[1-9][0-9]*)[.](0|[1-9][0-9]*)(-(0|[1-9][0-9]*|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*)([.](0|[1-9][0-9]*|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*))*)?([+][0-9a-zA-Z-]+([.][0-9a-zA-Z-]+)*)?$" -}}
{{- $version := . | toString | trimPrefix "v" | splitList "@" | first -}}
{{- if regexMatch $semver $version }}{{ $version }}{{ end -}}
{{- end }}

{{/*
Fail when an image tag that an enabled component uses is older than the minimum
Orbit version declared in Chart.yaml annotations. Tags outside semver, such as
branch builds and "latest", are skipped, so development installs keep working.
A digest suffix is stripped and the version part is still compared.

Usage: {{ include "orbit.checkAppVersion" . }}
*/}}
{{- define "orbit.checkAppVersion" -}}
{{- $constraint := index (.Chart.Annotations | default dict) "orbit.gitlab.com/minAppVersion" | default "" -}}
{{- if and $constraint .Values.versionCheck.enabled -}}
{{- $tags := dict "image.tag" (.Values.image.tag | default "") -}}
{{- range $service := list "webserver" "indexer" "dispatcher" "healthCheck" -}}
{{- $config := index $.Values $service | default dict -}}
{{- $tag := dig "image" "tag" "" $config -}}
{{- if and $tag (dig "enabled" false $config) -}}
{{- $_ := set $tags (printf "%s.image.tag" $service) $tag -}}
{{- end -}}
{{- end -}}
{{- range $pool, $config := .Values.indexer.pools -}}
{{- $tag := dig "image" "tag" "" ($config | default dict) -}}
{{- if and $tag (eq (include "orbit.indexerPoolEnabled" (dict "root" $ "pool" $config)) "true") -}}
{{- $_ := set $tags (printf "indexer.pools.%s.image.tag" $pool) $tag -}}
{{- end -}}
{{- end -}}
{{- range $key, $tag := $tags -}}
{{- $version := include "orbit.imageTagVersion" $tag -}}
{{- if and $version (not (semverCompare $constraint $version)) -}}
{{- fail (printf "%s is %q: chart %s needs Orbit %s. Upgrade the image, or install a chart version that supports this tag." $key $tag $.Chart.Version $constraint) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Fail when the local collector is on for a self-managed deployment but Orbit could
not send to its URL. Orbit reads the key on self_managed only, so on any other
deployment type the key is not rendered and nothing is checked. The tracker
needs a scheme: a URL that is blank after trimming, or has no http:// or
https:// prefix, fails here instead of at runtime.
*/}}
{{- define "orbit.checkLocalCollector" -}}
{{- if and .Values.analytics.local_collector.enabled (eq .Values.analytics.deployment.type "self_managed") -}}
{{- $url := .Values.analytics.local_collector.url | default "" | trim -}}
{{- if not (or (hasPrefix "http://" $url) (hasPrefix "https://" $url)) -}}
{{- fail (printf "analytics.local_collector.url must start with http:// or https://; got %q" (.Values.analytics.local_collector.url | default "")) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Fail an upgrade from chart 3.x before Helm changes anything when it would
- change the selector of a Deployment that keeps its name: Kubernetes rejects
  it, and Helm would leave a half-upgraded release;
- rename a chart 3.x Deployment of this release, unless upgrade.allowRename.
  A Deployment counts as renamed when its component or indexer pool is still
  rendered under another name; turning one off deletes it on purpose.
`lookup` returns nothing without a cluster (helm template, Argo CD), so the
check then passes.
Usage: {{ include "orbit.checkUpgrade" . }}
*/}}
{{- define "orbit.checkUpgrade" -}}
{{- $fullname := include "orbit.fullname" . -}}
{{- $expected := dict -}}
{{- $rendered := dict -}}
{{- $components := dict "webserver" .Values.webserver "dispatcher" .Values.dispatcher "health-check" .Values.healthCheck -}}
{{- range $component, $values := $components -}}
{{- if $values.enabled -}}
{{- $_ := set $expected (printf "%s-%s" $fullname $component) (include "orbit.componentSelectorLabels" (dict "root" $ "component" $component) | fromYaml) -}}
{{- $_ := set $rendered $component true -}}
{{- end -}}
{{- end -}}
{{- range $pool, $config := .Values.indexer.pools -}}
{{- if eq (include "orbit.indexerPoolEnabled" (dict "root" $ "pool" $config)) "true" -}}
{{- $_ := set $expected (include "orbit.indexerPoolName" (dict "root" $ "pool" $pool)) (include "orbit.indexerPoolSelectorLabels" (dict "root" $ "pool" $pool) | fromYaml) -}}
{{- $_ := set $rendered (printf "indexer/%s" $pool) true -}}
{{- end -}}
{{- end -}}
{{- $changed := list -}}
{{- range $name, $selector := $expected -}}
{{- $live := lookup "apps/v1" "Deployment" $.Release.Namespace $name -}}
{{- $liveSelector := dig "spec" "selector" "matchLabels" dict ($live | default dict) -}}
{{- if and $live (ne (toJson $liveSelector) (toJson $selector)) -}}
{{- $changed = append $changed (printf "Deployment %s has selector %s and this release renders %s" $name (toJson $liveSelector) (toJson $selector)) -}}
{{- end -}}
{{- end -}}
{{- if $changed -}}
{{- fail (printf "%s. Kubernetes cannot change a selector in place. To keep the chart 3.x Deployments, set nameOverride: gkg and indexer.poolLabelPrefix: gkg.gitlab.com. To move to new names, set fullnameOverride. See Upgrading to 4.0 in the README." (join "; " $changed)) -}}
{{- end -}}
{{- if not .Values.upgrade.allowRename -}}
{{- $dropped := list -}}
{{- range (lookup "apps/v1" "Deployment" .Release.Namespace "").items | default list -}}
{{- $chart := dig "metadata" "labels" "helm.sh/chart" "" . -}}
{{- $release := dig "metadata" "annotations" "meta.helm.sh/release-name" "" . -}}
{{- $component := dig "metadata" "labels" "app.kubernetes.io/component" "" . -}}
{{- if eq $component "indexer" -}}
{{- $component = printf "indexer/%s" (dig "metadata" "labels" "gkg.gitlab.com/indexer-pool" "" .) -}}
{{- end -}}
{{- if and (eq $release $.Release.Name) (hasPrefix "gkg-" $chart) (hasKey $rendered $component) (not (hasKey $expected .metadata.name)) -}}
{{- $dropped = append $dropped .metadata.name -}}
{{- end -}}
{{- end -}}
{{- if $dropped -}}
{{- fail (printf "This upgrade deletes the chart 3.x Deployments %s and renders %s instead. Clients that use the old names, such as GitLab Rails, lose Orbit. To keep the 3.x names, set nameOverride: gkg and indexer.poolLabelPrefix: gkg.gitlab.com. To move to the new names, update the clients and set upgrade.allowRename: true. See Upgrading to 4.0 in the README." (join ", " (sortAlpha $dropped)) (join ", " (keys $expected | sortAlpha))) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
"true" when the Orbit Gateway renders, empty otherwise. The Gateway forwards to
the web servers, so it needs them.
Usage: {{ if include "orbit.gatewayEnabled" . }}
*/}}
{{- define "orbit.gatewayEnabled" -}}
{{- if .Values.gateway.enabled -}}
{{- if not .Values.webserver.enabled -}}
{{- fail "gateway.enabled needs webserver.enabled: the Orbit Gateway forwards to the web servers" -}}
{{- end -}}
true
{{- end -}}
{{- end }}

{{/*
"true" when the <fullname>-webserver Service selects the Gateway pods instead of
the web server pods (gateway.enabled and gateway.cutover). The Service keeps its
name, type, annotations and port, so the load balancer GKE created for it, and a
Private Service Connect attachment on that load balancer, stay as they are.
Usage: {{ if include "orbit.gatewayServesWebserverService" . }}
*/}}
{{- define "orbit.gatewayServesWebserverService" -}}
{{- if and (include "orbit.gatewayEnabled" .) .Values.gateway.cutover -}}
true
{{- end -}}
{{- end }}

{{/*
"true" when a Gateway forwards to this release's web servers: this release's own
Gateway, or another release's through webserver.service.headless.
Usage: {{ if include "orbit.webserverBehindGateway" . }}
*/}}
{{- define "orbit.webserverBehindGateway" -}}
{{- if or (include "orbit.gatewayEnabled" .) (and .Values.webserver.enabled .Values.webserver.service.headless) -}}
true
{{- end -}}
{{- end }}

{{/*
"true" when every request reaches the web servers through a Gateway: this
release's Gateway after cutover, or another release's Gateway when this release
has none. In that second case the chart can't see who dials the release's own
<fullname>-webserver Service, so it assumes nothing does.
Usage: {{ if include "orbit.webserverOnlyBehindGateway" . }}
*/}}
{{- define "orbit.webserverOnlyBehindGateway" -}}
{{- if include "orbit.gatewayServesWebserverService" . -}}
true
{{- else if and (not (include "orbit.gatewayEnabled" .)) (include "orbit.webserverBehindGateway" .) -}}
true
{{- end -}}
{{- end }}

{{/*
Name of the headless Service the Gateway resolves to find the web server pods.
Usage: {{ include "orbit.webserverHeadlessServiceName" . }}
*/}}
{{- define "orbit.webserverHeadlessServiceName" -}}
{{- printf "%s-webserver-headless" (include "orbit.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{/*
The web server `grpc:` config overlay while a Gateway forwards to it, or nothing.
- max_header_list_size_bytes: 16 KiB above gateway.maxRequestHeadersKb, so the
  Gateway is always the limit that rejects an oversized request, and the web
  server never resets a stream the Gateway accepted. Set as soon as the Gateway
  is on, not at cutover, so switching gateway.cutover changes only the Service
  selector and does not restart the web servers.
- max_connection_age_secs: null, once only the Gateway reaches the web servers
  and when gateway.disableWebserverMaxConnectionAge is true. Behind the Gateway, closing
  connections at an age rebalances nothing and can end running queries. This
  one does restart the web servers.
  TODO(knowledge-graph#1524): needs the Orbit release that makes
  grpc.max_connection_age_secs optional, where an explicit null turns it off.
  Older releases require the key and reject null. Once the chart's minimum
  Orbit version includes #1524, drop the opt-in value and always render it.
Usage: {{- include "orbit.webserverGrpcConfig" (dict "root" . "indent" 4) }}
*/}}
{{- define "orbit.webserverGrpcConfig" -}}
{{- if include "orbit.webserverBehindGateway" .root }}
{{- $headerBytes := mul (add (int .root.Values.gateway.maxRequestHeadersKb) 16) 1024 }}
{{- "grpc:" | nindent .indent }}
{{- printf "  max_header_list_size_bytes: %d" $headerBytes | nindent .indent }}
{{- if and (include "orbit.webserverOnlyBehindGateway" .root) .root.Values.gateway.disableWebserverMaxConnectionAge }}
{{- /* A literal null: Helm drops null-valued keys from values, and Orbit keeps
its 300 s default when the key is missing. The grace setting can stay. */}}
{{- "  max_connection_age_secs: null" | nindent .indent }}
{{- end }}
{{- end }}
{{- end }}
