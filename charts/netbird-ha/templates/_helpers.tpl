{{- define "netbird-ha.labels" -}}
app.kubernetes.io/name: netbird-ha
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "netbird-ha.selector" -}}
app.kubernetes.io/name: netbird-ha
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "netbird-ha.image" -}}
{{- $repository := .image.repository -}}
{{- if not (contains "/" $repository) -}}
{{- $repository = printf "%s/%s" .root.Values.imageRegistry $repository -}}
{{- end -}}
{{- if .image.digest -}}
{{- if not (regexMatch "^sha256:[a-f0-9]{64}$" .image.digest) -}}{{ fail "image digest must be a SHA-256 digest" }}{{- end -}}
{{- printf "%s@%s" $repository .image.digest -}}
{{- else -}}
{{- printf "%s:%s" $repository (default .root.Chart.AppVersion .image.tag) -}}
{{- end -}}
{{- end -}}

{{- define "netbird-ha.secretEnv" -}}
- name: {{ .env }}
  valueFrom:
    secretKeyRef:
      name: {{ required "Set secrets.existingSecret" .root.Values.secrets.existingSecret | quote }}
      key: {{ required (printf "Set secrets.keys.%s" .key) (index .root.Values.secrets.keys .key) | quote }}
{{- end -}}

{{- define "netbird-ha.podSecurity" -}}
runAsNonRoot: true
runAsUser: 65532
runAsGroup: 65532
fsGroup: 65532
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "netbird-ha.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: ["ALL"]
{{- end -}}

{{- define "netbird-ha.host" -}}
{{- $url := urlParse . -}}
{{- $url.hostname -}}
{{- end -}}

{{- define "netbird-ha.name" -}}
{{- if gt (len .Release.Name) 48 -}}
{{- printf "%s-%s" (.Release.Name | trunc 39 | trimSuffix "-") (.Release.Name | sha256sum | trunc 8) -}}
{{- else -}}
{{- .Release.Name -}}
{{- end -}}
{{- end -}}

{{- define "netbird-ha.spread" -}}
{{- $policy := .Values.topologySpreadPolicy -}}
{{- if not (has $policy (list "ScheduleAnyway" "DoNotSchedule")) -}}
{{- fail "topologySpreadPolicy must be ScheduleAnyway or DoNotSchedule" -}}
{{- end -}}
maxSkew: 1
topologyKey: kubernetes.io/hostname
whenUnsatisfiable: {{ $policy }}
{{- if eq $policy "DoNotSchedule" }}
minDomains: 2
nodeTaintsPolicy: Honor
{{- end }}
{{- end -}}

{{- define "netbird-ha.redis.validatePassword" -}}
export LC_ALL=C
case "$REDISCLI_AUTH" in
  *[!A-Za-z0-9._~-]*)
    echo "Redis password must contain only URL-unreserved characters" >&2
    exit 1
    ;;
esac
if [ "${#REDISCLI_AUTH}" -lt 32 ]; then
  echo "Redis password must be at least 32 characters long" >&2
  exit 1
fi
{{- end -}}

{{- define "netbird-ha.metricsPort" -}}
{{- $metrics := .Values.metrics | default dict -}}
{{- $port := int (default 9090 $metrics.port) -}}
{{- if or (lt $port 1) (gt $port 65535) -}}
{{- fail "metrics.port must be between 1 and 65535" -}}
{{- end -}}
{{- $port -}}
{{- end -}}

{{- define "netbird-ha.podAnnotations" -}}
{{- $annotations := dict -}}
{{- $metrics := .root.Values.metrics | default dict -}}
{{- $metricsEnabled := true -}}
{{- if hasKey $metrics "enabled" -}}
{{- $metricsEnabled = $metrics.enabled -}}
{{- end -}}
{{- if and .includeMetrics $metricsEnabled -}}
{{- $_ := set $annotations "prometheus.io/scrape" "true" -}}
{{- $_ := set $annotations "prometheus.io/port" (include "netbird-ha.metricsPort" .root) -}}
{{- $_ := set $annotations "prometheus.io/path" "/metrics" -}}
{{- end -}}
{{- if .user -}}
{{- $annotations = mergeOverwrite $annotations (deepCopy .user) -}}
{{- end -}}
{{- if .extra -}}
{{- $annotations = mergeOverwrite $annotations (deepCopy .extra) -}}
{{- end -}}
{{- if $annotations -}}
{{- toYaml $annotations -}}
{{- end -}}
{{- end -}}
