{{/*
Expand the name of the chart.
*/}}
{{- define "snowplow.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "snowplow.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "snowplow.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "snowplow.labels" -}}
helm.sh/chart: {{ include "snowplow.chart" . }}
{{ include "snowplow.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "snowplow.selectorLabels" -}}
app.kubernetes.io/name: {{ include "snowplow.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "snowplow.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "snowplow.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
#1334 — "true" when the install opted in to the public identity, else "false".
The ONE reading of publicIdentity.enabled: the ConfigMap's PUBLIC_IDENTITY_ENABLED
and the ClusterRole's impersonate grant both use it, so they cannot disagree.
Only a boolean true opts in.

The public identity requires the cache: snowplow probes the impersonation it
needs only with the cache on, so with env.CACHE_ENABLED anything but what the
binary reads as on ("true", "1", "yes") every token-less request would be 503.
The render refuses that combination instead of shipping a silent 503 mode.
*/}}
{{- define "snowplow.publicIdentityEnabled" -}}
{{- $p := .Values.publicIdentity | default dict -}}
{{- if eq (get $p "enabled" | toString) "true" -}}
{{- $env := .Values.env | default dict -}}
{{- if not (has (get $env "CACHE_ENABLED" | toString) (list "true" "1" "yes")) -}}
{{- fail "publicIdentity.enabled=true requires the cache: set env.CACHE_ENABLED to \"true\" (the public identity is served only by impersonation, which snowplow enables only with the cache on; #1334)" -}}
{{- end -}}
true
{{- else -}}false{{- end -}}
{{- end -}}

{{/*
The value of CORS_ALLOWED_ORIGINS: cors.allowedOrigins joined with commas, "*" when the
list is empty. An entry that isn't written as a browser sends it would never match, so the
render refuses it, by the same rules as snowplow at its start (cors_origins.go).
go/snowplow/testdata/allowed-origins.json holds both to one list.
*/}}
{{- define "snowplow.corsAllowedOrigins" -}}
{{- $origins := (.Values.cors | default dict).allowedOrigins | default (list "*") -}}
{{- range $o := $origins -}}
{{- if eq $o "*" -}}
{{- if gt (len $origins) 1 -}}
{{- fail "cors.allowedOrigins: entry \"*\" means every origin, so it has to be the only one" -}}
{{- end -}}
{{- else -}}
{{- $ok := regexMatch `^https?://([a-z0-9_-]+(\.[a-z0-9_-]+)*\.?|\[[0-9a-f:]+\])(:[1-9][0-9]{0,4})?$` $o -}}
{{- if $ok -}}
{{- $port := regexFind `:[0-9]+$` $o | trimPrefix ":" -}}
{{- $host := $o | trimSuffix (printf ":%s" $port) | trimPrefix "http://" | trimPrefix "https://" -}}
{{- if or (gt (int $port) 65535) (and (hasPrefix "https:" $o) (eq $port "443")) (and (hasPrefix "http:" $o) (eq $port "80")) -}}
{{- $ok = false -}}
{{- else if hasPrefix "[" $host -}}
{{- $ok = eq (include "snowplow.isBrowserIPv6" ($host | trimPrefix "[" | trimSuffix "]")) "true" -}}
{{- else if regexMatch `(^|\.)([0-9]+|0x[0-9a-f]*)\.?$` $host -}}
{{- /* a browser reads a host that ends in a number as an IPv4 address */ -}}
{{- $ok = regexMatch `^((25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])\.){4}$` (printf "%s." $host) -}}
{{- end -}}
{{- end -}}
{{- if not $ok -}}
{{- fail (printf "cors.allowedOrigins: entry %q is not an origin as a browser sends it: http:// or https://, a host in lower case, a port only if it isn't 443 for https or 80 for http, and nothing after that, no / either" $o) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- join "," $origins -}}
{{- end -}}

{{/*
"true" when the string is an IPv6 address as a browser writes it: no leading zeros, and ::
for the longest run of two or more zero groups, the first of them when two are as long.
*/}}
{{- define "snowplow.isBrowserIPv6" -}}
{{- $group := `(0|[1-9a-f][0-9a-f]{0,3})` -}}
{{- $ok := false -}}
{{- if not (contains "::" .) -}}
{{- $ok = and (regexMatch (printf `^(%s:){7}%s$` $group $group) .) (not (regexMatch `(^|:)0:0(:|$)` .)) -}}
{{- else if regexMatch (printf `^(%s(:%s)*)?::(%s(:%s)*)?$` $group $group $group $group) . -}}
{{- $gap := sub 8 (len (regexFindAll `[0-9a-f]+` . -1)) | int -}}
{{- if and (ge $gap 2) (not (regexMatch `(^|:)0::|::0(:|$)` .)) -}}
{{- $longerBefore := regexMatch (printf `(^|:)0(:0){%d}:.*::` (sub $gap 1)) . -}}
{{- $longerAfter := regexMatch (printf `::.*(:0){%d}(:|$)` (add $gap 1)) . -}}
{{- $ok = not (or $longerBefore $longerAfter) -}}
{{- end -}}
{{- end -}}
{{- $ok -}}
{{- end -}}

{{/*
Image reference honoring an optional global.imageRegistry override (host-only; repository paths
preserved). Canonical helper — identical across all Krateo charts.
*/}}
{{- define "krateo.image" -}}
{{- $g := .global | default dict -}}
{{- $registry := $g.imageRegistry | default .img.registry -}}
{{- $tag := .img.tag | default .defaultTag -}}
{{- if $registry -}}
{{- printf "%s/%s:%s" $registry .img.repository $tag -}}
{{- else -}}
{{- printf "%s:%s" .img.repository $tag -}}
{{- end -}}
{{- end -}}

{{/*
"true" when the values ask for more than one copy, else "false": the autoscaler's minimum with autoscaling on,
replicaCount without it. The PodDisruptionBudget and the preference for different machines and zones both use it.
*/}}
{{- define "snowplow.severalCopies" -}}
{{- $copies := .Values.replicaCount -}}
{{- if .Values.autoscaling.enabled -}}
{{- $copies = .Values.autoscaling.minReplicas -}}
{{- end -}}
{{- gt (int $copies) 1 -}}
{{- end }}
