{{/*
Expand the name of the chart
*/}}
{{- define "kafka-custom.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{/*
Create a default fullname
*/}}
{{- define "kafka-custom.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- printf "%s" $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "kafka-custom.labels" -}}
app.kubernetes.io/name: {{ include "kafka-custom.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "kafka-custom.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kafka-custom.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}
