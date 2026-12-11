{{- define "memoryplanet.name" -}}
{{- required "service.name is required" .Values.name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- define "memoryplanet.labels" -}}
app.kubernetes.io/name: {{ include "memoryplanet.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end -}}
