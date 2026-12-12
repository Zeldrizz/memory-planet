{{- define "memoryplanet.name" -}}
{{- required "service.name is required" .Values.name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- define "memoryplanet.labels" -}}
app.kubernetes.io/name: {{ include "memoryplanet.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- if regexMatch "^[A-Za-z0-9]([A-Za-z0-9._-]{0,61}[A-Za-z0-9])?$" .Values.image.tag }}
app.kubernetes.io/version: {{ .Values.image.tag | quote }}
{{- end }}
{{- end -}}
