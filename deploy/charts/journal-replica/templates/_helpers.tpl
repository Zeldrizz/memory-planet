{{- define "journal.labels" -}}
app.kubernetes.io/name: privacy-journal-replica
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/part-of: memoryplanet
memoryplanet.io/region: {{ .Values.region }}
{{- end }}
{{- define "journal.selector" -}}
app.kubernetes.io/name: privacy-journal-replica
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}
