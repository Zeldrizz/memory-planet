{{- define "memoryplanet.bootstrap.container" -}}
{{- $ := .root -}}
name: {{ .name }}
image: {{ .image | quote }}
imagePullPolicy: IfNotPresent
args: {{ toJson .args }}
env:
  - name: MP_RECOVERY_EPOCH
    value: {{ $.Values.recoveryEpoch | quote }}
  - name: MP_SHARD_CATALOG_FILE
    value: /run/migration/catalog.json
  - name: MP_MIGRATION_SHARD_CATALOG_FILE
    value: /run/migration/catalog.json
  {{- if eq .name "replication-target" }}
  - name: MP_REPLICATION_TARGET_FILE
    value: /run/replication/target.json
  {{- end }}
  - name: GOMAXPROCS
    value: "1"
resources:
  {{- toYaml $.Values.resources | nindent 2 }}
securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities:
    drop: [ALL]
volumeMounts:
  - name: migration
    mountPath: /run/migration
    readOnly: true
  - name: database-ca
    mountPath: /run/database-ca
    readOnly: true
  {{- if eq .name "replication-target" }}
  - name: replication-target
    mountPath: /run/replication
    readOnly: true
  {{- end }}
  - name: work
    mountPath: /tmp
{{- end -}}

{{/* В составе приложения миграции используют образы того же выпуска. */}}
{{- define "memoryplanet.bootstrap.image" -}}
{{- if eq .root.Values.phase "release" -}}
{{- printf "%s/memory-planet-%s:%s" (required "registry" .root.Values.registry) .owner (required "releaseTag" .root.Values.releaseTag) -}}
{{- else -}}
{{- .fallback -}}
{{- end -}}
{{- end -}}
