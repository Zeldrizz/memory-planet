{{- define "cache.plan" -}}
{{- $zones := list -}}
{{- range $zone := .Values.zones -}}
  {{- $nodes := list -}}
  {{- range $i := until (int $.Values.shards) -}}
    {{- $address := printf "redis-%s-%d.redis-headless.%s.svc.cluster.local:6379" $zone $i $.Release.Namespace -}}
    {{- $nodes = append $nodes (dict "address" $address "peer_address" $address) -}}
  {{- end -}}
  {{- $zones = append $zones (dict "name" $zone "nodes" $nodes) -}}
{{- end -}}
{{- dict "version" 1 "zones" $zones | toJson -}}
{{- end -}}

{{- define "cache.security" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end -}}

{{- define "cache.podSecurity" -}}
runAsNonRoot: true
runAsUser: 10001
runAsGroup: 10001
fsGroup: 10001
seccompProfile:
  type: RuntimeDefault
{{- end -}}
