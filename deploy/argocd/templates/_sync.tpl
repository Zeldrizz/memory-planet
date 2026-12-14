{{- define "memoryplanet.sync" }}
  syncPolicy:
    {{- if .automated }}
    automated:
      prune: true
      selfHeal: true
      allowEmpty: false
    {{- end }}
    syncOptions:
      - FailOnSharedResource=true
      - PruneLast=true
      {{- if .preserveReplicas }}
      - RespectIgnoreDifferences=true
      {{- end }}
    retry:
      limit: 5
      backoff:
        duration: 10s
        factor: 2
        maxDuration: 2m
{{- end }}
