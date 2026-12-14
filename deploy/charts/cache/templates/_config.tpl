{{- define "cache.configuration" -}}
redis.conf: |
  bind 0.0.0.0
  port 0
  tls-port 6379
  tls-protocols "TLSv1.3"
  tls-auth-clients yes
  tls-cert-file /run/server-tls/tls.crt
  tls-key-file /run/server-tls/tls.key
  tls-ca-cert-file /run/server-tls/ca.crt
  tls-expected-peer-name redis
  maxmemory {{ .Values.server.maxMemoryBytes | int64 }}
  maxmemory-policy allkeys-lru
  maxmemory-clients 5%
  client-output-buffer-limit replica 256mb 64mb 60
  repl-backlog-size {{ .Values.server.backlogBytes | int64 }}
  repl-diskless-sync yes
  repl-diskless-sync-delay 0
  io-threads {{ .Values.server.ioThreads }}
  save ""
  appendonly no
  dir /data
  aclfile /run/local/users.acl
  {{- if eq .Values.mode "cluster" }}
  cluster-enabled yes
  tls-cluster yes
  tls-replication yes
  cluster-config-file /data/nodes.conf
  cluster-node-timeout 5000
  cluster-allow-replica-migration no
  cluster-preferred-endpoint-type hostname
  masteruser replicator
  {{- end }}
start.sh: |
  #!/bin/sh
  set -eu
  umask 077
  # Password files contain generated URL-safe tokens, never Redis directives.
  for name in discovery operator replicator exporter health; do
    password=$(cat "/run/credentials/${name}-password")
    case "$password" in ''|*[!A-Za-z0-9_-]*) exit 1 ;; esac
    [ "${#password}" -ge 32 ] && [ "${#password}" -le 256 ] || exit 1
  done
  hash() { value=$(cat "/run/credentials/$1-password"); printf '%s' "$value" | sha256sum | cut -d ' ' -f 1; }
  {
    printf 'user default off\n'
    printf 'user discovery on #%s ~candidates:* +getrange +set +ping +hello +cluster|slots\n' "$(hash discovery)"
    printf 'user operator on #%s +ping +hello +info +dbsize +cluster|myid +cluster|nodes +cluster|info +cluster|meet +cluster|addslotsrange +cluster|replicate +cluster|failover\n' "$(hash operator)"
    printf 'user replicator on #%s +psync +replconf +ping\n' "$(hash replicator)"
    printf 'user health on #%s +ping +info +cluster|info\n' "$(hash health)"
    printf 'user exporter on #%s +ping +hello +info +client|setname +latency|latest +latency|histogram +cluster|info +cluster|slots +cluster|nodes +memory|stats\n' "$(hash exporter)"
  } > /run/local/users.acl
  cat /etc/redis-config/redis.conf > /run/local/redis.conf
  {{- if eq .Values.mode "cluster" }}
  printf 'masterauth %s\n' "$(cat /run/credentials/replicator-password)" >> /run/local/redis.conf
  exec redis-server /run/local/redis.conf \
    --cluster-announce-hostname "${POD_NAME}.redis-headless.{{ .Release.Namespace }}.svc.cluster.local" \
    --cluster-announce-ip "$POD_IP" --cluster-announce-tls-port 6379 --cluster-announce-bus-port 16379
  {{- else }}
  exec redis-server /run/local/redis.conf
  {{- end }}
health.sh: |
  #!/bin/sh
  set -eu
  REDISCLI_AUTH=$(cat /run/credentials/health-password)
  export REDISCLI_AUTH
  run() {
    redis-cli --raw --tls --cacert /run/server-tls/ca.crt \
      --cert /run/server-tls/tls.crt --key /run/server-tls/tls.key \
      --user health -h localhost -p 6379 "$@"
  }
  [ "$(run ping)" = PONG ]
  {{- if eq .Values.mode "cluster" }}
  if [ "${1:-}" = ready ]; then
    info=$(run cluster info | tr -d '\r')
    if printf '%s\n' "$info" | grep -Fxq 'cluster_known_nodes:1' &&
       printf '%s\n' "$info" | grep -Fxq 'cluster_slots_assigned:0'; then
      exit 0
    fi
    printf '%s\n' "$info" | grep -Fxq 'cluster_state:ok'
    printf '%s\n' "$info" | grep -Fxq 'cluster_slots_ok:16384'
    replication=$(run info replication | tr -d '\r')
    if printf '%s\n' "$replication" | grep -Fxq 'role:slave'; then
      printf '%s\n' "$replication" | grep -Fxq 'master_link_status:up'
    fi
  fi
  {{- end }}
{{- end -}}
