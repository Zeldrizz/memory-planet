locals {
  journal_chart = "${path.module}/../../deploy/charts/journal-replica"
  journal_revision = sha256(join("", [
    for path in sort(tolist(fileset(local.journal_chart, "**"))) : filesha256("${local.journal_chart}/${path}")
  ]))
  journal_values = {
    image              = { repository = local.image_repositories["privacy-journal"], tag = var.image_tag }
    imagePullSecrets   = local.image_pull_secrets
    deploymentRevision = "${var.bootstrap_revision}-${local.journal_revision}"
  }
}

resource "helm_release" "regional_foundation" {
  provider  = helm.regional
  name      = "memoryplanet-foundation"
  chart     = "${path.module}/../../deploy/charts/foundation"
  namespace = "kube-system"
  wait      = true
  timeout   = 300
  values = concat(
    [
      file("${path.module}/../../deploy/charts/foundation/values-regional-${var.environment}.yaml"),
      yamlencode({ privateS3DNS = var.regional_private_s3_dns })
    ],
    var.enable_regional_sql_restore ? [yamlencode({
      namespaces = {
        database-system       = { security = "baseline", injection = false }
        memoryplanet-recovery = { security = "restricted", injection = false }
      }
    })] : []
  )
}

resource "helm_release" "regional_monitoring" {
  provider         = helm.regional
  name             = "monitoring"
  repository       = "https://prometheus-community.github.io/helm-charts"
  chart            = "kube-prometheus-stack"
  version          = "94.5.0"
  namespace        = "monitoring"
  create_namespace = false
  wait             = true
  wait_for_jobs    = true
  timeout          = 900
  values           = [file("${path.module}/regional-monitoring-values-${var.environment}.yaml")]
  depends_on       = [helm_release.regional_foundation]
}

resource "helm_release" "journal" {
  count            = var.deploy_workloads && var.environment == "dev" ? 1 : 0
  name             = "privacy-journal-replica"
  chart            = local.journal_chart
  namespace        = "memoryplanet-journal"
  create_namespace = false
  wait             = true
  timeout          = 3600
  values = [
    file("${local.journal_chart}/values-${var.environment}.yaml"),
    yamlencode(merge(local.journal_values, { region = "ru-6", zone = "ru-6b", loadBalancerIP = var.journal_ingress_ip }))
  ]
  lifecycle {
    prevent_destroy = true
    precondition {
      condition     = var.journal_ingress_ip != "" && var.journal_ingress_ip != var.regional_journal_ingress_ip
      error_message = "Журналу ru-6 нужен отдельный IPv4 из облачного state."
    }
  }
  depends_on = [helm_release.foundation, helm_release.monitoring]
}

resource "helm_release" "regional_journal" {
  provider         = helm.regional
  count            = var.deploy_workloads ? 1 : 0
  name             = "privacy-journal-replica"
  chart            = local.journal_chart
  namespace        = "memoryplanet-journal"
  create_namespace = false
  wait             = true
  timeout          = 3600
  values = [
    file("${local.journal_chart}/values-${var.environment}.yaml"),
    yamlencode(merge(local.journal_values, { region = "ru-1", zone = "ru-1a", loadBalancerIP = var.regional_journal_ingress_ip }))
  ]
  lifecycle {
    prevent_destroy = true
    precondition {
      condition     = var.regional_journal_ingress_ip != "" && var.regional_journal_ingress_ip != var.journal_ingress_ip
      error_message = "Журналу ru-1 нужен отдельный IPv4 из облачного state."
    }
  }
  depends_on = [helm_release.regional_foundation, helm_release.regional_monitoring]
}

resource "helm_release" "regional_postgresql_operator" {
  count            = var.enable_regional_sql_restore ? 1 : 0
  provider         = helm.regional
  name             = "cloudnative-pg"
  repository       = "https://cloudnative-pg.github.io/charts"
  chart            = "cloudnative-pg"
  version          = helm_release.postgresql_operator.version
  namespace        = "database-system"
  create_namespace = false
  wait             = true
  timeout          = 600
  values = [
    file("${path.module}/postgresql-values-prod.yaml"),
    yamlencode({ nodeSelector = { "memoryplanet.io/workload" = "sql-restore" } })
  ]
  depends_on = [helm_release.regional_foundation]
}
