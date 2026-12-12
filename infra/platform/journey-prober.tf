locals {
  journey_chart = "${path.module}/../../deploy/charts/journey-prober"
  journey_revision = sha256(join("", [
    for path in sort(tolist(fileset(local.journey_chart, "**"))) : filesha256("${local.journey_chart}/${path}")
  ]))
}

# Сначала нужно запустить приложение, создать и подтвердить два обычных
# контрольных аккаунта, затем загрузить закрытую конфигурацию и включить этот релиз.
resource "helm_release" "journey_prober" {
  count            = var.deploy_journey_prober ? 1 : 0
  name             = "memoryplanet-journey-prober"
  chart            = local.journey_chart
  namespace        = "monitoring"
  create_namespace = false
  wait             = true
  timeout          = 900
  values = [
    file("${local.journey_chart}/values-${var.environment}.yaml"),
    yamlencode({
      image              = { repository = "${var.image_registry}/memory-planet-journey-prober", tag = var.image_tag }
      imagePullSecrets   = local.image_pull_secrets
      configSecret       = var.journey_config_secret
      deploymentRevision = "${var.bootstrap_revision}-${local.journey_revision}"
    })
  ]

  lifecycle {
    precondition {
      condition     = var.deploy_workloads && var.gitops_revision != ""
      error_message = "Пробер включается после запуска приложения и подготовки контрольных аккаунтов."
    }
  }
  depends_on = [helm_release.gitops, helm_release.monitoring]
}
