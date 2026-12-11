locals {
  cache_chart = "${path.module}/../../deploy/charts/cache"
  # A local chart's template edits must trigger Helm even if its version and
  # resource values stay the same. Generated data never contains credentials.
  cache_template_revision = sha256(join("", concat(
    [for path in ["Chart.yaml", "values.yaml", "values.schema.json"] : filesha256("${local.cache_chart}/${path}")],
    [for path in sort(tolist(fileset(local.cache_chart, "templates/*"))) : filesha256("${local.cache_chart}/${path}") if !endswith(path, "NOTES.txt")]
  )))
  cache_values = [
    file("${local.cache_chart}/values-${var.environment}.yaml"),
    yamlencode({
      deploymentRevision = "${var.bootstrap_revision}-${local.cache_template_revision}"
      imagePullSecrets   = local.image_pull_secrets
      bootstrap          = { image = local.images["discovery"] }
    })
  ]
}

resource "helm_release" "cache_config" {
  count            = var.deploy_workloads ? 1 : 0
  name             = "redis-config"
  chart            = local.cache_chart
  namespace        = "memoryplanet-data"
  create_namespace = false
  wait             = true
  timeout          = 300
  values           = concat(local.cache_values, [yamlencode({ role = "common" })])

  depends_on = [helm_release.foundation, helm_release.monitoring]

  lifecycle {
    prevent_destroy = true
  }

}

resource "helm_release" "cache_zone_1" {
  count            = var.deploy_workloads ? 1 : 0
  name             = "redis-zone-1"
  chart            = local.cache_chart
  namespace        = "memoryplanet-data"
  create_namespace = false
  wait             = true
  wait_for_jobs    = true
  timeout          = 3600
  values = concat(local.cache_values, [yamlencode({
    role = "zone"
    zone = var.environment == "prod" ? "ru-6a" : "ru-6b"
  })])

  depends_on = [helm_release.cache_config]

  lifecycle {
    prevent_destroy = true
  }

}

resource "helm_release" "cache_zone_2" {
  count            = var.deploy_workloads && var.environment == "prod" ? 1 : 0
  name             = "redis-zone-2"
  chart            = local.cache_chart
  namespace        = "memoryplanet-data"
  create_namespace = false
  wait             = true
  wait_for_jobs    = true
  timeout          = 3600
  values           = concat(local.cache_values, [yamlencode({ role = "zone", zone = "ru-6b" })])

  depends_on = [helm_release.cache_zone_1]

  lifecycle {
    prevent_destroy = true
  }

}

resource "helm_release" "cache_zone_3" {
  count            = var.deploy_workloads && var.environment == "prod" ? 1 : 0
  name             = "redis-zone-3"
  chart            = local.cache_chart
  namespace        = "memoryplanet-data"
  create_namespace = false
  wait             = true
  wait_for_jobs    = true
  timeout          = 3600
  values           = concat(local.cache_values, [yamlencode({ role = "zone", zone = "ru-6c" })])

  depends_on = [helm_release.cache_zone_2]

  lifecycle {
    prevent_destroy = true
  }

}

resource "helm_release" "cache_bootstrap" {
  count            = var.deploy_workloads && var.environment == "prod" ? 1 : 0
  name             = "redis-bootstrap"
  chart            = local.cache_chart
  namespace        = "memoryplanet-data"
  create_namespace = false
  wait             = true
  wait_for_jobs    = true
  timeout          = 3600
  values           = concat(local.cache_values, [yamlencode({ role = "bootstrap" })])

  depends_on = [helm_release.cache_zone_1, helm_release.cache_zone_3]
}
