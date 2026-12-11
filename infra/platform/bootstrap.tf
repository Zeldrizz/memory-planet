locals {
  bootstrap_chart = "${path.module}/../../deploy/charts/bootstrap"
  bootstrap_template_revision = sha256(join("", concat(
    [for path in ["Chart.yaml", "values.yaml", "values.schema.json"] : filesha256("${local.bootstrap_chart}/${path}")],
    [for path in sort(tolist(fileset(local.bootstrap_chart, "templates/*"))) : filesha256("${local.bootstrap_chart}/${path}") if !endswith(path, "NOTES.txt")]
  )))
  bootstrap_values = [
    file("${local.bootstrap_chart}/values-${var.environment}.yaml"),
    yamlencode({
      owners              = { for owner in ["identity", "memories", "media", "discovery", "archives"] : owner => { image = local.images[owner] } }
      witness             = { image = local.images["privacy-journal"] }
      imagePullSecrets    = local.image_pull_secrets
      publicOrigin        = local.public_origin
      geodata             = { url = var.geodata_url, sha256 = var.geodata_sha256 }
      initializePlacement = var.initialize_placement
      recoveryEpoch       = local.recovery_epoch
      revision            = "${var.bootstrap_revision}-${local.bootstrap_template_revision}"
    })
  ]
}

# Successful Jobs, rather than the existence of Cluster CRs, establish that
# every primary accepts its migration login and has the expected schema.
resource "helm_release" "database_bootstrap" {
  count            = var.deploy_workloads ? 1 : 0
  name             = "memoryplanet-database-bootstrap"
  chart            = local.bootstrap_chart
  namespace        = "memoryplanet-app"
  create_namespace = false
  wait             = true
  wait_for_jobs    = true
  timeout          = 3600
  values           = concat(local.bootstrap_values, [yamlencode({ phase = "databases" })])

  depends_on = [helm_release.data]
}

resource "helm_release" "witness_bootstrap" {
  count            = var.deploy_workloads ? 1 : 0
  name             = "memoryplanet-witness-bootstrap"
  chart            = local.bootstrap_chart
  namespace        = "memoryplanet-app"
  create_namespace = false
  wait             = true
  wait_for_jobs    = true
  timeout          = 900
  values           = concat(local.bootstrap_values, [yamlencode({ phase = "witness" })])

  depends_on = [helm_release.foundation]
}

resource "helm_release" "geodata_bootstrap" {
  count            = var.deploy_workloads ? 1 : 0
  name             = "memoryplanet-geodata-bootstrap"
  chart            = local.bootstrap_chart
  namespace        = "memoryplanet-app"
  create_namespace = false
  wait             = true
  wait_for_jobs    = true
  timeout          = 3600
  values           = concat(local.bootstrap_values, [yamlencode({ phase = "geodata" })])

  depends_on = [helm_release.database_bootstrap]
}

resource "helm_release" "cors_bootstrap" {
  count            = var.deploy_workloads ? 1 : 0
  name             = "memoryplanet-cors-bootstrap"
  chart            = local.bootstrap_chart
  namespace        = "memoryplanet-app"
  create_namespace = false
  wait             = true
  wait_for_jobs    = true
  timeout          = 300
  values           = concat(local.bootstrap_values, [yamlencode({ phase = "cors" })])

  depends_on = [helm_release.foundation]
}
