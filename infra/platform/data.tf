locals {
  data_chart = "${path.module}/../../deploy/charts/data"
  data_template_revision = sha256(join("", concat(
    [for path in ["Chart.yaml", "values.yaml", "values.schema.json"] : filesha256("${local.data_chart}/${path}")],
    [for path in sort(tolist(fileset(local.data_chart, "templates/*"))) : filesha256("${local.data_chart}/${path}") if !endswith(path, "NOTES.txt")]
  )))
}

resource "helm_release" "data" {
  count            = var.deploy_workloads ? 1 : 0
  name             = "memoryplanet-data"
  chart            = local.data_chart
  namespace        = "memoryplanet-data"
  create_namespace = false
  wait             = true
  wait_for_jobs    = true
  timeout          = 3600
  values = [
    file("${local.data_chart}/values-${var.environment}.yaml"),
    yamlencode({
      deploymentRevision = "${var.bootstrap_revision}-${local.data_template_revision}"
      imagePullSecrets   = local.image_pull_secrets
      postgresql = merge({ image = local.images["postgres"] },
        var.backup_s3_bucket != "" ? { backup = {
          endpoint = var.backup_s3_endpoint
          bucket   = var.backup_s3_bucket
        } } : {}
      )
      nats = { recoveryEpoch = local.recovery_epoch, bootstrap = { image = local.images["discovery"] } }
    })
  ]

  lifecycle {
    prevent_destroy = true
    precondition {
      condition     = (var.backup_s3_endpoint == "") == (var.backup_s3_bucket == "")
      error_message = "Endpoint и бакет резервных копий задаются вместе."
    }
  }

  depends_on = [helm_release.postgresql_operator, helm_release.monitoring, helm_release.foundation]
}
