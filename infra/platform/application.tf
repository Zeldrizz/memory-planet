locals {
  application_chart    = "${path.module}/../../deploy/memoryplanet"
  service_chart        = "${path.module}/../../deploy/charts/service"
  application_profiles = yamldecode(file("${local.application_chart}/values-${var.environment}.yaml"))
  data_profiles        = yamldecode(file("${local.data_chart}/values-${var.environment}.yaml"))
  recovery_epoch       = var.recovery_epoch != "" ? var.recovery_epoch : local.data_profiles.nats.recoveryEpoch
  public_hostname      = var.public_hostname != "" ? var.public_hostname : local.application_profiles.gateway.hostname
  public_origin        = "https://${local.public_hostname}"
  image_components = {
    web-bff             = "web-bff"
    identity            = "identity"
    memories            = "memories"
    media               = "media"
    discovery           = "discovery"
    archives            = "archives"
    privacy-journal     = "privacy-journal"
    identity-worker     = "identity"
    memories-worker     = "memories"
    discovery-projector = "discovery"
    media-control       = "media"
    media-transfer      = "media"
    media-codec         = "media-codec"
    archives-worker     = "archives-worker"
  }

  image_repositories = {
    for component in toset(concat(values(local.image_components), ["postgres", "security-profiles"])) :
    component => "${var.image_registry}/memory-planet-${component}"
  }
  images             = { for component, repository in local.image_repositories : component => "${repository}:${var.image_tag}" }
  image_pull_secrets = [for name in var.image_pull_secrets : { name = name }]
  application_template_revision = sha256(join("", concat(
    [for root in [local.application_chart, local.service_chart] : sha256(join("", [
      for path in ["Chart.yaml", "values.yaml", "values.schema.json"] : filesha256("${root}/${path}")
    ]))],
    [for path in sort(tolist(fileset(local.application_chart, "templates/*"))) : filesha256("${local.application_chart}/${path}")],
    [for path in sort(tolist(fileset(local.service_chart, "templates/*"))) : filesha256("${local.service_chart}/${path}")]
  )))
  role_environment = {
    for role, component in local.image_components : role => merge(
      { MP_RECOVERY_EPOCH = local.recovery_epoch, MP_PUBLIC_ORIGIN = local.public_origin },
      contains(["discovery", "discovery-projector"], role) ? { MP_GEONAMES_SHA256 = var.geodata_sha256 } : {}
    )
  }
  application_values = merge({
    for role, component in local.image_components : role => {
      image              = { repository = local.image_repositories[component], tag = var.image_tag }
      imagePullSecrets   = local.image_pull_secrets
      env                = local.role_environment[role]
      deploymentRevision = "${var.bootstrap_revision}-${local.application_template_revision}"
    }
    }, {
    privateS3IPv4 = sort(distinct(values(var.private_s3_dns)))
    gateway = {
      enabled          = true
      namespace        = "istio-ingress"
      hostname         = local.public_hostname
      credentialSecret = var.public_tls_secret
    }
  })
}

# Successful one-shot releases establish the prerequisites. Runtime probes still
# check live dependencies; a completed bootstrap does not bypass readiness.
resource "helm_release" "application" {
  count             = var.deploy_workloads ? 1 : 0
  name              = "memoryplanet"
  chart             = local.application_chart
  namespace         = "memoryplanet-app"
  create_namespace  = false
  dependency_update = true
  wait              = true
  wait_for_jobs     = true
  timeout           = 3600
  values = [
    file("${local.application_chart}/values-${var.environment}.yaml"),
    yamlencode(local.application_values)
  ]

  depends_on = [
    helm_release.gateway, helm_release.security_profiles,
    helm_release.journal, helm_release.regional_journal,
    helm_release.database_bootstrap, helm_release.geodata_bootstrap,
    helm_release.witness_bootstrap, helm_release.cors_bootstrap,
    helm_release.cache_zone_1, helm_release.cache_zone_3, helm_release.cache_bootstrap
  ]
}
