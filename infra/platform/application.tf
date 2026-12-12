locals {
  application_chart    = "${path.module}/../../deploy/memoryplanet"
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
  role_environment = {
    for role, component in local.image_components : role => merge(
      { MP_RECOVERY_EPOCH = local.recovery_epoch, MP_PUBLIC_ORIGIN = local.public_origin },
      contains(["discovery", "discovery-projector"], role) ? { MP_GEONAMES_SHA256 = var.geodata_sha256 } : {}
    )
  }
  # Теги образов приходят из Git. В параметры Argo CD входят только настройки окружения.
  application_values = merge({
    for role, component in local.image_components : role => {
      image              = { repository = local.image_repositories[component] }
      imagePullSecrets   = local.image_pull_secrets
      env                = local.role_environment[role]
      deploymentRevision = var.bootstrap_revision
    }
    }, {
    bootstrap = {
      enabled             = true
      registry            = var.image_registry
      imagePullSecrets    = local.image_pull_secrets
      publicOrigin        = local.public_origin
      geodata             = { url = var.geodata_url, sha256 = var.geodata_sha256 }
      initializePlacement = var.initialize_placement
      recoveryEpoch       = local.recovery_epoch
      revision            = var.bootstrap_revision
    }
    journey = {
      enabled            = var.deploy_journey_prober
      image              = { repository = "${var.image_registry}/memory-planet-journey-prober" }
      imagePullSecrets   = local.image_pull_secrets
      configSecret       = var.journey_config_secret
      deploymentRevision = var.bootstrap_revision
    }
    privateS3IPv4 = sort(distinct(values(var.private_s3_dns)))
    gateway = {
      enabled          = true
      namespace        = "istio-ingress"
      hostname         = local.public_hostname
      credentialSecret = var.public_tls_secret
    }
  })
}

# Этот чарт регистрирует проект, права и источник Git. Прикладные ресурсы создаёт Argo CD.
resource "helm_release" "gitops" {
  count     = var.deploy_workloads && var.gitops_revision != "" ? 1 : 0
  name      = "memoryplanet-gitops"
  namespace = helm_release.argocd.namespace
  chart     = "${path.module}/../../deploy/charts/gitops"
  wait      = true
  timeout   = 300
  values = [yamlencode(merge(
    yamldecode(file("${path.module}/../../deploy/charts/gitops/values-${var.environment}.yaml")),
    {
      automated  = true
      repository = var.gitops_repository
      revision   = var.gitops_revision
      runtime    = local.application_values
      chartRevision = sha256(join("", [
        for filename in sort(tolist(fileset("${path.module}/../../deploy/charts/gitops", "**"))) :
        filesha256("${path.module}/../../deploy/charts/gitops/${filename}")
      ]))
  }))]

  lifecycle {
    prevent_destroy = true
  }

  depends_on = [
    helm_release.argocd, helm_release.monitoring, helm_release.ingress_endpoints,
    helm_release.gateway, helm_release.security_profiles,
    helm_release.journal, helm_release.regional_journal,
    helm_release.data,
    helm_release.cache_zone_1, helm_release.cache_zone_3, helm_release.cache_bootstrap
  ]
}
