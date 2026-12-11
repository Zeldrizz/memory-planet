# Evaluate real HCL inputs without a Kubernetes API or cloud credentials.
# Provider mocks prove value binding, not Helm installation or readiness.
mock_provider "helm" {}
mock_provider "helm" { alias = "regional" }

variables {
  environment                 = "dev"
  kubeconfig_path             = "/offline/config"
  kube_context                = "offline"
  monitoring_values_file      = "monitoring-values-dev.yaml"
  ingress_ip                  = "192.0.2.20"
  regional_kubeconfig_path    = "/offline/regional-config"
  regional_kube_context       = "offline-regional"
  journal_ingress_ip          = "192.0.2.21"
  regional_journal_ingress_ip = "192.0.2.22"
}

run "foundation_before_credentials" {
  command = plan
  assert {
    condition     = length(helm_release.application) == 0 && length(helm_release.data) == 0 && length(helm_release.database_bootstrap) == 0
    error_message = "An initial foundation-only plan must not launch application data or runtime."
  }
}

run "development_release_inputs" {
  command = plan
  variables {
    deploy_workloads   = true
    image_registry     = "registry.example.test/team"
    image_tag          = "2.3.4"
    image_pull_secrets = ["registry-credentials"]
    public_hostname    = "memories.dev.example.test"
    public_tls_secret  = "public-certificate"
    geodata_sha256     = "1111111111111111111111111111111111111111111111111111111111111111"
  }
  assert {
    condition = (
      yamldecode(helm_release.application[0].values[1]).discovery.image.repository == "registry.example.test/team/memory-planet-discovery" &&
      yamldecode(helm_release.application[0].values[1]).discovery.image.tag == "2.3.4" &&
      yamldecode(helm_release.database_bootstrap[0].values[1]).owners.discovery.image == "registry.example.test/team/memory-planet-discovery:2.3.4" &&
      yamldecode(helm_release.data[0].values[1]).nats.bootstrap.image == "registry.example.test/team/memory-planet-discovery:2.3.4" &&
      yamldecode(helm_release.cache_config[0].values[1]).bootstrap.image == "registry.example.test/team/memory-planet-discovery:2.3.4"
    )
    error_message = "Runtime, migration, broker and cache preparation must use one released Discovery image."
  }
  assert {
    condition = (
      yamldecode(helm_release.application[0].values[1]).discovery.env.MP_GEONAMES_SHA256 == var.geodata_sha256 &&
      yamldecode(helm_release.application[0].values[1])["discovery-projector"].env.MP_GEONAMES_SHA256 == var.geodata_sha256 &&
      yamldecode(helm_release.geodata_bootstrap[0].values[1]).geodata.sha256 == var.geodata_sha256 &&
      yamldecode(helm_release.application[0].values[1])["web-bff"].env.MP_PUBLIC_ORIGIN == "https://memories.dev.example.test" &&
      yamldecode(helm_release.cors_bootstrap[0].values[1]).publicOrigin == "https://memories.dev.example.test" &&
      yamldecode(helm_release.application[0].values[1]).gateway.credentialSecret == "public-certificate"
    )
    error_message = "Catalogue version, public origin, CORS and gateway certificate must agree across releases."
  }
  assert {
    condition = (
      length(helm_release.application) == 1 && helm_release.application[0].timeout == 3600 &&
      helm_release.database_bootstrap[0].wait_for_jobs && helm_release.geodata_bootstrap[0].wait_for_jobs &&
      helm_release.witness_bootstrap[0].wait_for_jobs && helm_release.cors_bootstrap[0].wait_for_jobs &&
      yamldecode(helm_release.application[0].values[1])["media-codec"].imagePullSecrets[0].name == "registry-credentials"
    )
    error_message = "Preparation Jobs must be awaited and private registry credentials must reach every workload role."
  }
}

run "production_uses_one_epoch" {
  command = plan
  variables {
    environment            = "prod"
    additional_ingress_ips = [for index in range(1, 72) : cidrhost("198.51.100.0/24", index)]
    monitoring_values_file = "monitoring-values-prod.yaml"
    deploy_workloads       = true
    initialize_placement   = false
    private_s3_dns = {
      "s3.ru-6.storage.selcloud.ru" = "10.90.10.10"
      "s3.ru-1.storage.selcloud.ru" = "10.90.10.11"
    }
    regional_private_s3_dns = { "s3.ru-1.storage.selcloud.ru" = "10.90.10.11" }
  }
  assert {
    condition = (
      length(helm_release.cache_zone_3) == 1 && length(helm_release.cache_bootstrap) == 1 &&
      yamldecode(helm_release.database_bootstrap[0].values[1]).initializePlacement == false &&
      yamldecode(helm_release.application[0].values[1]).identity.env.MP_RECOVERY_EPOCH == yamldecode(helm_release.database_bootstrap[0].values[1]).recoveryEpoch &&
      yamldecode(helm_release.application[0].values[1])["memories-worker"].env.MP_RECOVERY_EPOCH == yamldecode(helm_release.database_bootstrap[0].values[1]).recoveryEpoch
    )
    error_message = "Production runtime and migration preparation must share an epoch without reinitializing bucket placement."
  }
  assert {
    condition = (
      yamldecode(helm_release.foundation.values[1]).privateS3DNS["s3.ru-6.storage.selcloud.ru"] == "10.90.10.10" &&
      yamldecode(helm_release.regional_foundation.values[1]).privateS3DNS["s3.ru-1.storage.selcloud.ru"] == "10.90.10.11" &&
      toset(yamldecode(helm_release.application[0].values[1]).privateS3IPv4) == toset(["10.90.10.10", "10.90.10.11"])
    )
    error_message = "The private S3 names and allowed network addresses must agree with the network outputs."
  }
}

run "explicit_configuration_revision_reaches_pods" {
  command = plan
  variables {
    deploy_workloads   = true
    bootstrap_revision = "configuration-2"
  }
  assert {
    condition = (
      startswith(yamldecode(helm_release.application[0].values[1]).identity.deploymentRevision, "configuration-2-") &&
      startswith(yamldecode(helm_release.application[0].values[1])["media-codec"].deploymentRevision, "configuration-2-") &&
      startswith(yamldecode(helm_release.data[0].values[1]).deploymentRevision, "configuration-2-") &&
      startswith(yamldecode(helm_release.cache_config[0].values[1]).deploymentRevision, "configuration-2-")
    )
    error_message = "An explicit configuration revision must change pod templates even if Secret names and image tags stay the same."
  }
}

run "journeys_after_verified_accounts" {
  command = plan
  variables {
    deploy_workloads      = true
    deploy_journey_prober = true
    image_registry        = "registry.example.test/team"
    image_tag             = "2.3.4"
    journey_config_secret = "verified-control-accounts"
  }
  assert {
    condition = (
      length(helm_release.journey_prober) == 1 &&
      helm_release.journey_prober[0].namespace == "monitoring" &&
      yamldecode(helm_release.journey_prober[0].values[1]).configSecret == "verified-control-accounts" &&
      yamldecode(helm_release.journey_prober[0].values[1]).image.repository == "registry.example.test/team/memory-planet-journey-prober" &&
      yamldecode(helm_release.journey_prober[0].values[1]).image.tag == "2.3.4"
    )
    error_message = "The explicitly enabled prober must use the released image and private configuration Secret."
  }
}

run "journeys_cannot_precede_application" {
  command = plan
  variables {
    deploy_workloads      = false
    deploy_journey_prober = true
  }
  expect_failures = [helm_release.journey_prober]
}

run "private_bootstrap_epoch_reaches_every_participant" {
  command = plan
  variables {
    deploy_workloads = true
    recovery_epoch   = "ea86c732-3b36-48ad-b3a5-1afbf3b859f0"
  }
  assert {
    condition = (
      alltrue([for role in keys(local.image_components) :
        yamldecode(helm_release.application[0].values[1])[role].env.MP_RECOVERY_EPOCH == var.recovery_epoch
      ]) &&
      yamldecode(helm_release.data[0].values[1]).nats.recoveryEpoch == var.recovery_epoch &&
      yamldecode(helm_release.database_bootstrap[0].values[1]).recoveryEpoch == var.recovery_epoch &&
      yamldecode(helm_release.geodata_bootstrap[0].values[1]).recoveryEpoch == var.recovery_epoch &&
      yamldecode(helm_release.witness_bootstrap[0].values[1]).recoveryEpoch == var.recovery_epoch
    )
    error_message = "All SQL catalogues, migration jobs, broker events and application roles must use the explicitly selected bootstrap epoch."
  }
}

run "private_backup_names_reach_every_primary" {
  command = plan
  variables {
    environment            = "prod"
    additional_ingress_ips = [for index in range(1, 72) : cidrhost("198.51.100.0/24", index)]
    monitoring_values_file = "monitoring-values-prod.yaml"
    deploy_workloads       = true
    backup_s3_endpoint     = "https://s3.ru-1.storage.selcloud.ru"
    backup_s3_bucket       = "example-private-backup"
  }
  assert {
    condition = (
      yamldecode(helm_release.data[0].values[1]).postgresql.backup.endpoint == var.backup_s3_endpoint &&
      yamldecode(helm_release.data[0].values[1]).postgresql.backup.bucket == var.backup_s3_bucket &&
      toset(keys(yamldecode(helm_release.data[0].values[1]).postgresql.backup)) == toset(["endpoint", "bucket"])
    )
    error_message = "Public cloud bucket parameters must reach backup configuration without S3 credentials in Terraform values."
  }
}

run "partial_backup_override_is_rejected" {
  command = plan
  variables {
    deploy_workloads   = true
    backup_s3_endpoint = "https://s3.ru-1.storage.selcloud.ru"
    backup_s3_bucket   = ""
  }
  expect_failures = [helm_release.data]
}

run "two_regions_share_release_but_not_storage" {
  command = plan
  variables { deploy_workloads = true }
  assert {
    condition = (
      yamldecode(helm_release.journal[0].values[1]).region == "ru-6" &&
      yamldecode(helm_release.regional_journal[0].values[1]).region == "ru-1" &&
      yamldecode(helm_release.journal[0].values[1]).zone == "ru-6b" &&
      yamldecode(helm_release.regional_journal[0].values[1]).zone == "ru-1a" &&
      yamldecode(helm_release.journal[0].values[1]).image == yamldecode(helm_release.regional_journal[0].values[1]).image &&
      yamldecode(helm_release.journal[0].values[1]).loadBalancerIP != yamldecode(helm_release.regional_journal[0].values[1]).loadBalancerIP
    )
    error_message = "Regional copies must use different locations and addresses with one released image."
  }
}

run "shared_journal_address_is_rejected" {
  command = plan
  variables {
    deploy_workloads            = true
    regional_journal_ingress_ip = "192.0.2.21"
  }
  expect_failures = [helm_release.journal, helm_release.regional_journal]
}

run "regional_operator_for_closed_restore" {
  command = plan
  plan_options { target = [helm_release.regional_postgresql_operator] }
  variables {
    environment                 = "prod"
    additional_ingress_ips      = [for index in range(1, 72) : cidrhost("198.51.100.0/24", index)]
    monitoring_values_file      = "monitoring-values-prod.yaml"
    enable_regional_sql_restore = true
  }
  assert {
    condition = (
      helm_release.regional_postgresql_operator[0].version == helm_release.postgresql_operator.version &&
      helm_release.regional_postgresql_operator[0].namespace == "database-system" &&
      yamldecode(helm_release.regional_foundation.values[2]).namespaces.database-system.injection == false &&
      yamldecode(helm_release.regional_postgresql_operator[0].values[1]).nodeSelector["memoryplanet.io/workload"] == "sql-restore"
    )
    error_message = "The regional PostgreSQL operator must run only on the prepared recovery pool."
  }
}

run "production_expands_the_shared_gateway_without_changing_dev" {
  command = plan
  variables {
    environment            = "prod"
    monitoring_values_file = "monitoring-values-prod.yaml"
    additional_ingress_ips = [for index in range(1, 72) : cidrhost("198.51.100.0/24", index)]
  }
  assert {
    condition = (
      helm_release.gateway.namespace == helm_release.ingress_endpoints[0].namespace &&
      yamldecode(helm_release.ingress_endpoints[0].values[1]).expectedAddresses == 71 &&
      length(yamldecode(helm_release.ingress_endpoints[0].values[2]).addresses) == 71 &&
      yamldecode(helm_release.gateway.values[0]).replicaCount == 108 &&
      yamldecode(helm_release.gateway.values[0]).service == yamldecode(helm_release.ingress_endpoints[0].values[0]).service
    )
    error_message = "All 72 end points must use the same gateway and L4 settings."
  }
}
