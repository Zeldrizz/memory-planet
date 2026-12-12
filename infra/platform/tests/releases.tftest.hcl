# Вычисление настоящих параметров HCL без API Kubernetes и облачных учётных данных.
# Подменённые провайдеры проверяют передачу значений. Установка Helm и готовность ими не проверяются.
mock_provider "helm" {}
mock_provider "helm" { alias = "regional" }

variables {
  gitops_revision             = "refs/heads/releases/dev"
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
    condition = (
      length(helm_release.gitops) == 0 &&
      length(helm_release.data) == 0 &&
      length(helm_release.security_profiles) == 0
    )
    error_message = "Первоначальная установка основы платформы не должна запускать хранилища и приложение."
  }
}

run "prepare_storage_without_git_access" {
  command = plan
  variables {
    deploy_workloads = true
    gitops_revision  = ""
  }
  assert {
    condition = (
      helm_release.argocd.namespace == "argocd" &&
      helm_release.argocd.wait_for_jobs &&
      length(helm_release.data) == 1 &&
      length(helm_release.gitops) == 0
    )
    error_message = "Без указания ветки или коммита можно поднять хранилища, но нельзя запускать приложение."
  }
}

run "reject_embedded_git_credentials" {
  command = plan
  variables { gitops_repository = "https://user@example.test/team/repo.git" }
  expect_failures = [var.gitops_repository]
}

run "reject_ambiguous_revision" {
  command = plan
  variables { gitops_revision = "HEAD" }
  expect_failures = [var.gitops_revision]
}

run "initial_placement_requires_pinned_commit" {
  command = plan
  variables {
    deploy_workloads     = true
    initialize_placement = true
  }
  expect_failures = [var.initialize_placement]
}

run "initial_placement" {
  command = plan
  variables {
    deploy_workloads     = true
    initialize_placement = true
    gitops_revision      = "0123456789abcdef0123456789abcdef01234567"
  }
  assert {
    condition     = yamldecode(helm_release.gitops[0].values[0]).runtime.bootstrap.initializePlacement
    error_message = "При первом запуске Argo CD должен подготовить пустые базы."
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
      yamldecode(helm_release.security_profiles[0].values[1]).imagePullSecrets[0].name == "registry-credentials" &&
      yamldecode(helm_release.gitops[0].values[0]).environment == var.environment &&
      yamldecode(helm_release.gitops[0].values[0]).runtime.discovery.image.repository == "registry.example.test/team/memory-planet-discovery" &&
      !can(yamldecode(helm_release.gitops[0].values[0]).runtime.discovery.image.tag) &&
      yamldecode(helm_release.gitops[0].values[0]).runtime.bootstrap.registry == "registry.example.test/team" &&
      yamldecode(helm_release.data[0].values[1]).nats.bootstrap.image == "registry.example.test/team/memory-planet-discovery:2.3.4" &&
      yamldecode(helm_release.cache_config[0].values[1]).bootstrap.image == "registry.example.test/team/memory-planet-discovery:2.3.4"
    )
    error_message = "Тег сервисов выбирается в Git. Миграции используют тот же реестр, что и сервисы. Образы для подготовки брокера и кэша задаёт платформа."
  }
  assert {
    condition = (
      yamldecode(helm_release.gitops[0].values[0]).runtime.discovery.env.MP_GEONAMES_SHA256 == var.geodata_sha256 &&
      yamldecode(helm_release.gitops[0].values[0]).runtime["discovery-projector"].env.MP_GEONAMES_SHA256 == var.geodata_sha256 &&
      yamldecode(helm_release.gitops[0].values[0]).runtime.bootstrap.geodata.sha256 == var.geodata_sha256 &&
      yamldecode(helm_release.gitops[0].values[0]).runtime["web-bff"].env.MP_PUBLIC_ORIGIN == "https://memories.dev.example.test" &&
      yamldecode(helm_release.gitops[0].values[0]).runtime.bootstrap.publicOrigin == "https://memories.dev.example.test" &&
      yamldecode(helm_release.gitops[0].values[0]).runtime.gateway.credentialSecret == "public-certificate"
    )
    error_message = "Версия справочника, публичный адрес приложения, CORS и сертификат шлюза должны совпадать во всех релизах."
  }
  assert {
    condition = (
      length(helm_release.gitops) == 1 && helm_release.gitops[0].namespace == "argocd" &&
      yamldecode(helm_release.gitops[0].values[0]).revision == var.gitops_revision &&
      yamldecode(helm_release.gitops[0].values[0]).repository == var.gitops_repository &&
      yamldecode(helm_release.gitops[0].values[0]).environment == "dev" &&
      yamldecode(helm_release.gitops[0].values[0]).runtime.bootstrap.enabled &&
      yamldecode(helm_release.gitops[0].values[0]).runtime.bootstrap.imagePullSecrets[0].name == "registry-credentials" &&
      yamldecode(helm_release.gitops[0].values[0]).runtime["media-codec"].imagePullSecrets[0].name == "registry-credentials"
    )
    error_message = "Сервисам и заданиям подготовки нужен доступ к одному реестру."
  }
}

run "production_uses_one_epoch" {
  command = plan
  variables {
    gitops_revision        = "refs/heads/releases/prod"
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
      yamldecode(helm_release.gitops[0].values[0]).environment == "prod" &&
      yamldecode(helm_release.gitops[0].values[0]).revision == "refs/heads/releases/prod" &&
      length(helm_release.cache_zone_3) == 1 && length(helm_release.cache_bootstrap) == 1 &&
      yamldecode(helm_release.gitops[0].values[0]).runtime.bootstrap.initializePlacement == false &&
      yamldecode(helm_release.gitops[0].values[0]).runtime.identity.env.MP_RECOVERY_EPOCH == yamldecode(helm_release.gitops[0].values[0]).runtime.bootstrap.recoveryEpoch &&
      yamldecode(helm_release.gitops[0].values[0]).runtime["memories-worker"].env.MP_RECOVERY_EPOCH == yamldecode(helm_release.gitops[0].values[0]).runtime.bootstrap.recoveryEpoch
    )
    error_message = "Приложение и миграции prod должны использовать одну эпоху без повторной инициализации размещения корзин."
  }
  assert {
    condition = (
      yamldecode(helm_release.foundation.values[1]).privateS3DNS["s3.ru-6.storage.selcloud.ru"] == "10.90.10.10" &&
      yamldecode(helm_release.regional_foundation.values[1]).privateS3DNS["s3.ru-1.storage.selcloud.ru"] == "10.90.10.11" &&
      toset(yamldecode(helm_release.gitops[0].values[0]).runtime.privateS3IPv4) == toset(["10.90.10.10", "10.90.10.11"])
    )
    error_message = "Частные имена S3 и разрешённые сетевые адреса должны совпадать с выходными параметрами сети."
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
      yamldecode(helm_release.gitops[0].values[0]).runtime.identity.deploymentRevision == "configuration-2" &&
      yamldecode(helm_release.gitops[0].values[0]).runtime["media-codec"].deploymentRevision == "configuration-2" &&
      startswith(yamldecode(helm_release.data[0].values[1]).deploymentRevision, "configuration-2-") &&
      startswith(yamldecode(helm_release.cache_config[0].values[1]).deploymentRevision, "configuration-2-")
    )
    error_message = "Изменение версии конфигурации должно менять шаблоны подов, даже если имена Secret и теги образов остались прежними."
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
      yamldecode(helm_release.gitops[0].values[0]).runtime.journey.enabled &&
      yamldecode(helm_release.gitops[0].values[0]).runtime.journey.configSecret == "verified-control-accounts" &&
      yamldecode(helm_release.gitops[0].values[0]).runtime.journey.image.repository == "registry.example.test/team/memory-planet-journey-prober"
    )
    error_message = "Явно включённый пробер должен использовать образ выбранного выпуска и Secret с закрытой конфигурацией."
  }
}

run "journeys_cannot_precede_application" {
  command = plan
  variables {
    deploy_workloads      = false
    deploy_journey_prober = true
  }
  expect_failures = [var.deploy_journey_prober]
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
        yamldecode(helm_release.gitops[0].values[0]).runtime[role].env.MP_RECOVERY_EPOCH == var.recovery_epoch
      ]) &&
      yamldecode(helm_release.data[0].values[1]).nats.recoveryEpoch == var.recovery_epoch &&
      yamldecode(helm_release.gitops[0].values[0]).runtime.bootstrap.recoveryEpoch == var.recovery_epoch
    )
    error_message = "Все каталоги SQL, задания миграций, события брокера и роли приложения должны использовать явно выбранную эпоху первоначальной подготовки."
  }
}

run "private_backup_names_reach_every_primary" {
  command = plan
  variables {
    gitops_revision        = "refs/heads/releases/prod"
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
    error_message = "Публичные параметры облачных бакетов должны передаваться в настройки резервного копирования без ключей S3 в параметрах Terraform."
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
    error_message = "Региональные копии должны использовать разные площадки и адреса с одним образом выбранного выпуска."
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
    error_message = "Региональный оператор PostgreSQL должен работать только на подготовленном пуле восстановления."
  }
}

run "production_expands_the_shared_gateway_without_changing_dev" {
  command = plan
  variables {
    gitops_revision        = "refs/heads/releases/prod"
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
    error_message = "Все 72 точки входа должны использовать один шлюз и одинаковые настройки L4."
  }
}
