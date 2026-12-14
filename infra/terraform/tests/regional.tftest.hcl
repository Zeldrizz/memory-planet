mock_provider "selectel" {
  mock_data "selectel_mks_kube_versions_v1" { defaults = { versions = ["1.36.2", "1.36.4"] } }
}
mock_provider "selectel" {
  alias = "regional"
  mock_data "selectel_mks_kube_versions_v1" { defaults = { versions = ["1.36.1", "1.36.3"] } }
}
mock_provider "openstack" {}
mock_provider "openstack" { alias = "regional" }
mock_provider "openstack" { alias = "journal_offsite" }
mock_provider "aws" { alias = "primary" }
mock_provider "aws" { alias = "backup" }
mock_provider "aws" { alias = "dns" }
override_data {
  override_during = plan
  target          = data.openstack_networking_network_v2.external
  values          = { name = "external-ru6", id = "11111111-1111-4111-8111-111111111111" }
}
override_data {
  override_during = plan
  target          = data.openstack_networking_network_v2.regional_external
  values          = { name = "external-ru1", id = "22222222-2222-4222-8222-222222222222" }
}
variables {
  project_id       = "00000000000000000000000000000000"
  cloud_account    = "offline"
  cloud_username   = "offline"
  cloud_password   = "offline"
  s3_access_key    = "offline"
  s3_secret_key    = "offline"
  environment      = "dev"
  region           = "ru-6"
  zones            = ["ru-6b"]
  kubernetes_minor = "1.36"
  network_cidr     = "10.60.0.0/20"
  node_groups      = { data = { nodes_per_zone = 1, cpus = 8, memory_mb = 32768, boot_disk_gb = 100, workload = "data" } }
  bucket_prefix    = "memoryplanet-offline"
}
run "separate_regional_clusters_and_volumes" {
  command = plan
  # Подменённые провайдеры не заполняют необязательные атрибуты запросов.
  # Проверяются графы зависимостей двух кластеров и сетей.
  # Работа API публичных IP и бакетов проверяется отдельно в облаке.
  plan_options {
    target = [selectel_mks_cluster_v1.application, selectel_mks_nodegroup_v1.regional]
  }
  assert {
    condition = (
      !openstack_networking_subnet_v2.workers.enable_dhcp &&
      !openstack_networking_subnet_v2.regional.enable_dhcp
    )
    error_message = "Для управляемого Kubernetes DHCP должен быть выключен в обеих заранее созданных подсетях."
  }
  assert {
    condition = (
      selectel_mks_cluster_v1.regional.region == "ru-1" &&
      selectel_mks_cluster_v1.regional.cluster_type == "BASIC" &&
      selectel_mks_cluster_v1.regional.kube_version == "1.36.3" &&
      selectel_mks_cluster_v1.application.kube_version == "1.36.4" &&
      selectel_mks_nodegroup_v1.regional.nodes_count == 2 &&
      selectel_mks_nodegroup_v1.regional.volume_type == "fast.ru-1a"
    )
    error_message = "Региональные ресурсы должны использовать собственный список версий API и поддерживаемый тип диска."
  }
}
run "production_secondary_is_not_multi_az" {
  command = plan
  # Подменённые провайдеры не заполняют необязательные атрибуты запросов.
  # Проверяются графы зависимостей двух кластеров и сетей.
  # Работа API публичных IP и бакетов проверяется отдельно в облаке.
  plan_options {
    target = [selectel_mks_cluster_v1.application, selectel_mks_nodegroup_v1.regional]
  }
  variables {
    environment         = "prod"
    regional_node_group = { nodes_count = 2, cpus = 8, memory_mb = 32768, boot_disk_gb = 50 }
    zones               = ["ru-6a", "ru-6b", "ru-6c"]
  }
  assert {
    condition = (
      selectel_mks_cluster_v1.application.cluster_type == "HIGH_AVAILABILITY_MULTI_AZ" &&
      selectel_mks_cluster_v1.regional.cluster_type == "HIGH_AVAILABILITY" &&
      selectel_mks_nodegroup_v1.regional.cpus == 8 &&
      selectel_mks_nodegroup_v1.regional.ram_mb == 32768 &&
      selectel_mks_nodegroup_v1.regional.availability_zone == "ru-1a"
    )
    error_message = "Для prod нужны независимые региональные копии с учётом того, что сегменты ru-1 относятся к одной зоне доступности."
  }
}

run "prod_regional_sql_restore_workers" {
  command = plan
  plan_options { target = [selectel_mks_nodegroup_v1.regional_sql_restore] }
  variables {
    environment                 = "prod"
    zones                       = ["ru-6a", "ru-6b", "ru-6c"]
    enable_regional_sql_restore = true
  }
  assert {
    condition = (
      length(selectel_mks_nodegroup_v1.regional_sql_restore) == 4 &&
      alltrue([for pool in selectel_mks_nodegroup_v1.regional_sql_restore :
        pool.nodes_count == 12 && pool.cpus == 24 && pool.ram_mb == 98304 &&
        pool.region == "ru-1" && pool.availability_zone == "ru-1a" &&
        pool.labels["memoryplanet.io/workload"] == "sql-restore"
      ])
    )
    error_message = "Для закрытого восстановления нужны 48 рабочих узлов в четырёх поддерживаемых группах."
  }
}

run "production_journal_outside_application_zones" {
  command = plan
  plan_options { target = [openstack_compute_volume_attach_v2.journal_offsite] }
  variables {
    environment              = "prod"
    journal_offsite_image_id = "44444444-4444-4444-8444-444444444444"
    zones                    = ["ru-6a", "ru-6b", "ru-6c"]
  }
  override_data {
    target = data.openstack_networking_network_v2.journal_offsite_external[0]
    values = { name = "external-ru8", id = "33333333-3333-4333-8333-333333333333" }
  }
  assert {
    condition = (
      openstack_compute_instance_v2.journal_offsite[0].availability_zone == "ru-8a" &&
      openstack_blockstorage_volume_v3.journal_offsite[0].availability_zone == "ru-8a" &&
      openstack_blockstorage_volume_v3.journal_offsite[0].size == 8192
    )
    error_message = "Реплика prod и её том должны находиться вне всех доменов отказа ru-6."
  }
}

run "prod_public_dns_uses_each_reserved_ingress_address" {
  command = plan
  plan_options {
    target = [aws_route53_record.public_ingress, openstack_networking_subnet_route_v2.storage_primary, openstack_networking_subnet_route_v2.storage_regional]
  }
  variables {
    environment              = "prod"
    zones                    = ["ru-6a", "ru-6b", "ru-6c"]
    additional_ingress_count = 71
    storage_network = {
      primary_gateway    = "10.60.0.10"
      regional_gateway   = "10.84.0.10"
      origin_ipv4        = "10.90.10.10"
      backup_ipv4        = "10.90.10.11"
      primary_gbit       = 40
      interregional_gbit = 30
      regional_gbit      = 70
    }
    public_dns = {
      zone_id                  = "Z000000000EXAMPLE"
      host                     = "memories.example.test"
      profile                  = "offline"
      workload_ports_confirmed = true
    }
  }
  assert {
    condition = (
      length(openstack_networking_floatingip_v2.ingress_extra) == 71 &&
      length(aws_route53_record.public_ingress) == 72 &&
      alltrue([
        for key, record in aws_route53_record.public_ingress :
        record.multivalue_answer_routing_policy &&
        record.set_identifier == "selectel-ru6-${key}" && record.ttl == 30
      ]) &&
      alltrue([
        for check in aws_route53_health_check.public_ingress :
        check.type == "TCP" && check.port == 443
      ])
    )
    error_message = "Каждому публичному адресу нужна отдельная запись DNS с проверкой доступности."
  }
  assert {
    condition = (
      length(openstack_networking_subnet_route_v2.storage_primary) == 2 &&
      length(openstack_networking_subnet_route_v2.storage_regional) == 1 &&
      openstack_networking_subnet_route_v2.storage_primary["s3.ru-6.storage.selcloud.ru"].destination_cidr == "10.90.10.10/32" &&
      openstack_networking_subnet_route_v2.storage_primary["s3.ru-1.storage.selcloud.ru"].next_hop == "10.60.0.10" &&
      openstack_networking_subnet_route_v2.storage_regional["s3.ru-1.storage.selcloud.ru"].destination_cidr == "10.90.10.11/32" &&
      openstack_networking_subnet_route_v2.storage_regional["s3.ru-1.storage.selcloud.ru"].next_hop == "10.84.0.10"
    )
    error_message = "Частным адресам S3 нужны точечные маршруты через соответствующие шлюзы Global Router."
  }
}
