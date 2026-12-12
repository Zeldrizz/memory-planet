# Отдельные регион, сеть, плоскость управления и том Cinder. Сегменты ru-1a/b/c
# относятся к одной зоне доступности. Режим MULTI_AZ используется только в кластере ru-6.
resource "openstack_networking_network_v2" "regional" {
  provider       = openstack.regional
  name           = "memoryplanet-${var.environment}-regional"
  admin_state_up = true
}

resource "openstack_networking_subnet_v2" "regional" {
  provider        = openstack.regional
  name            = "memoryplanet-${var.environment}-regional"
  network_id      = openstack_networking_network_v2.regional.id
  cidr            = var.regional_network_cidr
  ip_version      = 4
  enable_dhcp     = false
  dns_nameservers = ["188.93.16.19", "188.93.17.19"]
}

data "openstack_networking_network_v2" "regional_external" {
  provider = openstack.regional
  external = true
}

resource "openstack_networking_router_v2" "regional" {
  provider            = openstack.regional
  name                = "memoryplanet-${var.environment}-regional"
  external_network_id = data.openstack_networking_network_v2.regional_external.id
}

resource "openstack_networking_router_interface_v2" "regional" {
  provider  = openstack.regional
  router_id = openstack_networking_router_v2.regional.id
  subnet_id = openstack_networking_subnet_v2.regional.id
}

data "selectel_mks_kube_versions_v1" "regional" {
  provider   = selectel.regional
  project_id = var.project_id
  region     = "ru-1"
}

locals {
  regional_patches = [
    for version in data.selectel_mks_kube_versions_v1.regional.versions :
    tonumber(split(".", version)[2]) if startswith(version, "${var.kubernetes_minor}.")
  ]
  regional_kubernetes_version = length(local.regional_patches) > 0 ? "${var.kubernetes_minor}.${max(local.regional_patches...)}" : null
}

resource "selectel_mks_cluster_v1" "regional" {
  provider                          = selectel.regional
  name                              = "memoryplanet-${var.environment}-regional"
  project_id                        = var.project_id
  region                            = "ru-1"
  kube_version                      = local.regional_kubernetes_version
  cluster_type                      = var.environment == "prod" ? "HIGH_AVAILABILITY" : "BASIC"
  cni_type                          = "CALICO"
  private_kube_api                  = true
  network_id                        = openstack_networking_network_v2.regional.id
  subnet_id                         = openstack_networking_subnet_v2.regional.id
  enable_autorepair                 = true
  enable_patch_version_auto_upgrade = false
  maintenance_window_start          = "01:00:00"
  depends_on                        = [openstack_networking_router_interface_v2.regional, openstack_networking_subnet_route_v2.storage_regional]
  lifecycle {
    precondition {
      condition     = length(local.regional_patches) > 0
      error_message = "В ru-1 нет доступного патча выбранной ветки Kubernetes."
    }
  }
}

resource "selectel_mks_nodegroup_v1" "regional" {
  provider                     = selectel.regional
  cluster_id                   = selectel_mks_cluster_v1.regional.id
  project_id                   = var.project_id
  region                       = "ru-1"
  availability_zone            = "ru-1a"
  nodes_count                  = var.regional_node_group.nodes_count
  cpus                         = var.regional_node_group.cpus
  ram_mb                       = var.regional_node_group.memory_mb
  volume_gb                    = var.regional_node_group.boot_disk_gb
  volume_type                  = "fast.ru-1a"
  install_nvidia_device_plugin = false
  preemptible                  = false
  enable_autoscale             = false
  affinity_policy              = "soft-anti-affinity"
  labels = {
    "memoryplanet.io/pool"        = "regional-data"
    "memoryplanet.io/workload"    = "data"
    "memoryplanet.io/environment" = var.environment
  }
}

resource "openstack_networking_floatingip_v2" "journal" {
  count       = var.environment == "dev" ? 1 : 0
  pool        = data.openstack_networking_network_v2.external.name
  description = "Журнал mTLS ru-6 memoryplanet-${var.environment}"
}

resource "openstack_networking_floatingip_v2" "regional_journal" {
  provider    = openstack.regional
  pool        = data.openstack_networking_network_v2.regional_external.name
  description = "Журнал mTLS ru-1 memoryplanet-${var.environment}"
}

output "regional_cluster_id" {
  value = selectel_mks_cluster_v1.regional.id
}

output "platform_network_inputs" {
  description = "Публичные адреса для infra/platform; DNS реплик направляется на эти адреса."
  value = {
    ingress_ip                  = openstack_networking_floatingip_v2.ingress.address
    additional_ingress_ips      = [for key in sort(keys(openstack_networking_floatingip_v2.ingress_extra)) : local.ingress_endpoints[key]]
    journal_ingress_ip          = try(openstack_networking_floatingip_v2.journal[0].address, "")
    regional_journal_ingress_ip = openstack_networking_floatingip_v2.regional_journal.address
    private_s3_dns              = local.private_s3_dns
    regional_private_s3_dns     = local.private_s3_dns_regional
  }
}

resource "selectel_mks_nodegroup_v1" "regional_sql_restore" {
  for_each                     = var.enable_regional_sql_restore ? toset(["00", "01", "02", "03"]) : toset([])
  provider                     = selectel.regional
  cluster_id                   = selectel_mks_cluster_v1.regional.id
  project_id                   = var.project_id
  region                       = "ru-1"
  availability_zone            = "ru-1a"
  nodes_count                  = 12
  cpus                         = 24
  ram_mb                       = 98304
  volume_gb                    = 100
  volume_type                  = "fast.ru-1a"
  install_nvidia_device_plugin = false
  preemptible                  = false
  enable_autoscale             = false
  affinity_policy              = "soft-anti-affinity"
  labels = {
    "memoryplanet.io/pool"        = "regional-sql-restore-${each.key}"
    "memoryplanet.io/workload"    = "sql-restore"
    "memoryplanet.io/environment" = "prod"
  }
}

# При добавлении count сохраняется исходный адрес ресурса порта dev в состоянии Terraform.
moved {
  from = openstack_networking_floatingip_v2.journal
  to   = openstack_networking_floatingip_v2.journal[0]
}
