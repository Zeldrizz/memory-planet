data "selectel_mks_kube_versions_v1" "available" {
  project_id = var.project_id
  region     = var.region
}

locals {
  supported_patches = [
    for version in data.selectel_mks_kube_versions_v1.available.versions :
    tonumber(split(".", version)[2]) if startswith(version, "${var.kubernetes_minor}.")
  ]
  kubernetes_version = length(local.supported_patches) > 0 ? "${var.kubernetes_minor}.${max(local.supported_patches...)}" : null

}

resource "selectel_mks_cluster_v1" "application" {
  name                              = "memoryplanet-${var.environment}"
  project_id                        = var.project_id
  region                            = var.region
  kube_version                      = local.kubernetes_version
  cluster_type                      = var.environment == "prod" ? "HIGH_AVAILABILITY_MULTI_AZ" : "BASIC"
  cni_type                          = "CALICO"
  private_kube_api                  = true
  network_id                        = openstack_networking_network_v2.cluster.id
  subnet_id                         = openstack_networking_subnet_v2.workers.id
  enable_autorepair                 = true
  enable_patch_version_auto_upgrade = false
  maintenance_window_start          = "01:00:00"

  depends_on = [openstack_networking_router_interface_v2.workers, openstack_networking_subnet_route_v2.storage_primary]

  lifecycle {
    precondition {
      condition     = length(local.supported_patches) > 0
      error_message = "В API MKS нет доступного патча выбранной ветки Kubernetes."
    }
    precondition {
      condition     = length(local.groups) <= 100
      error_message = "В одном проекте и пуле Selectel допускается до 100 групп MKS."
    }
    precondition {
      condition     = var.environment != "prod" || length(var.zones) == 3
      error_message = "Отказоустойчивый prod требует трёх сегментов ru-6."
    }
  }
}

