resource "selectel_mks_nodegroup_v1" "workers" {
  for_each = local.groups

  cluster_id                   = selectel_mks_cluster_v1.application.id
  project_id                   = var.project_id
  region                       = var.region
  availability_zone            = each.value.zone
  nodes_count                  = each.value.count
  cpus                         = each.value.cpus
  ram_mb                       = each.value.memory_mb
  volume_gb                    = each.value.boot_disk_gb
  volume_type                  = "${var.boot_volume_type}.${each.value.zone}"
  install_nvidia_device_plugin = false
  preemptible                  = false
  enable_autoscale             = false
  affinity_policy              = "soft-anti-affinity"

  labels = {
    "memoryplanet.io/pool"        = each.value.pool
    "memoryplanet.io/workload"    = each.value.workload
    "memoryplanet.io/environment" = var.environment
  }
}
