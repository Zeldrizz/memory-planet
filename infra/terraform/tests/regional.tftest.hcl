mock_provider "selectel" {
  mock_data "selectel_mks_kube_versions_v1" { defaults = { versions = ["1.36.2", "1.36.4"] } }
}
mock_provider "selectel" {
  alias = "regional"
  mock_data "selectel_mks_kube_versions_v1" { defaults = { versions = ["1.36.1", "1.36.3"] } }
}
mock_provider "openstack" {}
mock_provider "openstack" { alias = "regional" }
mock_provider "aws" { alias = "primary" }
mock_provider "aws" { alias = "backup" }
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
  # Optional non-computed query attributes cannot be populated by provider
  # mocks. Scope these plans to the two real cluster/network dependency graphs;
  # floating-IP and bucket API behavior remains an independent cloud check.
  plan_options {
    target = [selectel_mks_cluster_v1.application, selectel_mks_nodegroup_v1.regional]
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
    error_message = "Regional resources must use their own API version catalogue and supported disk type."
  }
}
run "production_secondary_is_not_multi_az" {
  command = plan
  # Optional non-computed query attributes cannot be populated by provider
  # mocks. Scope these plans to the two real cluster/network dependency graphs;
  # floating-IP and bucket API behavior remains an independent cloud check.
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
    error_message = "Production needs independent regional copies without inventing ru-1 availability zones."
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
    error_message = "The isolated recovery requires 48 workers across four supported groups."
  }
}
