project_id       = "00000000000000000000000000000000"
environment      = "prod"
region           = "ru-6"
zones            = ["ru-6a", "ru-6b", "ru-6c"]
kubernetes_minor = "1.36"
network_cidr     = "10.64.0.0/16"

additional_ingress_count = 71

node_groups = {
  edge = {
    nodes_per_zone = 37
    cpus           = 4
    memory_mb      = 16384
    boot_disk_gb   = 50
    workload       = "edge"
  }
  cache = {
    nodes_per_zone = 37
    cpus           = 8
    memory_mb      = 49152
    boot_disk_gb   = 50
    workload       = "cache"
  }
  memories-db = {
    nodes_per_zone = 65
    cpus           = 8
    memory_mb      = 32768
    boot_disk_gb   = 100
    workload       = "memories-db"
  }
  memories-pooler = {
    nodes_per_zone = 65
    cpus           = 4
    memory_mb      = 16384
    boot_disk_gb   = 50
    workload       = "memories-pooler"
  }
  application = {
    nodes_per_zone = 78
    cpus           = 32
    memory_mb      = 131072
    boot_disk_gb   = 150
    workload       = "application"
  }
  data = {
    nodes_per_zone = 46
    cpus           = 32
    memory_mb      = 131072
    boot_disk_gb   = 100
    workload       = "data"
  }
}

bucket_prefix = "memoryplanet-project"

regional_network_cidr = "10.84.0.0/20"

regional_node_group = { nodes_count = 2, cpus = 8, memory_mb = 32768, boot_disk_gb = 50 }

media_bucket_slots = 8
map_origin_slots   = 64
