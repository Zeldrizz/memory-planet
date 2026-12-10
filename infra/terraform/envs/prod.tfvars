project_id       = "00000000000000000000000000000000"
environment      = "prod"
region           = "ru-6"
zones            = ["ru-6a", "ru-6b", "ru-6c"]
kubernetes_minor = "1.36"
network_cidr     = "10.64.0.0/16"

node_groups = {
  application = {
    nodes_per_zone = 30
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
