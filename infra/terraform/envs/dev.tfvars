project_id       = "00000000000000000000000000000000"
environment      = "dev"
region           = "ru-6"
zones            = ["ru-6b"]
kubernetes_minor = "1.36"
network_cidr     = "10.60.0.0/20"

node_groups = {
  application = {
    nodes_per_zone = 1
    cpus           = 8
    memory_mb      = 32768
    boot_disk_gb   = 100
    workload       = "application"
  }
  data = {
    nodes_per_zone = 1
    cpus           = 8
    memory_mb      = 32768
    boot_disk_gb   = 100
    workload       = "data"
  }
}

bucket_prefix = "memoryplanet-project"

regional_network_cidr = "10.80.0.0/20"

regional_node_group = { nodes_count = 2, cpus = 2, memory_mb = 8192, boot_disk_gb = 50 }
