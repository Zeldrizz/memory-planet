output "cluster_id" {
  description = "ID MKS для получения kubeconfig через Selectel."
  value       = selectel_mks_cluster_v1.application.id
}

output "network_id" {
  value = openstack_networking_network_v2.cluster.id
}

output "subnet_id" {
  value = openstack_networking_subnet_v2.workers.id
}

output "ingress_ip" {
  description = "Передаётся в infra/platform через ingress_ip."
  value       = openstack_networking_floatingip_v2.ingress.address
}

output "node_groups" {
  value = { for name, group in local.groups : name => {
    nodes = group.count
    cpus  = group.cpus
    ram   = group.memory_mb
    zone  = group.zone
  } }
}

output "kubernetes_version" {
  description = "Патч выбранной ветки из актуального списка MKS."
  value       = local.kubernetes_version
}

output "public_ingress_endpoints" {
  description = "Адреса HTTPS, опубликованные входным пулом."
  value       = local.ingress_endpoints
}
