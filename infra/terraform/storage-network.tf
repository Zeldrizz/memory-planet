locals {
  private_s3_dns = var.storage_network == null ? {} : {
    "s3.ru-6.storage.selcloud.ru" = var.storage_network.origin_ipv4
    "s3.ru-1.storage.selcloud.ru" = var.storage_network.backup_ipv4
  }
  private_s3_dns_regional = var.storage_network == null ? {} : {
    "s3.ru-1.storage.selcloud.ru" = var.storage_network.backup_ipv4
  }
}

resource "openstack_networking_subnet_route_v2" "storage_primary" {
  for_each         = local.private_s3_dns
  subnet_id        = openstack_networking_subnet_v2.workers.id
  destination_cidr = "${each.value}/32"
  next_hop         = var.storage_network.primary_gateway
}

resource "openstack_networking_subnet_route_v2" "storage_regional" {
  provider         = openstack.regional
  for_each         = local.private_s3_dns_regional
  subnet_id        = openstack_networking_subnet_v2.regional.id
  destination_cidr = "${each.value}/32"
  next_hop         = var.storage_network.regional_gateway
}
