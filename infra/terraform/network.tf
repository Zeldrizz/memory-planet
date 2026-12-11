resource "openstack_networking_network_v2" "cluster" {
  name           = "memoryplanet-${var.environment}"
  admin_state_up = true
}

resource "openstack_networking_subnet_v2" "workers" {
  name            = "memoryplanet-${var.environment}-workers"
  network_id      = openstack_networking_network_v2.cluster.id
  cidr            = var.network_cidr
  ip_version      = 4
  enable_dhcp     = false
  dns_nameservers = ["188.93.16.19", "188.93.17.19"]
}

data "openstack_networking_network_v2" "external" {
  external = true
  name     = "external-network"
}

resource "openstack_networking_router_v2" "cluster" {
  name                = "memoryplanet-${var.environment}"
  external_network_id = data.openstack_networking_network_v2.external.id
}

resource "openstack_networking_router_interface_v2" "workers" {
  router_id = openstack_networking_router_v2.cluster.id
  subnet_id = openstack_networking_subnet_v2.workers.id
}

resource "openstack_networking_floatingip_v2" "ingress" {
  pool        = data.openstack_networking_network_v2.external.name
  description = "Публичный адрес Istio ingress memoryplanet-${var.environment}"
}

resource "openstack_networking_floatingip_v2" "ingress_extra" {
  for_each    = toset([for index in range(var.additional_ingress_count) : format("%02d", index + 1)])
  pool        = data.openstack_networking_network_v2.external.name
  description = "Публичный адрес входа ${each.key} Memory Planet ${var.environment}"

  lifecycle {
    precondition {
      condition     = var.environment == "prod"
      error_message = "Дополнительные входы предусмотрены только в prod."
    }
  }
}

locals {
  ingress_endpoints = merge(
    { "00" = openstack_networking_floatingip_v2.ingress.address },
    { for key, address in openstack_networking_floatingip_v2.ingress_extra : key => address.address }
  )
}
