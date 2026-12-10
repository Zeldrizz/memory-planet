resource "openstack_networking_network_v2" "cluster" {
  name           = "memoryplanet-${var.environment}"
  admin_state_up = true
}

resource "openstack_networking_subnet_v2" "workers" {
  name            = "memoryplanet-${var.environment}-workers"
  network_id      = openstack_networking_network_v2.cluster.id
  cidr            = var.network_cidr
  ip_version      = 4
  enable_dhcp     = true
  dns_nameservers = ["188.93.16.19", "188.93.17.19"]
}

data "openstack_networking_network_v2" "external" {
  external = true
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
