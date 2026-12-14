# Первая копия журнала prod находится вне всех зон приложения в ru-6.
# Эта ВМ выделена одной реплике. Вторая копия остаётся в MKS региона ru-1.
provider "openstack" {
  alias       = "journal_offsite"
  auth_url    = "https://cloud.api.selcloud.ru/identity/v3/"
  domain_name = var.cloud_account
  user_name   = var.cloud_username
  password    = var.cloud_password
  tenant_id   = var.project_id
  region      = "ru-8"
}

locals {
  offsite_journal = var.environment == "prod"
  offsite_name    = "memoryplanet-prod-journal"
}

data "openstack_networking_network_v2" "journal_offsite_external" {
  count    = local.offsite_journal ? 1 : 0
  provider = openstack.journal_offsite
  external = true
}

resource "openstack_networking_network_v2" "journal_offsite" {
  count          = local.offsite_journal ? 1 : 0
  provider       = openstack.journal_offsite
  name           = local.offsite_name
  admin_state_up = true
}

resource "openstack_networking_subnet_v2" "journal_offsite" {
  count           = local.offsite_journal ? 1 : 0
  provider        = openstack.journal_offsite
  name            = local.offsite_name
  network_id      = openstack_networking_network_v2.journal_offsite[0].id
  cidr            = "10.88.0.0/24"
  ip_version      = 4
  enable_dhcp     = true
  dns_nameservers = ["188.93.16.19", "188.93.17.19"]
}

resource "openstack_networking_router_v2" "journal_offsite" {
  count               = local.offsite_journal ? 1 : 0
  provider            = openstack.journal_offsite
  name                = local.offsite_name
  external_network_id = data.openstack_networking_network_v2.journal_offsite_external[0].id
}

resource "openstack_networking_router_interface_v2" "journal_offsite" {
  count     = local.offsite_journal ? 1 : 0
  provider  = openstack.journal_offsite
  router_id = openstack_networking_router_v2.journal_offsite[0].id
  subnet_id = openstack_networking_subnet_v2.journal_offsite[0].id
}

resource "openstack_networking_secgroup_v2" "journal_offsite" {
  count       = local.offsite_journal ? 1 : 0
  provider    = openstack.journal_offsite
  name        = local.offsite_name
  description = "TLS журнала и необязательный SSH-доступ операторов"
}

resource "openstack_networking_secgroup_rule_v2" "journal_offsite_tls" {
  count             = local.offsite_journal ? 1 : 0
  provider          = openstack.journal_offsite
  security_group_id = openstack_networking_secgroup_v2.journal_offsite[0].id
  direction         = "ingress"
  ethertype         = "IPv4"
  protocol          = "tcp"
  port_range_min    = 443
  port_range_max    = 443
  remote_ip_prefix  = "0.0.0.0/0"
}

resource "openstack_networking_secgroup_rule_v2" "journal_offsite_ssh" {
  for_each          = local.offsite_journal ? var.journal_offsite_admin_cidrs : toset([])
  provider          = openstack.journal_offsite
  security_group_id = openstack_networking_secgroup_v2.journal_offsite[0].id
  direction         = "ingress"
  ethertype         = "IPv4"
  protocol          = "tcp"
  port_range_min    = 22
  port_range_max    = 22
  remote_ip_prefix  = each.key
}

resource "openstack_networking_port_v2" "journal_offsite" {
  count              = local.offsite_journal ? 1 : 0
  provider           = openstack.journal_offsite
  name               = local.offsite_name
  network_id         = openstack_networking_network_v2.journal_offsite[0].id
  security_group_ids = [openstack_networking_secgroup_v2.journal_offsite[0].id]
  fixed_ip { subnet_id = openstack_networking_subnet_v2.journal_offsite[0].id }
}

resource "openstack_compute_flavor_v2" "journal_offsite" {
  count     = local.offsite_journal ? 1 : 0
  provider  = openstack.journal_offsite
  name      = local.offsite_name
  vcpus     = 8
  ram       = 32768
  disk      = 0
  is_public = false
}

resource "openstack_blockstorage_volume_v3" "journal_offsite" {
  count             = local.offsite_journal ? 1 : 0
  provider          = openstack.journal_offsite
  name              = "${local.offsite_name}-data"
  availability_zone = "ru-8a"
  volume_type       = "fast.ru-8a"
  size              = 8192
  lifecycle { prevent_destroy = true }
}

resource "openstack_compute_instance_v2" "journal_offsite" {
  count             = local.offsite_journal ? 1 : 0
  provider          = openstack.journal_offsite
  name              = local.offsite_name
  availability_zone = "ru-8a"
  flavor_id         = openstack_compute_flavor_v2.journal_offsite[0].id
  key_pair          = var.journal_offsite_admin_keypair == "" ? null : var.journal_offsite_admin_keypair
  network { port = openstack_networking_port_v2.journal_offsite[0].id }
  block_device {
    uuid                  = var.journal_offsite_image_id
    source_type           = "image"
    destination_type      = "volume"
    volume_type           = "fast.ru-8a"
    volume_size           = 50
    boot_index            = 0
    delete_on_termination = true
  }
  user_data  = <<-CLOUDINIT
    #cloud-config
    package_update: true
    packages:
      - docker.io
    write_files:
      - path: /etc/systemd/system/memoryplanet-journal.service
        permissions: '0644'
        encoding: b64
        content: ${filebase64("${path.module}/../../deploy/journal-offsite/journal.service")}
  CLOUDINIT
  depends_on = [openstack_networking_router_interface_v2.journal_offsite]
  lifecycle {
    precondition {
      condition     = can(regex("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$", var.journal_offsite_image_id))
      error_message = "Для prod нужно указать UUID поддерживаемого cloud-init образа в ru-8."
    }
  }
}

resource "openstack_compute_volume_attach_v2" "journal_offsite" {
  count       = local.offsite_journal ? 1 : 0
  provider    = openstack.journal_offsite
  instance_id = openstack_compute_instance_v2.journal_offsite[0].id
  volume_id   = openstack_blockstorage_volume_v3.journal_offsite[0].id
}

resource "openstack_networking_floatingip_v2" "journal_offsite" {
  count    = local.offsite_journal ? 1 : 0
  provider = openstack.journal_offsite
  pool     = data.openstack_networking_network_v2.journal_offsite_external[0].name
  port_id  = openstack_networking_port_v2.journal_offsite[0].id
}

output "journal_offsite" {
  description = "Адрес и постоянный том файловой реплики, расположенной вне всех зон ru-6."
  value = local.offsite_journal ? {
    address   = openstack_networking_floatingip_v2.journal_offsite[0].address
    volume_id = openstack_blockstorage_volume_v3.journal_offsite[0].id
    region    = "ru-8"
    zone      = "ru-8a"
  } : null
}
