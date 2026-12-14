provider "selectel" {
  alias       = "regional"
  domain_name = var.cloud_account
  username    = var.cloud_username
  password    = var.cloud_password
  auth_url    = "https://cloud.api.selcloud.ru/identity/v3/"
  auth_region = "ru-1"
}

provider "openstack" {
  alias       = "regional"
  auth_url    = "https://cloud.api.selcloud.ru/identity/v3/"
  domain_name = var.cloud_account
  user_name   = var.cloud_username
  password    = var.cloud_password
  tenant_id   = var.project_id
  region      = "ru-1"
}
