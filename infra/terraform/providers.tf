provider "selectel" {
  domain_name = var.cloud_account
  username    = var.cloud_username
  password    = var.cloud_password
  auth_url    = "https://cloud.api.selcloud.ru/identity/v3/"
  auth_region = var.region
}

provider "openstack" {
  auth_url    = "https://cloud.api.selcloud.ru/identity/v3/"
  domain_name = var.cloud_account
  user_name   = var.cloud_username
  password    = var.cloud_password
  tenant_id   = var.project_id
  region      = var.region
}

# Провайдер AWS используется только как клиент совместимого S3 API Selectel.
provider "aws" {
  alias                       = "primary"
  region                      = "ru-6"
  access_key                  = var.s3_access_key
  secret_key                  = var.s3_secret_key
  s3_use_path_style           = true
  skip_credentials_validation = true
  skip_region_validation      = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true

  endpoints {
    s3 = "https://s3.ru-6.storage.selcloud.ru"
  }
}

provider "aws" {
  alias                       = "backup"
  region                      = "ru-1"
  access_key                  = var.s3_access_key
  secret_key                  = var.s3_secret_key
  s3_use_path_style           = true
  skip_credentials_validation = true
  skip_region_validation      = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true

  endpoints {
    s3 = "https://s3.ru-1.storage.selcloud.ru"
  }
}
