bucket                      = "memoryplanet-terraform-state"
key                         = "prod/terraform.tfstate"
region                      = "ru-1"
endpoints                   = { s3 = "https://s3.ru-1.storage.selcloud.ru" }
use_lockfile                = true
use_path_style              = true
skip_region_validation      = true
skip_credentials_validation = true
skip_requesting_account_id  = true
skip_metadata_api_check     = true
skip_s3_checksum            = true
