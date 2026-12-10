terraform {
  required_version = ">= 1.17.3, < 2.0.0"

  required_providers {
    selectel = {
      source  = "selectel/selectel"
      version = "~> 8.6.0"
    }
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.8.0"
    }
    openstack = {
      source  = "terraform-provider-openstack/openstack"
      version = "~> 3.4.0"
    }
  }

  backend "s3" {}
}
