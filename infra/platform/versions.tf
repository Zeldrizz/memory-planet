terraform {
  required_version = ">= 1.17.3, < 2.0.0"

  required_providers {
    helm = {
      source  = "hashicorp/helm"
      version = "~> 3.1.1"
    }
  }

  backend "s3" {}
}
