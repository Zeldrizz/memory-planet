provider "helm" {
  kubernetes = {
    config_path    = pathexpand(var.kubeconfig_path)
    config_context = var.kube_context
  }
}

provider "helm" {
  alias = "regional"
  kubernetes = {
    config_path    = pathexpand(var.regional_kubeconfig_path)
    config_context = var.regional_kube_context
  }
}
