resource "helm_release" "istio_base" {
  name             = "istio-base"
  repository       = "https://blob.istio.io/istio-release/charts"
  chart            = "base"
  version          = "1.32.1"
  namespace        = "istio-system"
  create_namespace = false
  wait             = true
  timeout          = 600

  depends_on = [helm_release.foundation]
}

resource "helm_release" "istio_cni" {
  name       = "istio-cni"
  repository = "https://blob.istio.io/istio-release/charts"
  chart      = "cni"
  version    = "1.32.1"
  namespace  = helm_release.istio_base.namespace
  wait       = true
  timeout    = 600
  values = [yamlencode({
    resources = {
      requests = { cpu = "100m", memory = "128Mi" }
      limits   = { cpu = "500m", memory = "512Mi" }
    }
  })]

  depends_on = [helm_release.istio_base]
}

resource "helm_release" "istiod" {
  name       = "istiod"
  repository = "https://blob.istio.io/istio-release/charts"
  chart      = "istiod"
  version    = "1.32.1"
  namespace  = helm_release.istio_base.namespace
  wait       = true
  timeout    = 600
  values     = [file("${path.module}/istiod-values-${var.environment}.yaml")]

  depends_on = [helm_release.istio_base, helm_release.istio_cni]
}

resource "helm_release" "gateway" {
  name             = "istio-ingressgateway"
  repository       = "https://blob.istio.io/istio-release/charts"
  chart            = "gateway"
  version          = "1.32.1"
  namespace        = "istio-ingress"
  create_namespace = false
  wait             = true
  timeout          = 600
  values = [
    file("${path.module}/gateway-values-${var.environment}.yaml"),
    yamlencode({ service = { loadBalancerIP = var.ingress_ip } })
  ]

  depends_on = [helm_release.istiod]
}

resource "helm_release" "ingress_endpoints" {
  count     = var.environment == "prod" ? 1 : 0
  name      = "memoryplanet-ingress-endpoints"
  chart     = "${path.module}/../../deploy/charts/ingress-endpoints"
  namespace = helm_release.gateway.namespace
  wait      = true
  timeout   = 1800

  values = [
    file("${path.module}/gateway-values-prod.yaml"),
    file("${path.module}/../../deploy/charts/ingress-endpoints/values-prod.yaml"),
    yamlencode({ addresses = var.additional_ingress_ips })
  ]
  depends_on = [helm_release.gateway]
}
