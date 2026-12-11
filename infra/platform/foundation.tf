resource "helm_release" "foundation" {
  name      = "memoryplanet-foundation"
  chart     = "${path.module}/../../deploy/charts/foundation"
  namespace = "kube-system"
  wait      = true
  timeout   = 300
  values = [
    file("${path.module}/../../deploy/charts/foundation/values-${var.environment}.yaml"),
    yamlencode({ privateS3DNS = var.private_s3_dns })
  ]
}
