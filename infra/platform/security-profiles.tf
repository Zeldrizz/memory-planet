resource "helm_release" "security_profiles" {
  name      = "memoryplanet-security-profiles"
  chart     = "${path.module}/../../deploy/charts/security-profiles"
  namespace = "istio-system"
  wait      = true
  timeout   = 600
  values = [
    file("${path.module}/../../deploy/charts/security-profiles/values-${var.environment}.yaml"),
    yamlencode({
      image            = { repository = local.image_repositories["security-profiles"], tag = var.image_tag }
      imagePullSecrets = local.image_pull_secrets
    })
  ]

  depends_on = [helm_release.foundation]
}
