resource "helm_release" "postgresql_operator" {
  name             = "cloudnative-pg"
  repository       = "https://cloudnative-pg.github.io/charts"
  chart            = "cloudnative-pg"
  version          = "0.29.2"
  namespace        = "database-system"
  create_namespace = false
  wait             = true
  timeout          = 600
  values           = [file("${path.module}/postgresql-values-${var.environment}.yaml")]

  depends_on = [helm_release.foundation]

}
