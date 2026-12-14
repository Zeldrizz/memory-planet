resource "helm_release" "monitoring" {
  name             = "monitoring"
  repository       = "https://prometheus-community.github.io/helm-charts"
  chart            = "kube-prometheus-stack"
  version          = "94.5.0"
  namespace        = "monitoring"
  create_namespace = false
  wait             = true
  wait_for_jobs    = true
  timeout          = 900
  values = [
    file("${path.module}/${var.monitoring_values_file}"),
    file("${path.module}/apiserver-rules.yaml"),
  ]

  lifecycle {
    precondition {
      condition     = var.monitoring_values_file == "monitoring-values-${var.environment}.yaml"
      error_message = "Выбранный файл мониторинга должен соответствовать окружению."
    }
  }

  depends_on = [helm_release.foundation]

}
