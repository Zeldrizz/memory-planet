# Контроллер работает только в основном кластере каждого окружения.
resource "helm_release" "argocd" {
  name          = "argocd"
  repository    = "https://argoproj.github.io/argo-helm"
  chart         = "argo-cd"
  version       = "10.20.9"
  namespace     = "argocd"
  wait          = true
  wait_for_jobs = true
  timeout       = 900
  values        = [file("${path.module}/argocd-values.yaml")]

  depends_on = [helm_release.foundation]
}

# При переходе со старого состояния Terraform забывает релиз без helm uninstall.
removed {
  from = helm_release.application
  lifecycle {
    destroy = false
  }
}

removed {
  from = helm_release.database_bootstrap
  lifecycle {
    destroy = false
  }
}

removed {
  from = helm_release.witness_bootstrap
  lifecycle {
    destroy = false
  }
}

removed {
  from = helm_release.geodata_bootstrap
  lifecycle {
    destroy = false
  }
}

removed {
  from = helm_release.cors_bootstrap
  lifecycle {
    destroy = false
  }
}

removed {
  from = helm_release.journey_prober
  lifecycle {
    destroy = false
  }
}
