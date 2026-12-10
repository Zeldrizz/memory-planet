variable "regional_kubeconfig_path" {
  description = "Закрытый kubeconfig отдельного кластера ru-1."
  type        = string
}

variable "regional_kube_context" {
  description = "Явный контекст кластера ru-1; не совпадает с основным."
  type        = string
  validation {
    condition     = var.regional_kube_context != "" && var.regional_kube_context != var.kube_context
    error_message = "Региональной реплике нужен отдельный контекст Kubernetes."
  }
}

variable "journal_ingress_ip" {
  description = "Выделенный cloud-слоем IPv4 балансировщика журнала ru-6."
  type        = string
  default     = ""
  validation {
    condition     = var.journal_ingress_ip == "" || can(cidrnetmask("${var.journal_ingress_ip}/32"))
    error_message = "Укажите IPv4 журнала ru-6."
  }
}

variable "regional_journal_ingress_ip" {
  description = "Выделенный cloud-слоем IPv4 балансировщика журнала ru-1."
  type        = string
  default     = ""
  validation {
    condition     = var.regional_journal_ingress_ip == "" || can(cidrnetmask("${var.regional_journal_ingress_ip}/32"))
    error_message = "Укажите IPv4 журнала ru-1."
  }
}
