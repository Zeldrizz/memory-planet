variable "project_id" {
  description = "ID существующего проекта Selectel. Перед apply заменяется значением своего проекта."
  type        = string

  validation {
    condition     = can(regex("^[a-f0-9]{32}$|^[a-f0-9-]{36}$", var.project_id))
    error_message = "Нужно указать ID проекта Selectel."
  }
}

variable "environment" {
  description = "Окружение dev или prod."
  type        = string

  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "Допустимы dev и prod."
  }
}

variable "region" {
  description = "Мультизональный пул Selectel в Москве."
  type        = string
  default     = "ru-6"

  validation {
    condition     = var.region == "ru-6"
    error_message = "Эта конфигурация рассчитана для пула ru-6."
  }
}

variable "zones" {
  description = "Сегменты пула. В prod используются три разные зоны доступности."
  type        = set(string)

  validation {
    condition     = length(var.zones) > 0 && length(setsubtract(var.zones, ["ru-6a", "ru-6b", "ru-6c"])) == 0
    error_message = "Поддерживаются ru-6a, ru-6b и ru-6c."
  }
}

variable "kubernetes_minor" {
  description = "Ветка Kubernetes. Доступный патч выбирается из API MKS при планировании."
  type        = string

  validation {
    condition     = var.kubernetes_minor == "1.36"
    error_message = "Манифесты проверены для Kubernetes 1.36."
  }
}

variable "boot_volume_type" {
  description = "Тип системного диска MKS в ru-6: SSD Быстрый v2."
  type        = string
  default     = "fast2"

  validation {
    condition     = var.boot_volume_type == "fast2"
    error_message = "Для системных дисков выбран доступный в ru-6 тип fast2."
  }
}

variable "network_cidr" {
  description = "Общая приватная подсеть worker-нод в мультизональном пуле OpenStack."
  type        = string

  validation {
    condition     = can(cidrnetmask(var.network_cidr))
    error_message = "Нужно указать корректный IPv4 CIDR."
  }
}

variable "node_groups" {
  description = "Группы фиксированного размера. Количество задаётся на каждую зону."
  type = map(object({
    nodes_per_zone = number
    cpus           = number
    memory_mb      = number
    boot_disk_gb   = number
    workload       = string
  }))

  validation {
    condition = alltrue([
      for group in values(var.node_groups) :
      group.nodes_per_zone >= 1 && group.nodes_per_zone == floor(group.nodes_per_zone) &&
      group.cpus >= 2 && group.cpus <= 32 && group.memory_mb >= group.cpus * 2048 &&
      group.boot_disk_gb >= 20
    ])
    error_message = "Размеры групп и нод должны соответствовать конфигурациям MKS ru-6."
  }
}

variable "cloud_account" {
  description = "Номер аккаунта Selectel, задаётся через TF_VAR_cloud_account."
  type        = string
  sensitive   = true
}

variable "cloud_username" {
  description = "Имя сервисного пользователя, задаётся через TF_VAR_cloud_username."
  type        = string
  sensitive   = true
}

variable "cloud_password" {
  description = "Пароль сервисного пользователя, задаётся через TF_VAR_cloud_password."
  type        = string
  sensitive   = true
}

variable "s3_access_key" {
  description = "Ключ S3 Selectel с правами управления бакетами проекта."
  type        = string
  sensitive   = true
}

variable "s3_secret_key" {
  description = "Секрет S3 Selectel. Передаётся через TF_VAR_s3_secret_key."
  type        = string
  sensitive   = true
}

variable "bucket_prefix" {
  description = "Глобально уникальный префикс бакетов проекта."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,35}$", var.bucket_prefix))
    error_message = "Префикс должен состоять из строчных латинских букв, цифр и дефиса."
  }
}

variable "additional_ingress_count" {
  description = "Количество публичных входов сверх первого. В prod используется 72 адреса."
  type        = number
  default     = 0

  validation {
    condition     = contains([0, 71], var.additional_ingress_count)
    error_message = "Нужно задать 0 дополнительных адресов для dev или 71 для prod."
  }
}

variable "public_dns" {
  description = "Публикация входов в существующей зоне Route 53 после проверки HTTPS."
  type = object({
    zone_id                  = string
    host                     = string
    profile                  = string
    workload_ports_confirmed = bool
  })
  default = null

  validation {
    condition = var.public_dns == null ? true : (
      var.environment == "prod" && var.additional_ingress_count == 71 &&
      var.public_dns.workload_ports_confirmed && var.storage_network != null &&
      can(regex("^Z[A-Z0-9]+$", var.public_dns.zone_id)) &&
      can(regex("^[a-z0-9-]+(\\.[a-z0-9-]+)+$", var.public_dns.host)) &&
      trimspace(var.public_dns.profile) != ""
    )
    error_message = "Для публикации нужно указать зону и профиль AWS, подтвердить сетевые порты и задать частный маршрут до S3."
  }
}
