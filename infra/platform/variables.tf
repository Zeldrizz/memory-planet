variable "environment" {
  type        = string
  description = "Окружение dev или prod."

  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "Допустимы dev и prod."
  }
}

variable "kubeconfig_path" {
  description = "Путь к локальному kubeconfig. Сам файл не хранится в Git."
  type        = string
}

variable "kube_context" {
  description = "Контекст выбранного кластера."
  type        = string
}

variable "monitoring_values_file" {
  description = "Файл настроек мониторинга в каталоге infra/platform."
  type        = string

  validation {
    condition     = contains(["monitoring-values-dev.yaml", "monitoring-values-prod.yaml"], var.monitoring_values_file)
    error_message = "Нужно выбрать файл соответствующего окружения."
  }
}

variable "ingress_ip" {
  description = "Плавающий IP из terraform output -raw ingress_ip."
  type        = string

  validation {
    condition     = can(cidrhost("${var.ingress_ip}/32", 0))
    error_message = "Нужно указать IPv4, выделенный Terraform для входного шлюза."
  }
}

variable "deploy_workloads" {
  description = "Разрешает запустить хранилища после установки базовых компонентов и загрузки Secret."
  type        = bool
  default     = false
}

variable "bootstrap_revision" {
  description = "Версия подготовки: изменяется вместе с конфигурацией миграций или именами подключаемых Secret."
  type        = string
  default     = "initial"

  validation {
    condition     = can(regex("^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$", var.bootstrap_revision))
    error_message = "Нужно указать непустую версию подготовки без пробелов."
  }
}

variable "recovery_epoch" {
  description = "Стабильная эпоха SQL и событий из закрытого bootstrap. Пустое значение использует профиль окружения для проверки конфигурации."
  type        = string
  default     = ""

  validation {
    condition = var.recovery_epoch == "" || (
      can(regex("^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$", var.recovery_epoch)) &&
      var.recovery_epoch != "00000000-0000-0000-0000-000000000000"
    )
    error_message = "Нужно указать канонический ненулевой UUID эпохи bootstrap."
  }
}

variable "initialize_placement" {
  description = "Первичное размещение корзин допускается только при запуске пустого окружения с фиксированным коммитом."
  type        = bool
  default     = false

  validation {
    condition     = !var.initialize_placement || var.gitops_revision == "" || can(regex("^[0-9a-f]{40}$", var.gitops_revision))
    error_message = "Для начального размещения нужно указать SHA коммита. Перед переходом на ветку нужно выключить initialize_placement."
  }
}

variable "geodata_url" {
  description = "HTTPS-адрес зафиксированного архива cities500.zip. Допустимо собственное зеркало той же версии."
  type        = string
  default     = "https://download.geonames.org/export/dump/cities500.zip"

  validation {
    condition     = can(regex("^https://[^/@#]+(/[^#]*)?$", var.geodata_url))
    error_message = "Нужно указать HTTPS-адрес без учётных данных и фрагмента."
  }
}

variable "geodata_sha256" {
  description = "SHA256 выбранного архива. Подготовка и Discovery должны использовать одно значение."
  type        = string
  default     = "75f912ddb8d04f9d3d053523b2878ee7c3cb161a3b6884469ea059636b37b37c"

  validation {
    condition     = can(regex("^[a-f0-9]{64}$", var.geodata_sha256))
    error_message = "SHA256 должен состоять из 64 шестнадцатеричных символов в нижнем регистре."
  }
}

variable "image_registry" {
  description = "Реестр и пространство имен собственных образов. Учетные данные хранятся в Kubernetes Secret."
  type        = string
  default     = "ghcr.io/zeldrizz"
  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.:-]*(/[a-z0-9_.-]+)*$", var.image_registry))
    error_message = "Нужно указать реестр без схемы URL, пробелов и завершающего слеша."
  }
}

variable "image_tag" {
  description = "Версия образов платформы. Для сервисов, миграций и пробера общий тег задаётся в Git."
  type        = string
  default     = "1.0.0"
  validation {
    condition     = can(regex("^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$", var.image_tag)) && !contains(["latest", "local"], var.image_tag)
    error_message = "Нужен тег конкретной версии выпуска. Теги latest и local запрещены."
  }
}

variable "image_pull_secrets" {
  description = "Имена Secret доступа к реестру. Эти Secret заранее создаются в memoryplanet-app, memoryplanet-data, monitoring и istio-system."
  type        = list(string)
  default     = []
  validation {
    condition     = alltrue([for name in var.image_pull_secrets : can(regex("^[a-z0-9][a-z0-9.-]{0,62}$", name))])
    error_message = "Недопустимое имя Kubernetes Secret доступа к реестру."
  }
}

variable "public_hostname" {
  description = "Домен приложения. Пустое значение использует пример из профиля окружения. Перед развертыванием задается реальный домен."
  type        = string
  default     = ""
  validation {
    condition     = var.public_hostname == "" || (length(var.public_hostname) <= 253 && can(regex("^([a-z0-9]([a-z0-9-]*[a-z0-9])?\\.)+[a-z0-9]([a-z0-9-]*[a-z0-9])?$", var.public_hostname)))
    error_message = "Нужно указать DNS-имя без схемы, порта, пути или подстановочных знаков."
  }
}

variable "public_tls_secret" {
  description = "Secret с tls.crt и tls.key для выбранного домена в пространстве имен istio-ingress."
  type        = string
  default     = "memoryplanet-public-tls"
  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{0,62}$", var.public_tls_secret))
    error_message = "Недопустимое имя Secret публичного сертификата."
  }
}

variable "deploy_journey_prober" {
  description = "Включает пользовательские проверки после создания Secret с двумя подтверждёнными контрольными аккаунтами."
  type        = bool
  default     = false

  validation {
    condition     = !var.deploy_journey_prober || (var.deploy_workloads && var.gitops_revision != "" && !var.initialize_placement)
    error_message = "Пробер включается после первого выпуска и подготовки контрольных аккаунтов."
  }
}

variable "journey_config_secret" {
  description = "Secret в monitoring с prober.json: публичный HTTPS-origin, обычные аккаунты, S3-origin и независимый backup. Значения не передаются в Terraform."
  type        = string
  default     = "journey-control"
  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{0,62}$", var.journey_config_secret))
    error_message = "Нужно указать допустимое имя Secret конфигурации пробера."
  }
}

variable "backup_s3_endpoint" {
  description = "HTTPS endpoint регионального S3 для базовых копий и WAL."
  type        = string
  default     = ""
  validation {
    condition     = var.backup_s3_endpoint == "" || var.backup_s3_endpoint == "https://s3.ru-1.storage.selcloud.ru"
    error_message = "Резервные копии этого размещения используют S3 ru-1."
  }
}

variable "backup_s3_bucket" {
  description = "Имя бакета резервных копий из облачной конфигурации. Учетные данные хранятся отдельно в Secret."
  type        = string
  default     = ""
  validation {
    condition     = var.backup_s3_bucket == "" || can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.backup_s3_bucket))
    error_message = "Нужно указать допустимое имя бакета."
  }
}

variable "additional_ingress_ips" {
  description = "Публичные адреса входного пула из platform_network_inputs. Порядок задаёт имена Service."
  type        = list(string)
  default     = []

  validation {
    condition = var.environment == "dev" ? length(var.additional_ingress_ips) == 0 : (
      length(var.additional_ingress_ips) == 71 &&
      length(distinct(var.additional_ingress_ips)) == 71 &&
      !contains(var.additional_ingress_ips, var.ingress_ip) &&
      alltrue([for ip in var.additional_ingress_ips : can(cidrnetmask("${ip}/32"))])
    )
    error_message = "Prod требует 71 отдельный IPv4 сверх ingress_ip. В dev дополнительные адреса не используются."
  }
}

variable "private_s3_dns" {
  description = "Приватные IP S3 для CoreDNS рабочего кластера."
  type        = map(string)
  default     = {}

  validation {
    condition = length(var.private_s3_dns) == 0 || (
      var.environment == "prod" && length(var.private_s3_dns) == 2 &&
      alltrue([for host, address in var.private_s3_dns :
        contains(["s3.ru-6.storage.selcloud.ru", "s3.ru-1.storage.selcloud.ru"], host) &&
        can(cidrnetmask("${address}/32")) && can(regex("^(10\\.|172\\.(1[6-9]|2[0-9]|3[01])\\.|192\\.168\\.)", address))
      ])
    )
    error_message = "Для сервера CoreDNS требуются приватные IPv4 обоих S3 API."
  }
}

variable "regional_private_s3_dns" {
  description = "Приватный IP S3 для CoreDNS резервного кластера."
  type        = map(string)
  default     = {}

  validation {
    condition = length(var.private_s3_dns) == 0 ? length(var.regional_private_s3_dns) == 0 : (
      length(var.regional_private_s3_dns) == 1 &&
      lookup(var.regional_private_s3_dns, "s3.ru-1.storage.selcloud.ru", "") ==
      lookup(var.private_s3_dns, "s3.ru-1.storage.selcloud.ru", null)
    )
    error_message = "Резервный CoreDNS должен указывать на тот же S3 ru-1, что и основной."
  }
}

variable "gitops_repository" {
  description = "HTTPS-адрес Git-репозитория с чартом deploy/memoryplanet. Доступ к закрытому репозиторию настраивается в Argo CD."
  type        = string
  default     = "https://github.com/Zeldrizz/memory-planet.git"

  validation {
    condition     = can(regex("^https://[a-zA-Z0-9.-]+(:[0-9]+)?/[a-zA-Z0-9_.-]+(/[a-zA-Z0-9_.-]+)+$", var.gitops_repository))
    error_message = "Нужно указать адрес Git по HTTPS без учётных данных, параметров и подстановочных знаков."
  }
}

variable "gitops_revision" {
  description = "Полная ссылка на защищённую ветку выпуска или SHA коммита. Пустая строка оставляет приложение отключённым при подготовке платформы."
  type        = string
  default     = ""

  validation {
    condition = var.gitops_revision == "" || can(regex("^[0-9a-f]{40}$", var.gitops_revision)) || (
      can(regex("^refs/heads/[a-zA-Z0-9_-][a-zA-Z0-9._/-]*$", var.gitops_revision)) &&
      !can(regex("[.][.]|//|/[.]|[.]lock(/|$)|[./]$", var.gitops_revision))
    )
    error_message = "Нужно указать ветку в формате refs/heads/releases/dev или полный SHA коммита."
  }
}
