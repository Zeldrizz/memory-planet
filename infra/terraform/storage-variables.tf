variable "s3_user_ids" {
  description = "ID отдельных служебных пользователей Selectel. Пароли и S3-ключи в этот объект не входят."
  type = object({
    manager            = string
    media              = string
    cors               = string
    postgres_backup    = string
    witness_runtime    = string
    witness_control    = string
    annual_writer      = string
    recovery           = string
    replication_writer = string
  })
  default = null
  validation {
    condition = var.s3_user_ids == null ? true : (
      alltrue([for identity in values(var.s3_user_ids) : can(regex("^[a-f0-9]{32}$", identity)) && identity != "00000000000000000000000000000000"]) &&
      length(toset(values(var.s3_user_ids))) == 9
    )
    error_message = "Нужны девять разных ненулевых ID служебных пользователей Selectel, по 32 строчных hex-символа."
  }
}

variable "journal_ledger_id" {
  description = "Неизменяемый UUID журнала из закрытых входных параметров первоначального выпуска. Ограничивает права S3 его префиксом."
  type        = string
  default     = ""
  validation {
    condition = var.journal_ledger_id == "" || (
      can(regex("^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$", var.journal_ledger_id)) &&
      var.journal_ledger_id != "00000000-0000-0000-0000-000000000000"
    )
    error_message = "Нужно указать канонический ненулевой UUID журнала."
  }
}

variable "object_replica_id" {
  description = "Стабильный UUID теплой копии файлов; совпадает с replication.id первоначального выпуска."
  type        = string
  default     = ""
  validation {
    condition     = var.object_replica_id == "" || (can(regex("^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$", var.object_replica_id)) && var.object_replica_id != "00000000-0000-0000-0000-000000000000")
    error_message = "Нужен канонический ненулевой UUID резервной копии."
  }
}

variable "fence_source_storage" {
  description = "После подтверждения копий закрыть запись старых рабочих ролей в исходные бакеты и бакет тёплой копии."
  type        = bool
  default     = false
}

variable "map_origin_users" {
  description = "Отдельные ID Selectel для загрузки открытых карт и чтения со стороны CDN. Без этого объекта бакет карты не создаётся."
  type = object({
    publisher = string
    cdn       = string
  })
  default = null

  validation {
    condition = var.map_origin_users == null ? true : (
      length(toset(values(var.map_origin_users))) == 2 &&
      alltrue([for identity in values(var.map_origin_users) :
        can(regex("^[0-9a-f]{32}$", identity)) && identity != "00000000000000000000000000000000"
      ])
    )
    error_message = "Нужно указать два разных ненулевых ID служебных пользователей Selectel."
  }
}

variable "map_cdn_domain" {
  description = "Публичный домен отдельного ресурса Selectel CDN, который раздаёт выпуски карты."
  type        = string
  default     = null

  validation {
    condition = var.map_cdn_domain == null ? true : (
      length(var.map_cdn_domain) <= 253 &&
      can(regex("^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?[.])+[a-z]([a-z0-9-]{0,61}[a-z0-9])?$", var.map_cdn_domain))
    )
    error_message = "Нужно указать DNS-имя CDN без схемы, порта или пути."
  }
}
