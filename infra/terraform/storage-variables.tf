variable "s3_user_ids" {
  description = "ID отдельных служебных пользователей Selectel. Пароли и S3-ключи в этот объект не входят."
  type = object({
    manager         = string
    media           = string
    cors            = string
    postgres_backup = string
    witness_runtime = string
    witness_control = string
    annual_writer   = string
    recovery        = string
  })
  default = null
  validation {
    condition = var.s3_user_ids == null ? true : (
      alltrue([for identity in values(var.s3_user_ids) : can(regex("^[a-f0-9]{32}$", identity)) && identity != "00000000000000000000000000000000"]) &&
      length(toset(values(var.s3_user_ids))) == 8
    )
    error_message = "Нужны восемь разных ненулевых ID служебных пользователей Selectel, по 32 строчных hex-символа."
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
    error_message = "Укажите канонический ненулевой UUID журнала."
  }
}
