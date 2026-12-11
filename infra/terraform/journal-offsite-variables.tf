variable "journal_offsite_image_id" {
  description = "UUID образа Ubuntu 24.04 в ru-8 с cloud-init. Требуется при развёртывании prod."
  type        = string
  default     = ""
}

variable "journal_offsite_admin_cidrs" {
  description = "IPv4 CIDR операторов для SSH на реплику журнала. По умолчанию SSH закрыт."
  type        = set(string)
  default     = []
  validation {
    condition     = alltrue([for cidr in var.journal_offsite_admin_cidrs : can(cidrnetmask(cidr)) && cidr != "0.0.0.0/0"])
    error_message = "Нужны IPv4-подсети операторов, отличные от 0.0.0.0/0."
  }
}

variable "journal_offsite_admin_keypair" {
  description = "Имя существующей публичной пары ключей OpenStack в ru-8."
  type        = string
  default     = ""
}
