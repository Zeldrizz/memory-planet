variable "regional_network_cidr" {
  description = "Приватная подсеть независимого кластера журнала в ru-1."
  type        = string
  default     = "10.80.0.0/20"
  validation {
    condition     = can(cidrnetmask(var.regional_network_cidr))
    error_message = "Нужно указать корректную IPv4-подсеть."
  }
}

variable "regional_node_group" {
  description = "Фиксированная группа хранения ru-1a. Две ноды позволяют заменить worker без удаления его постоянного тома."
  type = object({
    nodes_count  = number
    cpus         = number
    memory_mb    = number
    boot_disk_gb = number
  })
  default = { nodes_count = 2, cpus = 2, memory_mb = 8192, boot_disk_gb = 50 }
  validation {
    condition = (
      var.regional_node_group.nodes_count >= 2 && var.regional_node_group.nodes_count <= 15 &&
      var.regional_node_group.nodes_count == floor(var.regional_node_group.nodes_count) &&
      var.regional_node_group.cpus >= 2 && var.regional_node_group.cpus <= 24 &&
      var.regional_node_group.cpus == floor(var.regional_node_group.cpus) &&
      var.regional_node_group.memory_mb >= var.regional_node_group.cpus * 2048 &&
      var.regional_node_group.memory_mb <= 98304 &&
      var.regional_node_group.memory_mb % 1024 == 0 &&
      var.regional_node_group.boot_disk_gb >= 50 &&
      var.regional_node_group.boot_disk_gb == floor(var.regional_node_group.boot_disk_gb)
    )
    error_message = "Нужны 2–15 нод поддерживаемого размера ru-1 с отдельными системными дисками от 50 ГБ."
  }
}

variable "enable_regional_sql_restore" {
  description = "Заранее выделить узлы для закрытого восстановления prod PostgreSQL в ru-1a. Требуются согласованные квоты."
  type        = bool
  default     = false
  validation {
    condition     = !var.enable_regional_sql_restore || var.environment == "prod"
    error_message = "Полный резерв PostgreSQL предусмотрен только для prod."
  }
}
