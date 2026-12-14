variable "storage_network" {
  description = "Endpoint S3 и шлюзы Global Router, выделенные Selectel для prod."
  type = object({
    primary_gateway    = string
    regional_gateway   = string
    origin_ipv4        = string
    backup_ipv4        = string
    primary_gbit       = number
    interregional_gbit = number
    regional_gbit      = number
  })
  default = null

  validation {
    condition = var.storage_network == null ? true : (
      var.environment == "prod" &&
      var.storage_network.origin_ipv4 != var.storage_network.backup_ipv4 &&
      var.storage_network.primary_gbit >= 40 &&
      var.storage_network.interregional_gbit >= 30 &&
      var.storage_network.regional_gbit >= 70 &&
      alltrue([
        for address in [var.storage_network.primary_gateway, var.storage_network.regional_gateway, var.storage_network.origin_ipv4, var.storage_network.backup_ipv4] :
        can(cidrnetmask("${address}/32")) && can(regex("^(10\\.|172\\.(1[6-9]|2[0-9]|3[01])\\.|192\\.168\\.)", address))
      ])
    )
    error_message = "Для prod нужны два приватных S3 IP, два приватных шлюза и выделенная полоса 40/30/70 Гбит/с."
  }
}
