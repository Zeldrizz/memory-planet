variable "media_bucket_slots" {
  description = "Фиксированное число бакетов каждого набора Media. Нулевой слот использует базовое имя."
  type        = number
  default     = 1
  validation {
    condition     = contains([1, 8], var.media_bucket_slots)
    error_message = "Поддерживается один слот для dev и восемь для prod."
  }
}

variable "map_origin_slots" {
  description = "Число равновесных CDN-источников. Каждый содержит один и тот же открытый выпуск."
  type        = number
  default     = 1
  validation {
    condition     = contains([1, 64], var.map_origin_slots)
    error_message = "Поддерживается один origin для dev и 64 для prod."
  }
}
