variable "map_cdn_domain" {
  description = "Публичный домен отдельного ресурса Selectel CDN, который раздаёт выпуски карты."
  type        = string
  default     = null

  validation {
    condition = var.map_cdn_domain == null ? true : (
      length(var.map_cdn_domain) <= 253 &&
      can(regex("^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?[.])+[a-z]([a-z0-9-]{0,61}[a-z0-9])?$", var.map_cdn_domain))
    )
    error_message = "Укажите DNS-имя CDN без схемы, порта или пути."
  }
}

resource "aws_s3_bucket" "map_origin" {
  count         = var.map_origin_users == null ? 0 : 1
  provider      = aws.primary
  bucket        = "${var.bucket_prefix}-${var.environment}-map-origin"
  force_destroy = false
  lifecycle {
    prevent_destroy = true
    precondition {
      condition = var.s3_user_ids == null ? false : length(setintersection(
        values(var.map_origin_users), values(var.s3_user_ids)
      )) == 0
      error_message = "Пользователи публикации карты и CDN должны отличаться от рабочих и административных пользователей остальных бакетов."
    }
  }
}

resource "aws_s3_bucket_versioning" "map_origin" {
  count    = length(aws_s3_bucket.map_origin)
  provider = aws.primary
  bucket   = aws_s3_bucket.map_origin[count.index].id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_policy" "map_origin" {
  count      = length(aws_s3_bucket.map_origin)
  provider   = aws.primary
  bucket     = aws_s3_bucket.map_origin[count.index].id
  depends_on = [aws_s3_bucket_versioning.map_origin]

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "DenyUnencryptedTransport"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:*"]
        Resource  = [local.map_origin_arn, "${local.map_origin_arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      },
      {
        Sid       = "AllowStorageManagement"
        Effect    = "Allow"
        Principal = { AWS = [var.s3_user_ids.manager] }
        Action    = ["s3:*"]
        Resource  = [local.map_origin_arn, "${local.map_origin_arn}/*"]
      },
      {
        Sid       = "ReadPublishedMap"
        Effect    = "Allow"
        Principal = { AWS = values(var.map_origin_users) }
        Action    = ["s3:GetObject"]
        Resource  = ["${local.map_origin_arn}/releases/*"]
      },
      {
        Sid       = "CreatePublishedObject"
        Effect    = "Allow"
        Principal = { AWS = [var.map_origin_users.publisher] }
        Action    = ["s3:PutObject"]
        Resource  = ["${local.map_origin_arn}/releases/*"]
        Condition = { StringEquals = { "s3:if-none-match" = "*" } }
      }
    ]
  })
}

locals {
  map_origin_arn = try("arn:aws:s3:::${aws_s3_bucket.map_origin[0].bucket}", null)
  map_origin = var.map_origin_users == null ? null : {
    endpoint   = "https://s3.ru-6.storage.selcloud.ru"
    region     = "ru-6"
    bucket     = aws_s3_bucket.map_origin[0].bucket
    prefix     = "releases/"
    cdn_domain = var.map_cdn_domain
  }
}

output "map_origin_s3" {
  description = "Бакет выпусков карты и выбранный публичный домен CDN. Подключение CDN выполняется в Selectel."
  value       = local.map_origin
}
