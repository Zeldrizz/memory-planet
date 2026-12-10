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
    error_message = "Укажите два разных ненулевых ID служебных пользователей Selectel."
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
}

output "map_origin_s3" {
  description = "Бакет релизов карты. Для раздачи подключите отдельный ресурс CDN к приватному origin."
  value = var.map_origin_users == null ? null : {
    endpoint = "https://s3.ru-6.storage.selcloud.ru"
    region   = "ru-6"
    bucket   = aws_s3_bucket.map_origin[0].bucket
    prefix   = "releases/"
  }
}
