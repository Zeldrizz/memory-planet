# Slot zero retains the existing bucket address, and slot numbers are not
# recycled. Switching routing layouts is a data migration, not a rescale.
locals {
  media_extra_slots = toset([for slot in range(1, var.media_bucket_slots) : format("%02d", slot)])
  map_extra_slots   = var.map_origin_users == null ? toset([]) : toset([for slot in range(1, var.map_origin_slots) : format("%02d", slot)])
}

resource "aws_s3_bucket" "media_slot" {
  for_each = local.media_extra_slots
  provider = aws.primary
  bucket   = "${aws_s3_bucket.media.bucket}-${each.key}"
  lifecycle { prevent_destroy = true }
}

resource "aws_s3_bucket" "replica_slot" {
  for_each = local.media_extra_slots
  provider = aws.backup
  bucket   = "${aws_s3_bucket.replica.bucket}-${each.key}"
  lifecycle { prevent_destroy = true }
}

resource "aws_s3_bucket" "map_origin_slot" {
  for_each = local.map_extra_slots
  provider = aws.primary
  bucket   = "${aws_s3_bucket.map_origin[0].bucket}-${each.key}"
  lifecycle { prevent_destroy = true }
}

resource "aws_s3_bucket_versioning" "media_slot" {
  for_each = aws_s3_bucket.media_slot
  provider = aws.primary
  bucket   = each.value.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_versioning" "replica_slot" {
  for_each = aws_s3_bucket.replica_slot
  provider = aws.backup
  bucket   = each.value.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_versioning" "map_origin_slot" {
  for_each = aws_s3_bucket.map_origin_slot
  provider = aws.primary
  bucket   = each.value.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_policy" "media_slot" {
  for_each   = aws_s3_bucket.media_slot
  provider   = aws.primary
  bucket     = each.value.id
  policy     = replace(aws_s3_bucket_policy.media.policy, local.storage_arns.media, "arn:aws:s3:::${each.value.bucket}")
  depends_on = [aws_s3_bucket_versioning.media_slot]
}

resource "aws_s3_bucket_policy" "replica_slot" {
  for_each   = aws_s3_bucket.replica_slot
  provider   = aws.backup
  bucket     = each.value.id
  policy     = replace(aws_s3_bucket_policy.replica.policy, local.storage_arns.replica, "arn:aws:s3:::${each.value.bucket}")
  depends_on = [aws_s3_bucket_versioning.replica_slot]
}

resource "aws_s3_bucket_policy" "map_origin_slot" {
  for_each   = aws_s3_bucket.map_origin_slot
  provider   = aws.primary
  bucket     = each.value.id
  policy     = replace(aws_s3_bucket_policy.map_origin[0].policy, local.map_origin_arn, "arn:aws:s3:::${each.value.bucket}")
  depends_on = [aws_s3_bucket_versioning.map_origin_slot]
}

locals {
  s3_traffic_layout = {
    media       = concat([aws_s3_bucket.media.bucket], [for slot in aws_s3_bucket.media_slot : slot.bucket])
    replica     = concat([aws_s3_bucket.replica.bucket], [for slot in aws_s3_bucket.replica_slot : slot.bucket])
    map_origins = local.map_origin == null ? [] : concat([local.map_origin.bucket], [for slot in aws_s3_bucket.map_origin_slot : slot.bucket])
  }
}

output "s3_traffic_layout" {
  description = "Упорядоченные бакеты рабочих файлов, тёплой копии и открытой карты. Ключей доступа в выводе нет."
  value       = local.s3_traffic_layout
}
