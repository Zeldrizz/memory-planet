resource "aws_s3_bucket" "media" {
  provider      = aws.primary
  bucket        = "${var.bucket_prefix}-${var.environment}-media"
  force_destroy = false

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_versioning" "media" {
  provider = aws.primary
  bucket   = aws_s3_bucket.media.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket" "backup" {
  provider      = aws.backup
  bucket        = "${var.bucket_prefix}-${var.environment}-backup"
  force_destroy = false

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_versioning" "backup" {
  provider = aws.backup
  bucket   = aws_s3_bucket.backup.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket" "witness" {
  provider      = aws.backup
  bucket        = "${var.bucket_prefix}-${var.environment}-journal-witness"
  force_destroy = false
  lifecycle { prevent_destroy = true }
}

resource "aws_s3_bucket_versioning" "witness" {
  provider = aws.backup
  bucket   = aws_s3_bucket.witness.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket" "annual" {
  provider      = aws.backup
  bucket        = "${var.bucket_prefix}-${var.environment}-journey-annual"
  force_destroy = false
  lifecycle { prevent_destroy = true }
}

resource "aws_s3_bucket_versioning" "annual" {
  provider = aws.backup
  bucket   = aws_s3_bucket.annual.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_policy" "media" {
  provider   = aws.primary
  bucket     = aws_s3_bucket.media.id
  policy     = jsonencode(local.storage_policies.media)
  depends_on = [aws_s3_bucket_versioning.media]
  lifecycle {
    precondition {
      condition     = var.s3_user_ids != null
      error_message = "Перед политиками S3 нужно задать ID служебных пользователей."
    }
  }
}

resource "aws_s3_bucket_policy" "backup" {
  provider   = aws.backup
  bucket     = aws_s3_bucket.backup.id
  policy     = jsonencode(local.storage_policies.backup)
  depends_on = [aws_s3_bucket_versioning.backup]
  lifecycle {
    precondition {
      condition     = var.s3_user_ids != null
      error_message = "Перед политиками S3 нужно задать ID служебных пользователей."
    }
  }
}

resource "aws_s3_bucket_policy" "witness" {
  provider   = aws.backup
  bucket     = aws_s3_bucket.witness.id
  policy     = jsonencode(local.storage_policies.witness)
  depends_on = [aws_s3_bucket_versioning.witness]
  lifecycle {
    precondition {
      condition     = var.s3_user_ids != null && var.journal_ledger_id != ""
      error_message = "Перед политиками S3 нужно задать ID служебных пользователей и UUID журнала."
    }
  }
}

resource "aws_s3_bucket_policy" "annual" {
  provider   = aws.backup
  bucket     = aws_s3_bucket.annual.id
  policy     = jsonencode(local.storage_policies.annual)
  depends_on = [aws_s3_bucket_versioning.annual]
  lifecycle {
    precondition {
      condition     = var.s3_user_ids != null
      error_message = "Перед политиками S3 нужно задать ID служебных пользователей."
    }
  }
}

resource "aws_s3_bucket" "replica" {
  provider      = aws.backup
  bucket        = "${var.bucket_prefix}-${var.environment}-media-replica"
  force_destroy = false
  lifecycle { prevent_destroy = true }
}
resource "aws_s3_bucket_versioning" "replica" {
  provider = aws.backup
  bucket   = aws_s3_bucket.replica.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_policy" "replica" {
  provider   = aws.backup
  bucket     = aws_s3_bucket.replica.id
  policy     = jsonencode(local.storage_policies.replica)
  depends_on = [aws_s3_bucket_versioning.replica]
  lifecycle {
    precondition {
      condition     = var.s3_user_ids != null && var.object_replica_id != ""
      error_message = "Перед политикой копий нужно задать ID служебных пользователей и UUID резервного набора."
    }
  }
}
