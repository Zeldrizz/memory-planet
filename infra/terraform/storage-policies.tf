locals {
  storage_users = var.s3_user_ids != null ? var.s3_user_ids : {
    manager            = ""
    media              = ""
    cors               = ""
    postgres_backup    = ""
    witness_runtime    = ""
    witness_control    = ""
    annual_writer      = ""
    recovery           = ""
    replication_writer = ""
  }
  storage_buckets = {
    media   = aws_s3_bucket.media.bucket
    backup  = aws_s3_bucket.backup.bucket
    witness = aws_s3_bucket.witness.bucket
    annual  = aws_s3_bucket.annual.bucket
    replica = aws_s3_bucket.replica.bucket
  }
  storage_arns   = { for name, bucket in local.storage_buckets : name => "arn:aws:s3:::${bucket}" }
  witness_prefix = "${local.storage_arns.witness}/privacy-witness/${var.journal_ledger_id}"
  common_storage_rules = { for name, arn in local.storage_arns : name => [
    {
      Sid       = "DenyUnencryptedTransport"
      Effect    = "Deny"
      Principal = "*",
      Action    = ["s3:*"]
      Resource  = [arn, "${arn}/*"],
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    },
    {
      Sid       = "AllowStorageManagement"
      Effect    = "Allow",
      Principal = { AWS = [local.storage_users.manager] },
      Action    = ["s3:*"]
      Resource  = [arn, "${arn}/*"]
    }
  ] }
  # Запрет действует на уровне бакета, включая уже выданные подписанные
  # ссылки. Для операторов и восстановления используются отдельные учётные данные.
  source_writers = {
    media   = local.storage_users.media
    replica = local.storage_users.replication_writer
    backup  = local.storage_users.postgres_backup
  }
  source_storage_fences = { for name, id in local.source_writers : name => var.fence_source_storage ? [{
    Sid       = "DenySourceWriter"
    Effect    = "Deny"
    Principal = { AWS = [id] }
    Action    = ["s3:*"]
    Resource  = [local.storage_arns[name], "${local.storage_arns[name]}/*"]
  }] : [] }
  storage_policies = {
    media = {
      Version = "2012-10-17"
      Statement = concat(local.common_storage_rules.media, local.source_storage_fences.media, [
        {
          Sid       = "AllowMediaObjects"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.media] },
          Action = [
            "s3:GetObject",
            "s3:PutObject",
            "s3:DeleteObject",
            "s3:AbortMultipartUpload",
            "s3:ListMultipartUploadParts",
          ],
          Resource = ["${local.storage_arns.media}/*"]
        },
        {
          Sid       = "AllowMediaInventory"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.media] },
          Action    = ["s3:ListBucket", "s3:ListBucketMultipartUploads", "s3:GetBucketLocation"],
          Resource  = [local.storage_arns.media]
        },
        {
          Sid       = "AllowCorsPreparation"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.cors] },
          Action    = ["s3:GetBucketCORS", "s3:PutBucketCORS"]
          Resource  = [local.storage_arns.media]
        },
        {
          Sid       = "AllowMediaRecovery"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.recovery] },
          Action    = ["s3:GetObject", "s3:GetObjectVersion"]
          Resource  = ["${local.storage_arns.media}/*"]
        },
        {
          Sid       = "AllowMediaRecoveryInventory"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.recovery] },
          Action    = ["s3:ListBucket", "s3:ListBucketVersions"]
          Resource  = [local.storage_arns.media]
        }
      ])
    }
    replica = {
      Version = "2012-10-17"
      Statement = concat(local.common_storage_rules.replica, local.source_storage_fences.replica, [
        {
          Sid       = "AllowWarmReplicaObjects"
          Effect    = "Allow"
          Principal = { AWS = [local.storage_users.replication_writer] }
          Action    = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
          Resource  = ["${local.storage_arns.replica}/restore/${var.object_replica_id}/blobs/*"]
        },
        {
          Sid       = "AllowWarmReplicaInventory"
          Effect    = "Allow"
          Principal = { AWS = [local.storage_users.replication_writer] }
          Action    = ["s3:ListBucket", "s3:ListBucketMultipartUploads", "s3:GetBucketLocation"]
          Resource  = [local.storage_arns.replica]
        },
        {
          Sid       = "DenyWarmReplicaErase"
          Effect    = "Deny"
          Principal = { AWS = [local.storage_users.replication_writer] }
          Action    = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
          Resource  = ["${local.storage_arns.replica}/*"]
        },
        {
          Sid       = "AllowWarmReplicaRecovery"
          Effect    = "Allow"
          Principal = { AWS = [local.storage_users.recovery] }
          Action    = ["s3:GetObject", "s3:GetObjectVersion"]
          Resource  = ["${local.storage_arns.replica}/*"]
        },
        {
          Sid       = "AllowWarmReplicaRecoveryInventory"
          Effect    = "Allow"
          Principal = { AWS = [local.storage_users.recovery] }
          Action    = ["s3:ListBucket", "s3:ListBucketVersions"]
          Resource  = [local.storage_arns.replica]
        }
      ])
    }
    backup = {
      Version = "2012-10-17"
      Statement = concat(local.common_storage_rules.backup, local.source_storage_fences.backup, [
        {
          Sid       = "AllowPostgresBackupObjects"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.postgres_backup] },
          Action = [
            "s3:GetObject",
            "s3:PutObject",
            "s3:DeleteObject",
            "s3:AbortMultipartUpload",
            "s3:ListMultipartUploadParts",
          ],
          Resource = ["${local.storage_arns.backup}/postgres/*"]
        },
        {
          Sid       = "AllowPostgresBackupInventory"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.postgres_backup] },
          Action    = ["s3:ListBucket", "s3:ListBucketMultipartUploads", "s3:GetBucketLocation"]
          Resource  = [local.storage_arns.backup]
        },
        {
          Sid       = "AllowPostgresRecoveryObjects"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.recovery] },
          Action    = ["s3:GetObject", "s3:GetObjectVersion"]
          Resource  = ["${local.storage_arns.backup}/postgres/*", "${local.storage_arns.backup}/recovery/*"]
        },
        {
          Sid       = "AllowPostgresRecoveryInventory"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.recovery] },
          Action    = ["s3:ListBucket", "s3:ListBucketVersions"]
          Resource  = [local.storage_arns.backup]
        }
      ])
    }
    witness = {
      Version = "2012-10-17"
      Statement = concat(local.common_storage_rules.witness, [
        {
          Sid       = "AllowWitnessRead"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.witness_runtime, local.storage_users.witness_control, local.storage_users.recovery] },
          Action    = ["s3:GetObject"]
          Resource  = ["${local.witness_prefix}/*"]
        },
        {
          # S3 возвращает 404 для отсутствующего объекта только при наличии права просмотра
          # бакета. Здесь нет пользовательских файлов и других журналов.
          Sid       = "AllowWitnessMissingObjectChecks"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.witness_runtime, local.storage_users.witness_control, local.storage_users.recovery] },
          Action    = ["s3:ListBucket"]
          Resource  = [local.storage_arns.witness]
        },
        {
          Sid       = "AllowWitnessAppend"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.witness_runtime] },
          Action    = ["s3:PutObject"]
          Resource  = [for path in ["events/*", "nodes/*", "certificates/*"] : "${local.witness_prefix}/${path}"]
          Condition = { StringEquals = { "s3:if-none-match" = "*" } }
        },
        {
          Sid       = "AllowWitnessHeadAdvance"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.witness_runtime] },
          Action    = ["s3:PutObject"]
          Resource  = ["${local.witness_prefix}/control/heads/*"],
          Condition = { Null = { "s3:if-match" = "false" } }
        },
        {
          Sid       = "AllowWitnessControl"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.witness_control] },
          Action    = ["s3:PutObject"]
          Resource  = ["${local.witness_prefix}/*"]
        },
        {
          Sid       = "DenyUnconditionalWitnessWrite"
          Effect    = "Deny",
          Principal = { AWS = [local.storage_users.witness_runtime, local.storage_users.witness_control] },
          Action    = ["s3:PutObject"]
          Resource  = ["${local.witness_prefix}/*"],
          Condition = { Null = { "s3:if-match" = "true", "s3:if-none-match" = "true" } }
        },
        {
          Sid       = "DenyRuntimeAuthorityChanges"
          Effect    = "Deny",
          Principal = { AWS = [local.storage_users.witness_runtime] },
          Action    = ["s3:PutObject"]
          Resource  = ["${local.witness_prefix}/control/catalogue"]
        },
        {
          Sid       = "DenyRuntimeWitnessErasure"
          Effect    = "Deny",
          Principal = { AWS = [local.storage_users.witness_runtime, local.storage_users.witness_control] },
          Action    = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
          Resource  = ["${local.storage_arns.witness}/*"]
        }
      ])
    }
    annual = {
      Version = "2012-10-17"
      Statement = concat(local.common_storage_rules.annual, [
        {
          Sid       = "AllowAnnualExport"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.annual_writer] },
          Action    = ["s3:PutObject"]
          Resource  = ["${local.storage_arns.annual}/journey-annual/*"],
          Condition = { StringEquals = { "s3:if-none-match" = "*" } }
        },
        {
          Sid       = "AllowAnnualRecovery"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.recovery] },
          Action    = ["s3:GetObject", "s3:GetObjectVersion"]
          Resource  = ["${local.storage_arns.annual}/journey-annual/*"]
        },
        {
          Sid       = "AllowAnnualRecoveryInventory"
          Effect    = "Allow",
          Principal = { AWS = [local.storage_users.recovery] },
          Action    = ["s3:ListBucket", "s3:ListBucketVersions"]
          Resource  = [local.storage_arns.annual]
        },
        {
          Sid       = "DenyAnnualRuntimeErasure"
          Effect    = "Deny",
          Principal = { AWS = [local.storage_users.annual_writer] },
          Action    = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
          Resource  = ["${local.storage_arns.annual}/*"]
        }
      ])
    }
  }
}
output "storage_release_inputs" {
  description = "Адреса и бакеты без ключей. UUID журнала должен совпадать с journal.ledgerID первоначального выпуска."
  value = {
    journal_ledger_id = var.journal_ledger_id
    object_replica_id = var.object_replica_id
    media             = { endpoint = "https://s3.ru-6.storage.selcloud.ru", region = "ru-6", bucket = aws_s3_bucket.media.bucket }
    backup            = { endpoint = "https://s3.ru-1.storage.selcloud.ru", region = "ru-1", bucket = aws_s3_bucket.backup.bucket }
    witness           = { endpoint = "https://s3.ru-1.storage.selcloud.ru", region = "ru-1", bucket = aws_s3_bucket.witness.bucket }
    annual            = { endpoint = "https://s3.ru-1.storage.selcloud.ru", region = "ru-1", bucket = aws_s3_bucket.annual.bucket }
    replica           = { endpoint = "https://s3.ru-1.storage.selcloud.ru", region = "ru-1", bucket = aws_s3_bucket.replica.bucket }
    map_origin        = local.map_origin
    traffic           = local.s3_traffic_layout
  }
}
