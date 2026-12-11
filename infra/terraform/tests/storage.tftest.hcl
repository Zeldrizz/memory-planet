# Evaluate the actual bucket policy JSON without any S3 requests.
mock_provider "selectel" {}
mock_provider "selectel" { alias = "regional" }
mock_provider "openstack" {}
mock_provider "openstack" { alias = "regional" }
mock_provider "aws" { alias = "primary" }
mock_provider "aws" { alias = "backup" }
mock_provider "aws" { alias = "dns" }
variables {
  project_id        = "00000000000000000000000000000000"
  cloud_account     = "offline"
  cloud_username    = "offline"
  cloud_password    = "offline"
  s3_access_key     = "offline"
  s3_secret_key     = "offline"
  environment       = "dev"
  zones             = ["ru-6b"]
  kubernetes_minor  = "1.36"
  network_cidr      = "10.60.0.0/20"
  node_groups       = { data = { nodes_per_zone = 1, cpus = 8, memory_mb = 32768, boot_disk_gb = 100, workload = "data" } }
  bucket_prefix     = "memoryplanet-offline"
  object_replica_id = "b06c457b-8f16-43f1-a97f-bcf7854c160c"
  journal_ledger_id = "f144beaa-f9a2-467d-8daf-9f951423b43a"
  s3_user_ids = {
    manager            = "00000000000000000000000000000001"
    media              = "00000000000000000000000000000002"
    cors               = "00000000000000000000000000000003"
    postgres_backup    = "00000000000000000000000000000004"
    witness_runtime    = "00000000000000000000000000000005"
    witness_control    = "00000000000000000000000000000006"
    annual_writer      = "00000000000000000000000000000007"
    replication_writer = "00000000000000000000000000000009"
    recovery           = "00000000000000000000000000000008"
  }
}
run "purpose_scoped_storage_policies" {
  command = plan
  plan_options {
    target = [aws_s3_bucket_policy.media, aws_s3_bucket_policy.backup, aws_s3_bucket_policy.witness, aws_s3_bucket_policy.annual, aws_s3_bucket_policy.replica]
  }
  assert {
    condition = alltrue([for policy in [
      jsondecode(aws_s3_bucket_policy.media.policy), jsondecode(aws_s3_bucket_policy.backup.policy),
      jsondecode(aws_s3_bucket_policy.witness.policy), jsondecode(aws_s3_bucket_policy.annual.policy), jsondecode(aws_s3_bucket_policy.replica.policy)
      ] : (
      policy.Version == "2012-10-17" &&
      length([for rule in policy.Statement : rule if rule.Sid == "DenyUnencryptedTransport" && rule.Effect == "Deny" && rule.Principal == "*" && rule.Condition.Bool["aws:SecureTransport"] == "false"]) == 1 &&
      alltrue([for rule in policy.Statement : rule.Effect != "Allow" || rule.Principal.AWS == [var.s3_user_ids.manager] || !contains(rule.Action, "s3:*")])
    )])
    error_message = "Every bucket must deny HTTP; only its storage manager may receive unrestricted S3 actions."
  }
  assert {
    condition = (
      length([for rule in jsondecode(aws_s3_bucket_policy.witness.policy).Statement : rule if rule.Sid == "DenyRuntimeAuthorityChanges" && rule.Principal.AWS == [var.s3_user_ids.witness_runtime] && rule.Resource == ["arn:aws:s3:::memoryplanet-offline-dev-journal-witness/privacy-witness/${var.journal_ledger_id}/control/catalogue"] && rule.Effect == "Deny"]) == 1 &&
      length([for rule in jsondecode(aws_s3_bucket_policy.witness.policy).Statement : rule if rule.Sid == "AllowWitnessAppend" && rule.Principal.AWS == [var.s3_user_ids.witness_runtime] && rule.Action == ["s3:PutObject"] && rule.Condition.StringEquals["s3:if-none-match"] == "*" && toset(rule.Resource) == toset([for suffix in ["events/*", "nodes/*", "certificates/*"] : "arn:aws:s3:::memoryplanet-offline-dev-journal-witness/privacy-witness/${var.journal_ledger_id}/${suffix}"])]) == 1 &&
      length([for rule in jsondecode(aws_s3_bucket_policy.witness.policy).Statement : rule if rule.Sid == "DenyUnconditionalWitnessWrite" && rule.Effect == "Deny" && rule.Condition.Null == { "s3:if-match" = "true", "s3:if-none-match" = "true" }]) == 1
    )
    error_message = "Live append must not control catalogue epochs or bypass conditional object writes."
  }
  assert {
    condition = (
      length([for rule in jsondecode(aws_s3_bucket_policy.media.policy).Statement : rule if rule.Sid == "AllowCorsPreparation" && rule.Principal.AWS == [var.s3_user_ids.cors] && toset(rule.Action) == toset(["s3:GetBucketCORS", "s3:PutBucketCORS"]) && rule.Resource == ["arn:aws:s3:::memoryplanet-offline-dev-media"]]) == 1 &&
      length([for rule in jsondecode(aws_s3_bucket_policy.backup.policy).Statement : rule if rule.Sid == "AllowPostgresBackupObjects" && rule.Resource == ["arn:aws:s3:::memoryplanet-offline-dev-backup/postgres/*"]]) == 1 &&
      length([for rule in jsondecode(aws_s3_bucket_policy.annual.policy).Statement : rule if rule.Sid == "AllowAnnualExport" && rule.Condition.StringEquals["s3:if-none-match"] == "*" && rule.Principal.AWS == [var.s3_user_ids.annual_writer] && rule.Action == ["s3:PutObject"] && rule.Resource == ["arn:aws:s3:::memoryplanet-offline-dev-journey-annual/journey-annual/*"]]) == 1
    )
    error_message = "CORS, database copies and annual sums must have separate actions and object prefixes."
  }
  assert {
    condition = (
      length([for rule in jsondecode(aws_s3_bucket_policy.backup.policy).Statement : rule if rule.Sid == "AllowPostgresRecoveryObjects" && rule.Principal.AWS == [var.s3_user_ids.recovery] && toset(rule.Action) == toset(["s3:GetObject", "s3:GetObjectVersion"]) && contains(rule.Resource, "arn:aws:s3:::memoryplanet-offline-dev-backup/recovery/*")]) == 1 &&
      length([for rule in jsondecode(aws_s3_bucket_policy.replica.policy).Statement : rule if rule.Sid == "AllowWarmReplicaObjects" && rule.Principal.AWS == [var.s3_user_ids.replication_writer] && rule.Resource == ["arn:aws:s3:::memoryplanet-offline-dev-media-replica/restore/${var.object_replica_id}/blobs/*"]]) == 1 &&
      length([for rule in jsondecode(aws_s3_bucket_policy.replica.policy).Statement : rule if rule.Sid == "AllowWarmReplicaInventory" && contains(rule.Action, "s3:ListBucket")]) == 1 &&
      length([for rule in jsondecode(aws_s3_bucket_policy.replica.policy).Statement : rule if rule.Sid == "DenyWarmReplicaErase" && rule.Effect == "Deny" && toset(rule.Action) == toset(["s3:DeleteObject", "s3:DeleteObjectVersion"])]) == 1
    )
    error_message = "Warm copies require scoped writes, explicit inventory and deletion denial."
  }
  assert {
    condition = (
      aws_s3_bucket_versioning.media.versioning_configuration[0].status == "Enabled" &&
      aws_s3_bucket_versioning.backup.versioning_configuration[0].status == "Enabled" &&
      aws_s3_bucket_versioning.witness.versioning_configuration[0].status == "Enabled" &&
      aws_s3_bucket_versioning.annual.versioning_configuration[0].status == "Enabled" &&
      !aws_s3_bucket.witness.force_destroy && !aws_s3_bucket.annual.force_destroy &&
      aws_s3_bucket_versioning.replica.versioning_configuration[0].status == "Enabled" &&
      length(toset(values(local.storage_buckets))) == 5
    )
    error_message = "Five distinct versioned buckets must retain their data on ordinary resource removal."
  }
}
run "missing_identities_block_bucket_policies" {
  command = plan
  plan_options { target = [aws_s3_bucket_policy.media, aws_s3_bucket_policy.backup, aws_s3_bucket_policy.witness, aws_s3_bucket_policy.annual, aws_s3_bucket_policy.replica] }
  variables { s3_user_ids = null }
  expect_failures = [aws_s3_bucket_policy.media, aws_s3_bucket_policy.backup, aws_s3_bucket_policy.witness, aws_s3_bucket_policy.annual, aws_s3_bucket_policy.replica]
}
run "missing_ledger_blocks_witness_policy" {
  command = plan
  plan_options { target = [aws_s3_bucket_policy.witness] }
  variables { journal_ledger_id = "" }
  expect_failures = [aws_s3_bucket_policy.witness]
}

run "separate_map_origin" {
  command = plan
  plan_options { target = [aws_s3_bucket_policy.map_origin] }
  variables {
    map_cdn_domain = "tiles.example.test"
    map_origin_users = {
      cdn       = "00000000000000000000000000000010"
      publisher = "00000000000000000000000000000011"
    }
  }
  assert {
    condition = (
      output.map_origin_s3.bucket == "memoryplanet-offline-dev-map-origin" &&
      output.map_origin_s3.cdn_domain == "tiles.example.test" &&
      output.map_origin_s3.prefix == "releases/" &&
      aws_s3_bucket_versioning.map_origin[0].versioning_configuration[0].status == "Enabled" &&
      length([for rule in jsondecode(aws_s3_bucket_policy.map_origin[0].policy).Statement : rule
        if rule.Sid == "ReadPublishedMap" && rule.Effect == "Allow" &&
        toset(rule.Principal.AWS) == toset(values(var.map_origin_users)) &&
        rule.Action == ["s3:GetObject"] &&
        rule.Resource == ["arn:aws:s3:::memoryplanet-offline-dev-map-origin/releases/*"]
      ]) == 1 &&
      length([for rule in jsondecode(aws_s3_bucket_policy.map_origin[0].policy).Statement : rule
        if rule.Effect == "Allow" && contains(try(tolist(rule.Principal.AWS), []), var.map_origin_users.cdn)
      ]) == 1 &&
      length([for rule in jsondecode(aws_s3_bucket_policy.map_origin[0].policy).Statement : rule
        if rule.Sid == "CreatePublishedObject" && rule.Effect == "Allow" &&
        rule.Principal.AWS == [var.map_origin_users.publisher] &&
        rule.Condition.StringEquals["s3:if-none-match"] == "*"
      ]) == 1
    )
    error_message = "The CDN can only read map releases; the uploader can create new objects without overwriting existing ones."
  }
}

run "media_identity_cannot_be_used_for_cdn" {
  command = plan
  plan_options { target = [aws_s3_bucket.map_origin] }
  variables {
    map_origin_users = {
      cdn       = "00000000000000000000000000000002"
      publisher = "00000000000000000000000000000011"
    }
  }
  expect_failures = [aws_s3_bucket.map_origin]
}

run "old_storage_writers_can_be_fenced" {
  command = plan
  plan_options {
    target = [aws_s3_bucket_policy.media, aws_s3_bucket_policy.replica, aws_s3_bucket_policy.backup]
  }
  variables { fence_source_storage = true }
  assert {
    condition = alltrue([for bucket, policy in {
      media   = jsondecode(aws_s3_bucket_policy.media.policy)
      backup  = jsondecode(aws_s3_bucket_policy.backup.policy)
      replica = jsondecode(aws_s3_bucket_policy.replica.policy)
      } : length([for rule in policy.Statement : rule
        if rule.Sid == "DenySourceWriter" && rule.Effect == "Deny" &&
        rule.Action == ["s3:*"] &&
        toset(rule.Resource) == toset([local.storage_arns[bucket], "${local.storage_arns[bucket]}/*"]) &&
        rule.Principal.AWS == [local.source_writers[bucket]]
    ]) == 1])
    error_message = "The retired credentials must be denied at each bucket, including formerly signed requests."
  }
  assert {
    condition = alltrue([for policy in [
      jsondecode(aws_s3_bucket_policy.media.policy), jsondecode(aws_s3_bucket_policy.replica.policy),
      jsondecode(aws_s3_bucket_policy.backup.policy)
      ] : length([for rule in policy.Statement : rule
        if rule.Sid == "DenySourceWriter" && contains(try(tolist(rule.Principal.AWS), []), var.s3_user_ids.recovery)
    ]) == 0])
    error_message = "Fencing a retired writer must preserve the separate read-only recovery identity."
  }
}

run "capacity_buckets_have_independent_space_and_the_same_policy" {
  command = plan
  plan_options { target = [aws_s3_bucket_policy.media_slot, aws_s3_bucket_policy.replica_slot, aws_s3_bucket_policy.map_origin_slot] }
  variables {
    media_bucket_slots = 8
    map_origin_slots   = 64
    map_cdn_domain     = "tiles.example.test"
    map_origin_users = {
      cdn       = "00000000000000000000000000000010"
      publisher = "00000000000000000000000000000011"
    }
    fence_source_storage = true
  }
  assert {
    condition = (
      length(output.s3_traffic_layout.media) == 8 &&
      length(output.s3_traffic_layout.replica) == 8 &&
      length(output.s3_traffic_layout.map_origins) == 64 &&
      length([for rule in jsondecode(aws_s3_bucket_policy.media_slot["07"].policy).Statement : rule
        if rule.Sid == "DenySourceWriter" && endswith(rule.Resource[1], "-media-07/*")
      ]) == 1 &&
      length([for rule in jsondecode(aws_s3_bucket_policy.replica_slot["07"].policy).Statement : rule
        if rule.Sid == "DenyWarmReplicaErase" && endswith(rule.Resource[0], "-media-replica-07/*")
      ]) == 1 &&
      length([for rule in jsondecode(aws_s3_bucket_policy.map_origin_slot["63"].policy).Statement : rule
        if rule.Sid == "ReadPublishedMap" && endswith(rule.Resource[0], "-map-origin-63/releases/*")
      ]) == 1
    )
    error_message = "Every physical slot needs its own ARN and inherited policy constraints."
  }
}
