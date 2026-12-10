# Evaluate the actual bucket policy JSON without any S3 requests.
mock_provider "selectel" {}
mock_provider "selectel" { alias = "regional" }
mock_provider "openstack" {}
mock_provider "openstack" { alias = "regional" }
mock_provider "aws" { alias = "primary" }
mock_provider "aws" { alias = "backup" }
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
  journal_ledger_id = "f144beaa-f9a2-467d-8daf-9f951423b43a"
  s3_user_ids = {
    manager         = "00000000000000000000000000000001"
    media           = "00000000000000000000000000000002"
    cors            = "00000000000000000000000000000003"
    postgres_backup = "00000000000000000000000000000004"
    witness_runtime = "00000000000000000000000000000005"
    witness_control = "00000000000000000000000000000006"
    annual_writer   = "00000000000000000000000000000007"
    recovery        = "00000000000000000000000000000008"
  }
}
run "purpose_scoped_storage_policies" {
  command = plan
  plan_options {
    target = [aws_s3_bucket_policy.media, aws_s3_bucket_policy.backup, aws_s3_bucket_policy.witness, aws_s3_bucket_policy.annual]
  }
  assert {
    condition = alltrue([for policy in [
      jsondecode(aws_s3_bucket_policy.media.policy), jsondecode(aws_s3_bucket_policy.backup.policy),
      jsondecode(aws_s3_bucket_policy.witness.policy), jsondecode(aws_s3_bucket_policy.annual.policy)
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
      aws_s3_bucket_versioning.media.versioning_configuration[0].status == "Enabled" &&
      aws_s3_bucket_versioning.backup.versioning_configuration[0].status == "Enabled" &&
      aws_s3_bucket_versioning.witness.versioning_configuration[0].status == "Enabled" &&
      aws_s3_bucket_versioning.annual.versioning_configuration[0].status == "Enabled" &&
      !aws_s3_bucket.witness.force_destroy && !aws_s3_bucket.annual.force_destroy &&
      length(toset(values(local.storage_buckets))) == 4
    )
    error_message = "Four distinct versioned buckets must retain their data on ordinary resource removal."
  }
}
run "missing_identities_block_bucket_policies" {
  command = plan
  plan_options { target = [aws_s3_bucket_policy.media, aws_s3_bucket_policy.backup, aws_s3_bucket_policy.witness, aws_s3_bucket_policy.annual] }
  variables { s3_user_ids = null }
  expect_failures = [aws_s3_bucket_policy.media, aws_s3_bucket_policy.backup, aws_s3_bucket_policy.witness, aws_s3_bucket_policy.annual]
}
run "missing_ledger_blocks_witness_policy" {
  command = plan
  plan_options { target = [aws_s3_bucket_policy.witness] }
  variables { journal_ledger_id = "" }
  expect_failures = [aws_s3_bucket_policy.witness]
}
