package shards

import _ "embed"

// Schema is installed by each service's own immutable migration sequence.
// Runtime roles receive EXECUTE on its guards, never direct metadata writes.
//
//go:embed schema.sql
var Schema string

const OwnerBucketSignature = "runtime.owner_bucket(owner_id uuid)"
const RequireBucketSignature = "runtime.require_bucket(requested_bucket integer, requested_service text, requested_shard text, requested_generation bigint, requested_epoch uuid)"

// GlobalSchema guards public reference data and technical scheduling scans.
//
//go:embed global.sql
var GlobalSchema string

const ShardSignature = "runtime.require_shard(requested_service text, requested_shard text, requested_epoch uuid)"

const CurrentBucketsSignature = "runtime.current_buckets(requested_service text, requested_shard text, requested_epoch uuid, requested_buckets integer[], requested_generations bigint[])"
