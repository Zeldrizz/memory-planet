package shards

import _ "embed"

// Schema is installed by each service's own immutable migration sequence.
// Runtime roles receive EXECUTE on its guards, never direct metadata writes.
//
//go:embed schema.sql
var Schema string

const OwnerBucketSignature = "runtime.owner_bucket(owner_id uuid)"
const RequireBucketSignature = "runtime.require_bucket(requested_bucket integer, requested_service text, requested_shard text, requested_generation bigint, requested_epoch uuid)"
