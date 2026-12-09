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

// BatchSchema pins every owner bucket of a same-primary private read.
//
//go:embed batch.sql
var BatchSchema string

const RequireBucketsSignature = "runtime.require_buckets(requested_buckets integer[], requested_service text, requested_shard text, requested_generations bigint[], requested_epoch uuid)"

// PreparedSchema is opt-in. Only services with a durable two-phase coordinator
// install these receipts and the narrowly scoped resolution guard.
//
//go:embed prepared.sql
var PreparedSchema string

const PreparedIdentitySignature = "runtime.require_prepared_identity(requested_service text, requested_shard text, requested_epoch uuid)"

// ControlSchema is an opt-in capability for deployment-wide service ledgers.
// A service installs it as a new immutable migration before selecting a control
// primary in its catalogue.
//
//go:embed control.sql
var ControlSchema string

const RequireControlSignature = "runtime.require_control(requested_service text, requested_shard text, requested_epoch uuid, requested_version bigint, requested_commitment bytea)"
