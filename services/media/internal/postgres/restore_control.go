package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	quota "memoryplanet/contracts/administration"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/shards"
)

type mediaControlRestore struct {
	source, target         *shards.Catalog
	sourceHash, targetHash [32]byte
	shard                  string
}

// RebindRestoreControl preserves the payloads and ordering of persistent quota
// work. Only application-epoch and catalogue bindings move to the new region.
func RebindRestoreControl(ctx context.Context, tx pgx.Tx, p wire.ActivationPlan) error {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if stamp != p.Stamp || p.Layout == nil {
		return errors.New("Media control recovery stamp differs")
	}
	r, err := mediaControlCatalogues(p.Layout, stamp.Epoch)
	if err != nil {
		return err
	}
	var phase string
	if err = tx.QueryRow(ctx, `SELECT s.shard_id,b.phase
FROM runtime.shard_identity s CROSS JOIN runtime.recovery_barrier b
WHERE s.singleton AND s.service='media' AND s.recovery_epoch=$1 AND b.singleton`,
		r.source.Epoch()).Scan(&r.shard, &phase); err != nil {
		return err
	}
	if _, found := p.Layout.Primaries["media/"+r.shard]; !found {
		return errors.New("Media control rebind found an unlisted primary")
	}
	var saved bool
	err = tx.QueryRow(ctx, `SELECT source_epoch=$2 AND target_epoch=$3 AND source_hash=$4 AND target_hash=$5
    AND control_shard=$6 AND map_version=$7 AND rebound_at IS NOT NULL
FROM app.restore_media_control WHERE restore_id=$1 FOR UPDATE`, stamp.RestoreID, r.source.Epoch(),
		r.target.Epoch(), r.sourceHash[:], r.targetHash[:], r.source.ControlShard(), r.source.Version()).Scan(&saved)
	if err == nil {
		if !saved {
			return errors.New("Media control rebind differs from the recorded plan")
		}
		_, err = r.verify(ctx, tx, r.target)
		return err
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if phase != "RESTORING" {
		return errors.New("Media control rebind requires the closed restore phase")
	}
	version, err := r.verify(ctx, tx, r.source)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO app.restore_media_control
(restore_id,source_epoch,target_epoch,source_hash,target_hash,source_policy_version,control_shard,map_version)
VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, stamp.RestoreID, r.source.Epoch(), r.target.Epoch(), r.sourceHash[:],
		r.targetHash[:], version, r.source.ControlShard(), r.source.Version()); err != nil {
		return err
	}
	if err = r.apply(ctx, tx); err != nil {
		return err
	}
	if _, err = r.verify(ctx, tx, r.target); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE app.restore_media_control SET rebound_at=now() WHERE restore_id=$1`, stamp.RestoreID)
	return err
}

func mediaControlCatalogues(layout *wire.ActivationLayout, epoch string) (mediaControlRestore, error) {
	out := mediaControlRestore{}
	spec := shards.Spec{Format: 1, Service: "media", MapVersion: layout.MediaControl.MapVersion,
		ControlShard: layout.MediaControl.Shard, RecoveryEpoch: layout.SourceEpoch}
	for _, primary := range layout.Primaries {
		if primary.Owner != "media" {
			continue
		}
		spec.Shards = append(spec.Shards, shards.Endpoint{ID: primary.Shard, DSNFile: primary.Shard + ".dsn"})
		for _, span := range primary.Buckets {
			spec.Placements = append(spec.Placements, shards.Placement{
				First: span.First, Last: span.Last, ShardID: primary.Shard, Generation: span.Generation,
			})
		}
	}
	var err error
	out.source, err = shards.NewCatalog(spec)
	if err != nil {
		return out, err
	}
	spec.RecoveryEpoch = epoch
	out.target, err = shards.NewCatalog(spec)
	if err != nil {
		return out, err
	}
	out.sourceHash, out.targetHash = out.source.ControlCommitment(), out.target.ControlCommitment()
	return out, nil
}

func (r mediaControlRestore) verify(ctx context.Context, tx pgx.Tx, c *shards.Catalog) (int64, error) {
	var seed quotaPolicySeed
	var head quota.Policy
	err := tx.QueryRow(ctx, `SELECT s.shard_id,s.control_shard,s.recovery_epoch::text,s.map_version,s.catalogue_hash,
    s.version,s.default_limit_bytes,s.ready,h.version,h.default_limit_bytes
FROM app.quota_policy_genesis s CROSS JOIN app.storage_policy h WHERE s.singleton AND h.singleton`).
		Scan(&seed.shard, &seed.control, &seed.epoch, &seed.mapVersion, &seed.digest,
			&seed.policy.Version, &seed.policy.DefaultLimitBytes, &seed.ready, &head.Version, &head.DefaultLimitBytes)
	if err != nil {
		return 0, err
	}
	localControl := r.shard == c.ControlShard()
	if !quotaSeedMatches(seed, c, r.shard, seed.policy) || seed.ready != localControl {
		return 0, errors.New("restored quota genesis differs from the verified catalogue")
	}
	if err = verifyQuotaPolicyHistory(ctx, tx, seed, head); err != nil {
		return 0, err
	}
	h := c.ControlCommitment()
	var matched bool
	var capacity int64
	err = tx.QueryRow(ctx, `SELECT
    (r.shard_id,r.control_shard,r.recovery_epoch,r.map_version,r.catalogue_hash,r.policy_version,r.policy_limit)
       = ($1::text,$2::text,$3::uuid,$4::bigint,$5::bytea,$6::bigint,$7::bigint)
    AND (p.service,p.control_shard,p.recovery_epoch,p.map_version,p.catalogue_hash,p.ready)
       = ('media'::text,$2::text,$3::uuid,$4::bigint,$5::bytea,$8::boolean)
    AND NOT EXISTS(SELECT 1 FROM app.quota_commands WHERE recovery_epoch IS DISTINCT FROM $3)
    AND NOT EXISTS(SELECT 1 FROM app.quota_override_receipts WHERE recovery_epoch IS DISTINCT FROM $3)
    AND NOT EXISTS(SELECT 1 FROM app.archive_admission_receipts WHERE recovery_epoch IS DISTINCT FROM $3)
    AND NOT EXISTS(SELECT 1 FROM app.archive_absence_fences WHERE recovery_epoch IS DISTINCT FROM $3),
    r.archive_capacity
FROM app.media_runtime_genesis r CROSS JOIN runtime.control_placement p
WHERE r.singleton AND p.singleton`, r.shard, c.ControlShard(), c.Epoch(), c.Version(), h[:],
		seed.policy.Version, seed.policy.DefaultLimitBytes, localControl).Scan(&matched, &capacity)
	if err != nil {
		return 0, err
	}
	if !matched {
		return 0, errors.New("restored Media runtime declaration or quota receipts differ")
	}
	if localControl {
		err = verifyRestoredControlLedger(ctx, tx, c, capacity)
	} else {
		var absent bool
		err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.quota_coordinator_genesis)
  AND NOT EXISTS(SELECT 1 FROM app.quota_coordinator_state)
  AND NOT EXISTS(SELECT 1 FROM app.quota_workflows)
  AND NOT EXISTS(SELECT 1 FROM app.archive_global_capacity)
  AND NOT EXISTS(SELECT 1 FROM app.archive_global_reservations)`).Scan(&absent)
		if err == nil && !absent {
			err = errors.New("Media control data exists on a non-control primary")
		}
	}
	return head.Version, err
}

func verifyRestoredControlLedger(ctx context.Context, tx pgx.Tx, c *shards.Catalog, capacity int64) error {
	if err := checkExistingArchiveCapacity(ctx, tx, capacity); err != nil {
		return err
	}
	h := c.ControlCommitment()
	targets, _ := json.Marshal(quotaTargets(c))
	var matched bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.quota_coordinator_genesis
    WHERE singleton AND recovery_epoch=$1 AND map_version=$2 AND catalogue_hash=$3 AND targets=$4::jsonb)
  AND EXISTS(SELECT 1 FROM app.quota_coordinator_state s WHERE s.singleton AND
    (s.active_id IS NULL OR EXISTS(SELECT 1 FROM app.quota_workflows w WHERE w.id=s.active_id AND w.state<>'COMPLETE')))
  AND EXISTS(SELECT 1 FROM app.archive_capacity_reconciliation WHERE singleton)
  AND NOT EXISTS(SELECT 1 FROM app.archive_global_reservations WHERE recovery_epoch IS DISTINCT FROM $1)
  AND NOT EXISTS(SELECT 1 FROM app.quota_workflows WHERE state<>'COMPLETE'
    AND (recovery_epoch<>$1 OR map_version<>$2 OR catalogue_hash<>$3 OR targets<>$4::jsonb))`,
		c.Epoch(), c.Version(), h[:], targets).Scan(&matched)
	if err == nil && !matched {
		return errors.New("restored Media queue or capacity ledger differs")
	}
	return err
}

func (r mediaControlRestore) apply(ctx context.Context, tx pgx.Tx) error {
	for _, statement := range []string{
		`UPDATE app.quota_policy_revisions SET recovery_epoch=$2 WHERE recovery_epoch=$1`,
		`UPDATE app.quota_commands SET recovery_epoch=$2 WHERE recovery_epoch=$1`,
		`UPDATE app.quota_override_receipts SET recovery_epoch=$2 WHERE recovery_epoch=$1`,
		`UPDATE app.archive_absence_fences SET recovery_epoch=$2 WHERE recovery_epoch=$1`,
		`UPDATE app.archive_global_reservations SET recovery_epoch=$2 WHERE recovery_epoch=$1`,
	} {
		if _, err := tx.Exec(ctx, statement, r.source.Epoch(), r.target.Epoch()); err != nil {
			return err
		}
	}
	for _, statement := range []string{
		`UPDATE runtime.control_placement SET recovery_epoch=$2,catalogue_hash=$3 WHERE recovery_epoch=$1`,
		`UPDATE app.quota_policy_genesis SET recovery_epoch=$2,catalogue_hash=$3 WHERE recovery_epoch=$1`,
		`UPDATE app.media_runtime_genesis SET recovery_epoch=$2,catalogue_hash=$3 WHERE recovery_epoch=$1`,
		`UPDATE app.quota_coordinator_genesis SET recovery_epoch=$2,catalogue_hash=$3 WHERE recovery_epoch=$1`,
		`UPDATE app.quota_workflows SET recovery_epoch=$2,catalogue_hash=$3 WHERE recovery_epoch=$1 AND state<>'COMPLETE'`,
	} {
		if _, err := tx.Exec(ctx, statement, r.source.Epoch(), r.target.Epoch(), r.targetHash[:]); err != nil {
			return err
		}
	}
	if err := rebindArchiveAdmissions(ctx, tx, r.source.Epoch(), r.target.Epoch()); err != nil {
		return err
	}
	if r.shard != r.target.ControlShard() {
		return nil
	}
	_, err := tx.Exec(ctx, `UPDATE app.quota_coordinator_state SET lease_token=NULL,lease_until=NULL WHERE singleton;
UPDATE app.archive_capacity_reconciliation SET cursor_id=NULL,lease_token=NULL,lease_until=NULL,leased_through=NULL WHERE singleton`)
	return err
}
