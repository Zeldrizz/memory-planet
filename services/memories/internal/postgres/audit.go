package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/events"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/events"
	"memoryplanet/platform/fault"
)

// Every owned mutation advances a monotonically increasing owner revision. The
// event has identifiers only; a projector obtains private data through a scoped
// snapshot API and can prove completeness against this authoritative revision.
func audit(ctx context.Context, tx pgx.Tx, owner, action, kind, id string, version int64) error {
	return auditAs(ctx, tx, owner, owner, action, kind, id, version)
}

func auditAs(ctx context.Context, tx pgx.Tx, owner, actor, action, kind, id string, version int64) error {
	return auditChange(ctx, tx, owner, actor, action, kind, id, version, nil)
}

func auditChange(ctx context.Context, tx pgx.Tx, owner, actor, action, kind, id string, version int64, fields []string) error {
	if fields == nil {
		fields = []string{}
	}
	details, err := json.Marshal(map[string]any{"fields": fields})
	if err != nil {
		return err
	}
	if _, err := tx.Exec(
		ctx,
		`INSERT INTO app.audit_events(owner_id,actor_id,action,entity_type,entity_id,entity_version,memory_id,safe_details)
  VALUES($1,nullif($6,'')::uuid,$2,$3,$4,$5,
    CASE WHEN $3='memory' THEN $4::uuid WHEN $3='media' THEN
      (SELECT memory_id FROM app.attachment_slots WHERE id=$4::uuid) END,$7)`,
		owner,
		action,
		kind,
		id,
		version, actor, details,
	); err != nil {
		return err
	}
	var revision, generation int64
	var epoch string
	if err := tx.QueryRow(ctx, `UPDATE app.owner_revisions SET spatial_revision=spatial_revision+1
  WHERE owner_id=$1 RETURNING spatial_revision`, owner).Scan(&revision); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fault.Wrap("dependency_unavailable", err)
		}
		return err
	}
	if err := recordProjectionChange(ctx, tx, owner, revision, kind, id); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, `SELECT generation,current_setting('app.recovery_epoch') FROM app.subjects WHERE id=$1`, owner).
		Scan(&generation, &epoch); err != nil {
		return err
	}
	data, err := json.Marshal(map[string]string{"entity_id": id, "entity_type": kind, "action": action})
	if err != nil {
		return err
	}
	return events.Append(
		ctx,
		tx,
		wire.Envelope{
			ID:               uuid.NewString(),
			Type:             "memories.owner.changed.v1",
			SchemaVersion:    1,
			Producer:         "memories",
			AggregateType:    "owner",
			AggregateID:      owner,
			AggregateVersion: revision,
			Generation:       generation,
			OwnerID:          owner,
			RecoveryEpoch:    epoch,
			OccurredAt:       time.Now(),
			CorrelationID:    correlation.From(ctx),
			Data:             data,
		},
	)
}
