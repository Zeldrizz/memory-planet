package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	identity "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/memories/internal/deletion"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/securetoken"
)

// DeleteAccount fences and scrubs only the owner's authoritative primary.
// Fresh Identity facts are supplied by deletion.Service before this SQL root.
func (r *RoutedOwnerServices) DeleteAccount(ctx context.Context, command identity.DeleteCommand, status identity.AccountStatus, keys securetoken.Keyring) (identity.DeleteReceipt, error) {
	if err := validateOwnerFact(command.OwnerID, status); err != nil {
		return identity.DeleteReceipt{}, err
	}
	if !canonicalID(command.WorkflowID) || !canonicalID(command.RecoveryEpoch) || command.Generation < 1 {
		return identity.DeleteReceipt{}, fault.New("invalid_request")
	}
	if command.RecoveryEpoch != r.reads.router.Catalog().Epoch() || command.Generation != status.Generation || status.State != "DELETING" && status.State != "DELETED" {
		return identity.DeleteReceipt{}, fault.New("state_conflict")
	}
	var out identity.DeleteReceipt
	err := r.reads.ownedSQL(ctx, command.OwnerID, func(ctx context.Context, store *Store, tx pgx.Tx) error {
		// Check a retained proof before trusting its completed marker. An absent
		// first-time workflow is allowed; an existing damaged intent is not.
		if _, err := verifyAccountDeletion(ctx, tx, command, keys, false); err != nil {
			return err
		}
		var err error
		out, err = store.DeleteAccount(ctx, command, status, keys)
		if err != nil {
			return err
		}
		if out.WorkflowID != command.WorkflowID || out.OwnerID != command.OwnerID || out.Generation != command.Generation ||
			out.RecoveryEpoch != command.RecoveryEpoch || out.Participant != "memories" || !out.Fenced {
			return fault.New("dependency_unavailable")
		}
		durable, err := verifyAccountDeletion(ctx, tx, command, keys, true)
		if err != nil {
			return err
		}
		if out.Complete {
			if !durable {
				return fault.New("dependency_unavailable")
			}
			return verifyErasedOwner(ctx, tx, command.OwnerID, command.Generation)
		}
		return nil
	})
	if err != nil {
		return identity.DeleteReceipt{}, err
	}
	return out, nil
}

func verifyAccountDeletion(ctx context.Context, tx pgx.Tx, command identity.DeleteCommand, keys securetoken.Keyring, required bool) (bool, error) {
	var previous identity.DeleteCommand
	var intentID, owner, action, state string
	var envelope []byte
	var hash, reference *string
	err := tx.QueryRow(ctx, `SELECT a.workflow_id::text,a.owner_id::text,a.generation,a.recovery_epoch::text,
  a.privacy_intent_id::text,p.owner_id::text,p.action,p.state,p.envelope,p.envelope_hash,p.journal_reference
  FROM app.account_deletions a LEFT JOIN app.privacy_intents p ON p.id=a.privacy_intent_id WHERE a.owner_id=$1`, command.OwnerID).Scan(
		&previous.WorkflowID, &previous.OwnerID, &previous.Generation, &previous.RecoveryEpoch, &intentID, &owner, &action, &state, &envelope, &hash, &reference)
	if errors.Is(err, pgx.ErrNoRows) && !required {
		return false, nil
	}
	if err != nil {
		return false, fault.Wrap("dependency_unavailable", err)
	}
	if previous != command {
		return false, fault.New("state_conflict")
	}
	if owner != command.OwnerID || action != "ACCOUNT_DELETE" || hash == nil || *hash != privacy.HexHash(envelope) || state != "PENDING" && state != "DURABLE" {
		return false, fault.New("dependency_unavailable")
	}
	var frame privacy.Envelope
	if decodeOwnerJSON(envelope, &frame) != nil || frame.SchemaVersion != 2 || frame.Producer != "memories" || frame.ID != intentID {
		return false, fault.New("dependency_unavailable")
	}
	canonical, err := frame.Encode()
	if err != nil || !bytes.Equal(canonical, envelope) {
		return false, fault.New("dependency_unavailable")
	}
	intent, err := privacysink.Decrypt(keys, frame)
	if err != nil || intent.OwnerID != owner || intent.Generation != command.Generation || intent.Action != action || intent.CreatedAt.IsZero() {
		return false, fault.New("dependency_unavailable")
	}
	var targets struct {
		OwnerID string `json:"owner_id"`
	}
	if json.Unmarshal(intent.Targets, &targets) != nil || targets.OwnerID != owner {
		return false, fault.New("dependency_unavailable")
	}
	return state == "DURABLE" && reference != nil && *reference == *hash, nil
}

// Completion is a verifiable state, not just a timestamp. Identifier-only
// tombstones and pending physical cleanup actions remain fenced and replayable.
func verifyErasedOwner(ctx context.Context, tx pgx.Tx, owner string, generation int64) error {
	var erased bool
	err := tx.QueryRow(ctx, `SELECT
  EXISTS(SELECT 1 FROM app.subjects WHERE id=$1 AND tombstoned AND generation=$2 AND handle IS NULL AND display_name='Deleted account')
  AND NOT EXISTS(SELECT 1 FROM app.memories WHERE owner_id=$1 AND (`+unerasedMemoryData+`))
  AND NOT EXISTS(SELECT 1 FROM app.attachment_slots WHERE owner_id=$1 AND (NOT terminal OR caption<>'' OR display_name<>'' OR descriptor<>'{}'::jsonb))
  AND NOT EXISTS(SELECT 1 FROM app.upload_sagas WHERE owner_id=$1 AND preparation ? 'input')
  AND NOT EXISTS(SELECT 1 FROM app.export_snapshots WHERE owner_id=$1 AND (state<>'CLOSED' OR library IS NOT NULL))
  AND NOT EXISTS(SELECT 1 FROM app.export_snapshot_items i JOIN app.export_snapshots s ON s.id=i.snapshot_id WHERE s.owner_id=$1)
  AND NOT EXISTS(SELECT 1 FROM app.import_workflows WHERE owner_id=$1 AND NOT closed)
  AND NOT EXISTS(SELECT 1 FROM app.tags WHERE owner_id=$1)
  AND NOT EXISTS(SELECT 1 FROM app.collections WHERE owner_id=$1)
  AND NOT EXISTS(SELECT 1 FROM app.audience_groups WHERE owner_id=$1)
  AND NOT EXISTS(SELECT 1 FROM app.access_categories WHERE owner_id=$1 AND (name<>'Deleted' OR description<>''))
  AND NOT EXISTS(SELECT 1 FROM app.owner_commands WHERE actor_id=$1 AND state='ACCEPTED')
  AND NOT EXISTS(SELECT 1 FROM app.relationship_commands WHERE actor_id=$1 AND state='ACCEPTED')`, owner, generation).Scan(&erased)
	if err != nil {
		return fault.Wrap("dependency_unavailable", err)
	}
	if !erased {
		return fault.New("dependency_unavailable")
	}
	return nil
}

var _ deletion.Repository = (*RoutedOwnerServices)(nil)
