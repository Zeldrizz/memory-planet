package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

// Keep batch selection and completion checks on the same content predicate.
const unerasedMemoryData = `state<>'PURGED' OR state_before_trash IS NOT NULL OR title<>'' OR body_markdown<>''
 OR approved_location IS NOT NULL OR location_source IS NOT NULL OR location_accuracy_m IS NOT NULL
 OR place_label IS NOT NULL OR place_provider IS NOT NULL OR place_provider_reference IS NOT NULL
 OR capture_local IS NOT NULL OR capture_utc IS NOT NULL OR capture_timezone IS NOT NULL
 OR capture_offset_minutes IS NOT NULL OR capture_timezone_status<>'NOT_SET'
 OR capture_precision<>'UNKNOWN' OR capture_source IS NOT NULL`

// DeleteAccount advances at most one bounded cleanup batch. Identity retries its
// durable command until every owner has acknowledged completion. The first local
// commit fences all content immediately, independently of cleanup progress.
func (s *Store) DeleteAccount(
	ctx context.Context,
	command wire.DeleteCommand,
	status wire.AccountStatus,
	keys securetoken.Keyring,
) (wire.DeleteReceipt, error) {
	out := wire.DeleteReceipt{
		WorkflowID:    command.WorkflowID,
		OwnerID:       command.OwnerID,
		Generation:    command.Generation,
		RecoveryEpoch: command.RecoveryEpoch,
		Participant:   "memories",
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := refreshSubject(ctx, tx, status); err != nil {
			return err
		}
		var generation int64
		var tombstone bool
		if err := tx.QueryRow(ctx, `SELECT generation,tombstoned FROM app.subjects WHERE id=$1 FOR UPDATE`, command.OwnerID).
			Scan(&generation, &tombstone); err != nil {
			return err
		}
		if !tombstone || generation != command.Generation {
			return fault.New("state_conflict")
		}
		var previous wire.DeleteCommand
		var intent string
		var completed *time.Time
		err := tx.QueryRow(ctx, `SELECT workflow_id::text,owner_id::text,generation,recovery_epoch::text,privacy_intent_id::text,completed_at
   FROM app.account_deletions WHERE owner_id=$1 OR workflow_id=$2`, command.OwnerID, command.WorkflowID).
			Scan(&previous.WorkflowID, &previous.OwnerID, &previous.Generation, &previous.RecoveryEpoch, &intent, &completed)
		if err == nil {
			if previous != command {
				return fault.New("state_conflict")
			}
			if completed != nil {
				out.Fenced = true
				out.Complete = true
				return nil
			}
		} else {
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			intent, err = privacyIntent(
				ctx,
				tx,
				keys,
				command.OwnerID,
				"ACCOUNT_DELETE",
				map[string]string{"owner_id": command.OwnerID},
			)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(
				ctx,
				`INSERT INTO app.account_deletions(workflow_id,owner_id,generation,recovery_epoch,privacy_intent_id)
    VALUES($1,$2,$3,$4,$5)`,
				command.WorkflowID,
				command.OwnerID,
				command.Generation,
				command.RecoveryEpoch,
				intent,
			); err != nil {
				return err
			}
		}
		out.Fenced = true
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.subjects SET handle=NULL,display_name='Deleted account',avatar='planet-sage'
   WHERE id=$1`,
			command.OwnerID,
		); err != nil {
			return err
		}
		pending, err := s.deleteAccountBatch(ctx, tx, command.OwnerID, intent)
		if err != nil {
			return err
		}
		if pending {
			return nil
		}
		var acceptedCommands bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.owner_commands WHERE actor_id=$1 AND state='ACCEPTED')
            OR EXISTS(SELECT 1 FROM app.relationship_commands WHERE actor_id=$1 AND state='ACCEPTED')`, command.OwnerID).Scan(&acceptedCommands); err != nil {
			return err
		}
		if acceptedCommands {
			// The worker must first resolve unknown target effects and erase private input.
			return nil
		}
		var durable bool
		if err = tx.QueryRow(ctx, `SELECT state='DURABLE' AND envelope_hash=journal_reference FROM app.privacy_intents WHERE id=$1`, intent).
			Scan(&durable); err != nil {
			return err
		}
		if !durable {
			return nil
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.account_deletions SET completed_at=now() WHERE workflow_id=$1`,
			command.WorkflowID,
		); err != nil {
			return err
		}
		out.Complete = true
		return nil
	})
	return out, err
}

func (s *Store) deleteAccountBatch(ctx context.Context, tx pgx.Tx, owner, intent string) (bool, error) {
	rows, err := tx.Query(
		ctx,
		`SELECT id::text FROM app.attachment_slots WHERE owner_id=$1 AND NOT terminal ORDER BY id LIMIT 100`,
		owner,
	)
	if err != nil {
		return false, err
	}
	ids := []string{}
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return false, err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return false, err
	}
	for _, id := range ids {
		// The owner fence is held; all slot writers acquire that same owner first.
		current, err := loadSlot(ctx, tx, id, s.Epoch)
		if err != nil {
			return false, err
		}
		if err = saveAction(ctx, tx, current, "DETACH", 0, intent); err != nil {
			return false, err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.attachment_slots SET state='PURGING',terminal=true,generation=generation+1,
   version=version+1,caption='',display_name='',descriptor='{}',updated_at=now() WHERE id=$1`,
			id,
		); err != nil {
			return false, err
		}
	}
	if len(ids) == 100 {
		return true, nil
	}
	scrubbed, err := tx.Exec(ctx, `UPDATE app.attachment_slots SET caption='',display_name='',descriptor='{}'
      WHERE id IN(SELECT id FROM app.attachment_slots WHERE owner_id=$1 AND terminal AND
       (caption<>'' OR display_name<>'' OR descriptor<>'{}'::jsonb) LIMIT 100)`, owner)
	if err != nil {
		return false, err
	}
	if scrubbed.RowsAffected() == 100 {
		return true, nil
	}
	uploadScrub, err := tx.Exec(
		ctx,
		`UPDATE app.upload_sagas SET state='CANCELLED',error_code='state_conflict',
      preparation=preparation-'input',completed_at=now()
      WHERE id IN(SELECT id FROM app.upload_sagas WHERE owner_id=$1 AND preparation ? 'input' LIMIT 100)`,
		owner,
	)
	if err != nil {
		return false, err
	}
	if uploadScrub.RowsAffected() == 100 {
		return true, nil
	}
	tag, err := tx.Exec(
		ctx,
		`UPDATE app.memories SET state='PURGED',state_before_trash=NULL,title='',body_markdown='',
  approved_location=NULL,location_source=NULL,location_accuracy_m=NULL,place_label=NULL,place_provider=NULL,
  place_provider_reference=NULL,capture_local=NULL,capture_utc=NULL,capture_timezone=NULL,capture_offset_minutes=NULL,
  capture_timezone_status='NOT_SET',capture_precision='UNKNOWN',capture_source=NULL,
  lifecycle_generation=lifecycle_generation+1,version=version+1,purged_at=now(),updated_at=now()
  WHERE id IN(SELECT id FROM app.memories WHERE owner_id=$1 AND (`+unerasedMemoryData+`) ORDER BY id LIMIT 100)`,
		owner,
	)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 100 {
		return true, nil
	}

	importFences, err := tx.Exec(ctx, `UPDATE app.import_workflows SET closed=true
        WHERE id IN(SELECT id FROM app.import_workflows WHERE owner_id=$1 AND NOT closed LIMIT 100)`, owner)
	if err != nil {
		return false, err
	}
	if importFences.RowsAffected() == 100 {
		return true, nil
	}

	// Snapshots retain point-in-time PII separately from live memories. Fence
	// every page immediately through the owner, then scrub them in bounded work.
	snapshotScrub, err := tx.Exec(ctx, `UPDATE app.export_snapshots SET state='CLOSED',library=NULL
  WHERE id IN(SELECT id FROM app.export_snapshots WHERE owner_id=$1 AND (state<>'CLOSED' OR library IS NOT NULL) LIMIT 20)`, owner)
	if err != nil {
		return false, err
	}
	if snapshotScrub.RowsAffected() == 20 {
		return true, nil
	}
	snapshotItems, err := tx.Exec(ctx, `DELETE FROM app.export_snapshot_items WHERE ctid IN(
  SELECT i.ctid FROM app.export_snapshot_items i JOIN app.export_snapshots s ON s.id=i.snapshot_id WHERE s.owner_id=$1 LIMIT 100)`, owner)
	if err != nil {
		return false, err
	}
	if snapshotItems.RowsAffected() == 100 {
		return true, nil
	}
	// Table names and predicates are closed literals. Each relation is bounded;
	// the next coordinator retry continues if any batch was full.
	pending := false
	for _, relation := range []struct{ table, predicate string }{
		{"projection_changes", "owner_id=$1"},
		{"friendships", "$1 IN(user_low_id,user_high_id)"},
		{"audience_group_members", "owner_id=$1 OR member_user_id=$1"},
		{"user_blocks", "blocker_id=$1 OR blocked_id=$1"},
		{"category_group_grants", "owner_id=$1"},
		{"memory_tags", "owner_id=$1"},
		{"collection_memories", "owner_id=$1"},
		{"tags", "owner_id=$1"},
		{"collections", "owner_id=$1"},
		{"audience_groups", "owner_id=$1"},
	} {
		result, err := tx.Exec(
			ctx,
			"DELETE FROM app."+relation.table+" WHERE ctid IN(SELECT ctid FROM app."+relation.table+" WHERE "+relation.predicate+" LIMIT 100)",
			owner,
		)
		if err != nil {
			return false, err
		}
		if result.RowsAffected() == 100 {
			return true, nil
		}
	}
	// Categories keep identifier-only shells because memories reference them and
	// the private system category is permanent by invariant.
	result, err := tx.Exec(
		ctx,
		`UPDATE app.access_categories SET name='Deleted',normalized_name=repeat('~',101)||id::text,description=''
  WHERE id IN(SELECT id FROM app.access_categories WHERE owner_id=$1 AND (name<>'Deleted' OR description<>'' OR normalized_name<>(repeat('~',101)||id::text)) LIMIT 100)`,
		owner,
	)
	if err != nil {
		return false, err
	}
	pending = pending || result.RowsAffected() == 100
	return pending, nil
}
