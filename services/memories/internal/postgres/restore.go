package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/privacysink"
)

// ReplayRestriction only narrows access. It does not re-emit user commands or
// manufacture fresh journal events for an already acknowledged restriction.
func ReplayRestriction(ctx context.Context, tx pgx.Tx, event privacysink.Verified, t wire.Restriction) error {
	covered, err := localRestrictionCovered(ctx, tx, event)
	if err != nil || covered {
		return err
	}
	i := event.Intent
	switch i.Action {
	case "ACCOUNT_DELETE":
		_, err := tx.Exec(ctx, `INSERT INTO app.subjects(id,state,generation,version,tombstoned)
   VALUES($1,'DELETING',greatest($2::bigint,1),1,true) ON CONFLICT(id) DO UPDATE SET
   state=CASE WHEN app.subjects.state='DELETED' THEN 'DELETED' ELSE 'DELETING' END,
   tombstoned=true,generation=greatest(app.subjects.generation,$2),handle=NULL,
   display_name='Deleted account',updated_at=now()`, i.OwnerID, i.Generation)
		return err
	case "MEMORY_PRIVATE", "MEMORY_TRASH", "MEMORY_PURGE":
		return replayMemory(ctx, tx, event, t)
	case "MEDIA_PURGE":
		return replayAttachmentPurge(ctx, tx, i.OwnerID, t.AssetID)
	case "MEDIA_ORIGINAL_PURGE":
		_, err := tx.Exec(ctx, `UPDATE app.attachment_slots SET descriptor=descriptor||
   '{"original_available":false,"retryable":false,"source_quality":"OPTIMIZED"}'::jsonb,
   version=version+1,updated_at=now() WHERE owner_id=$1 AND id=$2 AND NOT terminal`, i.OwnerID, t.AssetID)
		return err
	case "COLLECTION_PRIVATE":
		if _, err := tx.Exec(ctx, `DELETE FROM app.collection_members WHERE collection_id=$2 AND EXISTS(SELECT 1 FROM app.collections WHERE id=$2 AND owner_id=$1)`, i.OwnerID, t.CollectionID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE app.collections SET share_with_friends=false,collaborative=false,
            access_category_id=NULL,version=version+1,updated_at=now() WHERE owner_id=$1 AND id=$2`, i.OwnerID, t.CollectionID)
		return err
	case "CATEGORY_PRIVATE", "CATEGORY_DELETE":
		return replayCategory(ctx, tx, event, t)
	case "GROUP_DELETE":
		_, err := tx.Exec(ctx, `DELETE FROM app.audience_groups WHERE owner_id=$1 AND id=$2`, i.OwnerID, t.ID)
		return err
	case "MEMBERSHIP_REMOVE":
		_, err := tx.Exec(
			ctx,
			`DELETE FROM app.audience_group_members WHERE owner_id=$1 AND group_id=$2 AND member_user_id=$3`,
			i.OwnerID,
			t.GroupID,
			t.MemberID,
		)
		return err
	case "PERSON_BLOCK", "PERSON_UNFRIEND":
		return replayFriendship(ctx, tx, event, t)
	}
	return nil // The wire vocabulary was validated before dispatch to any owner.
}

func replayMemory(ctx context.Context, tx pgx.Tx, event privacysink.Verified, t wire.Restriction) error {
	i := event.Intent
	state := "DRAFT"
	if i.Action == "MEMORY_TRASH" {
		state = "TRASHED"
	}
	if i.Action == "MEMORY_PURGE" {
		state = "PURGING"
	}
	updated, err := tx.Exec(ctx, `UPDATE app.memories SET access_category_id=(SELECT id FROM app.access_categories
  WHERE owner_id=$1 AND is_private_system),state=CASE WHEN state='TRASHED' AND $3='DRAFT' THEN state ELSE $3 END,
  lifecycle_generation=lifecycle_generation+1,version=version+1,updated_at=now(),
  approved_location=CASE WHEN $4 THEN NULL ELSE approved_location END,
  location_source=CASE WHEN $4 THEN NULL ELSE location_source END,
  location_accuracy_m=CASE WHEN $4 THEN NULL ELSE location_accuracy_m END,
  place_label=CASE WHEN $4 THEN NULL ELSE place_label END,
  place_provider=CASE WHEN $4 THEN NULL ELSE place_provider END,
  place_provider_reference=CASE WHEN $4 THEN NULL ELSE place_provider_reference END,
  trashed_at=CASE WHEN $3='TRASHED' THEN $5::timestamptz ELSE trashed_at END,
  purge_after=CASE WHEN $3='TRASHED' THEN $5::timestamptz+interval '30 days'
   WHEN $3='PURGING' THEN now() ELSE purge_after END
  WHERE owner_id=$1 AND id=$2 AND state NOT IN ('PURGING','PURGED')`, i.OwnerID, t.MemoryID, state, t.ClearLocation, i.CreatedAt)
	if err != nil {
		return err
	}
	if i.Action == "MEMORY_PURGE" && updated.RowsAffected() > 0 {
		if err := retainReplayedMemoryPurge(ctx, tx, event); err != nil {
			return err
		}
	}
	// A stale album grant bypasses the private category, even for a draft.
	if i.Action == "MEMORY_PRIVATE" && updated.RowsAffected() > 0 {
		if err := detachMemoryFromCollections(ctx, tx, i.OwnerID, t.MemoryID); err != nil {
			return err
		}
	}
	// Retained READY descriptors follow the new lifecycle; incomplete callbacks
	// stay fenced until the cross-owner restore reconciler assigns a new epoch.
	_, err = tx.Exec(ctx, `UPDATE app.attachment_slots a SET memory_generation=m.lifecycle_generation,
  state=CASE WHEN m.state IN ('PURGING','PURGED') THEN 'PURGING'
   WHEN a.state='RESERVED' THEN 'CANCELLED' WHEN a.state='READY' THEN a.state ELSE 'FAILED' END,
  terminal=terminal OR m.state IN ('PURGING','PURGED') OR a.state='RESERVED',
  generation=generation+CASE WHEN m.state IN ('PURGING','PURGED') OR a.state<>'READY' THEN 1 ELSE 0 END,
  version=a.version+1,updated_at=now() FROM app.memories m
  WHERE a.memory_id=m.id AND a.owner_id=$1 AND m.id=$2 AND NOT a.terminal`, i.OwnerID, t.MemoryID)
	return err
}

func replayAttachmentPurge(ctx context.Context, tx pgx.Tx, owner, asset string) error {
	if _, err := tx.Exec(ctx, `UPDATE app.memories SET state='DRAFT',version=version+1 WHERE owner_id=$1
  AND state='PUBLISHED' AND id IN (SELECT memory_id FROM app.attachment_slots WHERE owner_id=$1 AND id=$2)`, owner, asset); err != nil {
		return err
	}
	_, err := tx.Exec(
		ctx,
		`UPDATE app.attachment_slots SET state='PURGING',terminal=true,generation=generation+1,
  version=version+1,updated_at=now() WHERE owner_id=$1 AND id=$2 AND NOT terminal`,
		owner,
		asset,
	)
	return err
}

func replayCategory(ctx context.Context, tx pgx.Tx, event privacysink.Verified, t wire.Restriction) error {
	id := t.CategoryID
	if event.Intent.Action == "CATEGORY_DELETE" {
		id = t.ID
	}
	if _, err := tx.Exec(
		ctx,
		`DELETE FROM app.category_group_grants WHERE owner_id=$1 AND category_id=$2`,
		event.Intent.OwnerID,
		id,
	); err != nil {
		return err
	}
	if event.Intent.Action != "CATEGORY_DELETE" {
		return nil
	}
	_, err := tx.Exec(ctx, `UPDATE app.memories SET access_category_id=(SELECT id FROM app.access_categories
  WHERE owner_id=$1 AND is_private_system),version=version+1 WHERE owner_id=$1 AND access_category_id=$2`, event.Intent.OwnerID, id)
	return err
}

func replayFriendship(ctx context.Context, tx pgx.Tx, event privacysink.Verified, t wire.Restriction) error {
	owner := event.Intent.OwnerID
	for _, sql := range []string{
		`DELETE FROM app.friendships WHERE user_low_id=least($1::uuid,$2::uuid) AND user_high_id=greatest($1::uuid,$2::uuid)`,
		`DELETE FROM app.audience_group_members WHERE (owner_id=$1 AND member_user_id=$2) OR (owner_id=$2 AND member_user_id=$1)`,
	} {
		if _, err := tx.Exec(ctx, sql, owner, t.PeerID); err != nil {
			return err
		}
	}
	if event.Intent.Action != "PERSON_BLOCK" {
		return nil
	}
	_, err := tx.Exec(ctx, `INSERT INTO app.user_blocks(blocker_id,blocked_id) SELECT $1,$2
  WHERE EXISTS(SELECT 1 FROM app.subjects WHERE id=$1) AND EXISTS(SELECT 1 FROM app.subjects WHERE id=$2)
  ON CONFLICT DO NOTHING`, owner, t.PeerID)
	return err
}
