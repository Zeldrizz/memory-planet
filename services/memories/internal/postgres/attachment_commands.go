package postgres

import (
	"context"
	"encoding/json"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

func (s *Store) slotForCommand(ctx context.Context, tx pgx.Tx, owner, id string) (slot, error) {
	var memoryID string
	if err := tx.QueryRow(ctx, `SELECT memory_id::text FROM app.attachment_slots WHERE id=$1`, id).
		Scan(&memoryID); err != nil {
		return slot{}, err
	}
	record, err := lockedEditableMemory(ctx, tx, owner, memoryID)
	if err != nil {
		return slot{}, err
	}
	if record.State != "DRAFT" && record.State != "PUBLISHED" {
		return slot{}, fault.New("resource_not_found")
	}
	current, err := loadSlot(ctx, tx, id, s.Epoch)
	if err != nil {
		return current, err
	}
	if current.Terminal || current.State == "RESERVED" ||
		current.Fence.MemoryGeneration != record.Generation {
		return current, fault.New("resource_not_found")
	}
	return current, nil
}
func keepPublishedContent(ctx context.Context, tx pgx.Tx, current slot) error {
	var empty bool
	if err := tx.QueryRow(ctx, `SELECT state='PUBLISHED' AND btrim(title)='' AND btrim(body_markdown)=''
  AND NOT EXISTS(SELECT 1 FROM app.attachment_slots WHERE memory_id=m.id AND id<>$2 AND state='READY' AND NOT terminal)
  FROM app.memories m WHERE id=$1`, current.Fence.MemoryID, current.Fence.AssetID).Scan(&empty); err != nil {
		return err
	}
	if empty {
		return fault.New("empty_published_memory")
	}
	return nil
}
func saveAction(ctx context.Context, tx pgx.Tx, current slot, kind string, next int64, intent string) error {
	action := wire.Action{
		ID:             uuid.NewString(),
		Fence:          current.Fence,
		Kind:           kind,
		ManifestID:     current.Descriptor.ManifestID,
		NextGeneration: next,
	}
	encoded, err := json.Marshal(action.Fence)
	if err != nil {
		return err
	}
	err = tx.QueryRow(ctx, `INSERT INTO app.attachment_actions(id,asset_id,owner_id,kind,fence,manifest_id,next_generation,privacy_intent_id)
      VALUES($1,$2,$3,$4,$5,nullif($6,'')::uuid,nullif($7,0),nullif($8,'')::uuid)
      ON CONFLICT(asset_id,kind,fence) DO UPDATE SET id=app.attachment_actions.id
      WHERE app.attachment_actions.manifest_id IS NOT DISTINCT FROM excluded.manifest_id
       AND app.attachment_actions.next_generation IS NOT DISTINCT FROM excluded.next_generation
      RETURNING id::text`, action.ID, current.Fence.AssetID, current.Fence.OwnerID, kind, encoded, action.ManifestID, next, intent).
		Scan(&action.ID)
	if err != nil {
		return err
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,aggregate_generation,dedupe_key,max_attempts)
     VALUES($1,'ATTACHMENT_ACTION','attachment_action',$2,$3,$4,2147483647) ON CONFLICT(dedupe_key) DO NOTHING`,
		current.Fence.OwnerID,
		action.ID,
		current.Fence.AssetGeneration,
		"attachment-action:"+action.ID,
	)
	return err
}

func (s *Store) UpdateMedia(
	ctx context.Context,
	c memory.Command,
	id string,
	version int64,
	caption, name *string,
) (memory.Mutation, error) {
	if caption != nil && (!utf8.ValidString(*caption) || utf8.RuneCountInString(*caption) > 2000) ||
		name != nil && (!utf8.ValidString(*name) || utf8.RuneCountInString(*name) > 255) {
		return memory.Mutation{}, fault.New("validation_failed")
	}
	var err error
	c, err = s.attachmentCommand(ctx, c, id)
	if err != nil {
		return memory.Mutation{}, err
	}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		out := memory.Mutation{ID: id, Status: 200}
		current, err := s.slotForCommand(ctx, tx, c.Actor, id)
		if err != nil {
			return out, err
		}
		if current.Version != version {
			return out, fault.New("version_conflict")
		}
		if err = noPendingEconomy(ctx, tx, id); err != nil {
			return out, err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.attachment_slots SET caption=coalesce($2,caption),display_name=coalesce($3,display_name),
   version=version+1,updated_at=now() WHERE id=$1`,
			id,
			caption,
			name,
		); err != nil {
			return out, err
		}
		fields := []string{}
		if caption != nil && *caption != current.Caption {
			fields = append(fields, "caption")
		}
		if name != nil && *name != current.Name {
			fields = append(fields, "display_name")
		}
		return out, auditChange(ctx, tx, current.Fence.OwnerID, c.Actor, "media.updated", "media", id, version+1, fields)
	})
}

func (s *Store) DeleteMedia(
	ctx context.Context,
	c memory.Command,
	id string,
	version int64,
	keys securetoken.Keyring,
) (memory.Mutation, error) {
	var err error
	c, err = s.attachmentCommand(ctx, c, id)
	if err != nil {
		return memory.Mutation{}, err
	}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		out := memory.Mutation{ID: id, Status: 202}
		current, err := s.slotForCommand(ctx, tx, c.Actor, id)
		if err != nil {
			return out, err
		}
		if current.Version != version {
			return out, fault.New("version_conflict")
		}
		if err = keepPublishedContent(ctx, tx, current); err != nil {
			return out, err
		}
		out.OperationID, err = privacyIntent(
			ctx,
			tx,
			keys,
			current.Fence.OwnerID,
			"MEDIA_PURGE",
			map[string]string{"asset_id": id},
		)
		if err != nil {
			return out, err
		}
		if err = saveAction(ctx, tx, current, "DETACH", 0, out.OperationID); err != nil {
			return out, err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.attachment_slots SET terminal=true,state='PURGING',generation=generation+1,
   version=version+1,updated_at=now() WHERE id=$1`,
			id,
		); err != nil {
			return out, err
		}
		return out, auditAs(ctx, tx, current.Fence.OwnerID, c.Actor, "media.purge_requested", "media", id, version+1)
	})
}

func (s *Store) RetryMedia(
	ctx context.Context,
	c memory.Command,
	id string,
	version int64,
) (memory.Mutation, error) {
	return s.restartAttachment(ctx, c, id, version, false)
}

func (s *Store) ReprocessMedia(
	ctx context.Context,
	c memory.Command,
	id string,
	version int64,
) (memory.Mutation, error) {
	return s.restartAttachment(ctx, c, id, version, true)
}

func (s *Store) restartAttachment(
	ctx context.Context,
	c memory.Command,
	id string,
	version int64,
	reprocess bool,
) (memory.Mutation, error) {
	var err error
	c, err = s.attachmentCommand(ctx, c, id)
	if err != nil {
		return memory.Mutation{}, err
	}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		out := memory.Mutation{ID: id, Status: 202}
		current, err := s.slotForCommand(ctx, tx, c.Actor, id)
		if err != nil {
			return out, err
		}
		if current.Version != version {
			return out, fault.New("version_conflict")
		}
		if err = noPendingEconomy(ctx, tx, id); err != nil {
			return out, err
		}
		expected := "FAILED"
		if reprocess {
			expected = "READY"
		}
		if current.State != expected || !current.Descriptor.OriginalAvailable ||
			reprocess && current.Kind == "ATTACHMENT" {
			return out, fault.New("state_conflict")
		}
		if err = keepPublishedContent(ctx, tx, current); err != nil {
			return out, err
		}
		if err = saveAction(ctx, tx, current, "REPROCESS", current.Fence.AssetGeneration+1, ""); err != nil {
			return out, err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.attachment_slots SET state='VERIFYING',generation=generation+1,version=version+1,
   physical_revision=0,physical_hash=NULL,descriptor=jsonb_set(descriptor,'{variants}','[]'::jsonb),failure_code=NULL,
   updated_at=now() WHERE id=$1`,
			id,
		); err != nil {
			return out, err
		}
		return out, auditAs(ctx, tx, current.Fence.OwnerID, c.Actor, "media.reprocess_requested", "media", id, version+1)
	})
}
