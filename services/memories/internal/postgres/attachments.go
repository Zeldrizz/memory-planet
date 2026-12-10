package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/platform/fault"
)

type slot struct {
	wire.Receipt
	Kind, Name, Caption       string
	Descriptor                wire.Descriptor
	RequestHash, PhysicalHash []byte
}

func loadSlot(ctx context.Context, tx pgx.Tx, id, epoch string) (slot, error) {
	var out slot
	var descriptor []byte
	err := tx.QueryRow(ctx, `SELECT id::text,coalesce(upload_session_id::text,''),memory_id::text,owner_id::text,
  generation,memory_generation,owner_generation,state,version,physical_revision,terminal,kind,display_name,
  descriptor,request_hash,physical_hash,caption FROM app.attachment_slots WHERE id=$1 FOR UPDATE`, id).
		Scan(&out.Fence.AssetID, &out.Fence.UploadID, &out.Fence.MemoryID, &out.Fence.OwnerID,
			&out.Fence.AssetGeneration, &out.Fence.MemoryGeneration, &out.Fence.OwnerGeneration, &out.State, &out.Version,
			&out.Revision, &out.Terminal, &out.Kind, &out.Name, &descriptor, &out.RequestHash, &out.PhysicalHash, &out.Caption)
	if err != nil {
		return out, err
	}
	out.Fence.RecoveryEpoch = epoch
	err = json.Unmarshal(descriptor, &out.Descriptor)
	return out, err
}

func (s *Store) ReserveAttachment(ctx context.Context, in wire.Reservation) (wire.Receipt, error) {
	var out wire.Receipt
	if err := attachment.ValidateReservation(in); err != nil {
		return out, err
	}
	if s.Actor == "" || in.OwnerID != s.Actor || in.RecoveryEpoch != s.Epoch {
		return out, fault.New("operation_not_allowed")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var generation int64
		if err := tx.QueryRow(ctx, `SELECT generation FROM app.subjects WHERE id=$1 AND state='ACTIVE'
   AND NOT tombstoned AND app.live_subject(id) FOR UPDATE`, in.OwnerID).Scan(&generation); err != nil {
			return err
		}
		record, err := lockedMemory(ctx, tx, in.OwnerID, in.MemoryID)
		if err != nil {
			return err
		}
		if record.State != "DRAFT" && record.State != "PUBLISHED" {
			return fault.New("state_conflict")
		}
		previous, err := loadSlot(ctx, tx, in.AssetID, s.Epoch)
		if err == nil {
			if previous.Fence.OwnerID != in.OwnerID || previous.Fence.MemoryID != in.MemoryID ||
				previous.Fence.UploadID != in.UploadID ||
				previous.Kind != in.Kind ||
				!bytes.Equal(previous.RequestHash, in.RequestHash) {
				return fault.New("idempotency_conflict")
			}
			out = previous.Receipt
			if out.Terminal || out.Fence.MemoryGeneration != record.Generation ||
				out.Fence.OwnerGeneration != generation {
				return fault.New("state_conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var count int
		var position int64
		if err = tx.QueryRow(ctx, `SELECT count(*) FILTER(WHERE NOT terminal),coalesce(max(position),0)+1
   FROM app.attachment_slots WHERE memory_id=$1`, in.MemoryID).Scan(&count, &position); err != nil {
			return err
		}
		if count >= 1000 {
			return fault.New("media_limit_exceeded")
		}
		out = wire.Receipt{
			Fence: wire.Fence{
				AssetID:          in.AssetID,
				UploadID:         in.UploadID,
				MemoryID:         in.MemoryID,
				OwnerID:          in.OwnerID,
				AssetGeneration:  1,
				MemoryGeneration: record.Generation,
				OwnerGeneration:  generation,
				RecoveryEpoch:    s.Epoch,
			},
			State:   "RESERVED",
			Version: 1,
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.attachment_slots(id,owner_id,memory_id,upload_session_id,kind,display_name,
   position,memory_generation,owner_generation,request_hash) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
			in.AssetID,
			in.OwnerID,
			in.MemoryID,
			in.UploadID,
			in.Kind,
			in.DisplayName,
			position,
			record.Generation,
			generation,
			in.RequestHash,
		)
		return err
	})
	return out, err
}

// Lock order is owner -> memory -> slot in every lifecycle writer.
func lockAttachment(ctx context.Context, tx pgx.Tx, f wire.Fence, epoch string) (slot, bool, error) {
	var ownerGeneration int64
	var ownerState string
	var tombstone bool
	if err := tx.QueryRow(ctx, `SELECT generation,state,tombstoned FROM app.subjects WHERE id=$1 FOR UPDATE`, f.OwnerID).
		Scan(&ownerGeneration, &ownerState, &tombstone); err != nil {
		return slot{}, false, err
	}
	var memoryGeneration int64
	var memoryState string
	if err := tx.QueryRow(ctx, `SELECT lifecycle_generation,state FROM app.memories WHERE id=$1 AND owner_id=$2 FOR UPDATE`,
		f.MemoryID, f.OwnerID).
		Scan(&memoryGeneration, &memoryState); err != nil {
		return slot{}, false, err
	}
	current, err := loadSlot(ctx, tx, f.AssetID, epoch)
	if err != nil {
		return current, false, err
	}
	active := current.Fence == f && !current.Terminal && !tombstone && ownerState == "ACTIVE" &&
		ownerGeneration == f.OwnerGeneration &&
		memoryGeneration == f.MemoryGeneration &&
		(memoryState == "DRAFT" || memoryState == "PUBLISHED")
	return current, active, nil
}

func (s *Store) BindAttachment(ctx context.Context, f wire.Fence) (wire.Receipt, error) {
	var out wire.Receipt
	if err := attachment.ValidateFence(f); err != nil {
		return out, err
	}
	if s.Actor != f.OwnerID || s.Actor == "" || f.RecoveryEpoch != s.Epoch {
		return out, fault.New("operation_not_allowed")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		current, active, err := lockAttachment(ctx, tx, f, s.Epoch)
		if err != nil {
			return err
		}
		out = current.Receipt
		if !active {
			return fault.New("state_conflict")
		}
		if current.State != "RESERVED" {
			return nil
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.attachment_slots SET state='AWAITING_UPLOAD',updated_at=now() WHERE id=$1`,
			f.AssetID,
		); err != nil {
			return err
		}
		out.State = "AWAITING_UPLOAD"
		if err := audit(ctx, tx, f.OwnerID, "attachment.bound", "media", f.AssetID, out.Version); err != nil {
			return err
		}
		return appendAttachmentBinding(ctx, tx, f, out.Version)
	})
	return out, err
}

// ApplyAttachment never creates a slot. Its caller obtains current owner state
// from Identity before opening this transaction; retries retain exact outcomes.
func (s *Store) ApplyAttachment(
	ctx context.Context,
	in wire.Result,
	status identity.AccountStatus,
) (wire.Receipt, error) {
	var out wire.Receipt
	if err := attachment.ValidateResult(in); err != nil {
		return out, err
	}
	if in.Fence.RecoveryEpoch != s.Epoch || status.ID != in.Fence.OwnerID {
		return out, fault.New("state_conflict")
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return out, err
	}
	digest := sha256.Sum256(raw)
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		if err := refreshSubject(ctx, tx, status); err != nil {
			return err
		}
		current, active, err := lockAttachment(ctx, tx, in.Fence, s.Epoch)
		if err != nil {
			return err
		}
		out = current.Receipt
		if !active || status.State != "ACTIVE" || !status.Provisioned || status.Generation != in.Fence.OwnerGeneration {
			out.Terminal = true
			return nil
		}
		if in.Revision < current.Revision {
			return nil
		}
		if in.Revision == current.Revision {
			if !bytes.Equal(current.PhysicalHash, digest[:]) {
				return fault.New("state_conflict")
			}
			return nil
		}
		if !attachment.AcceptTransition(current.State, in.State) {
			return fault.New("state_conflict")
		}
		if in.State == "READY" && current.State == "READY" &&
			current.Descriptor.ManifestID != in.Descriptor.ManifestID {
			return fault.New("state_conflict") // Replacement requires an explicit logical generation change.
		}
		// Original retirement is irreversible within one logical generation.
		// A delayed pre-retirement callback may not reopen it even with a higher
		// physical revision after partial recovery or out-of-order delivery.
		if current.Descriptor.SourceQuality == "OPTIMIZED" && !current.Descriptor.OriginalAvailable &&
			in.Descriptor.OriginalAvailable {
			return fault.New("state_conflict")
		}
		descriptor, err := json.Marshal(in.Descriptor)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE app.attachment_slots SET state=$2,descriptor=$3,physical_revision=$4,
   physical_hash=$5,failure_code=nullif($6,''),version=version+1,updated_at=now() WHERE id=$1`,
			in.Fence.AssetID, in.State, descriptor, in.Revision, digest[:], in.FailureCode); err != nil {
			return err
		}
		out.State = in.State
		out.Revision = in.Revision
		out.Version++
		return audit(
			ctx,
			tx,
			in.Fence.OwnerID,
			"attachment.physical_applied",
			"media",
			in.Fence.AssetID,
			out.Version,
		)
	})
	return out, err
}

// AuthorizeMedia uses current logical ACL without calling Media back. The owner
// may request an original before READY; Media still verifies physical health.
func (s *Store) AuthorizeMedia(ctx context.Context, actor, asset, variant string) (wire.Permission, error) {
	return s.authorizeMedia(ctx, actor, "", asset, variant)
}

// An explicit owner predicate is required even when two owners share a primary.
// Route pinning alone cannot authorize a different owner's unfenced rows.
func (s *Store) authorizeMedia(ctx context.Context, actor, owner, asset, variant string) (wire.Permission, error) {
	var out wire.Permission
	var raw []byte
	var state, kind string
	if s.Actor == "" || actor != s.Actor {
		return out, fault.New("authentication_required")
	}
	err := s.Pool.QueryRow(ctx, `SELECT a.id::text,coalesce(a.upload_session_id::text,''),a.memory_id::text,a.owner_id::text,
  a.generation,a.memory_generation,a.owner_generation,a.state,a.kind,a.display_name,a.descriptor FROM app.attachment_slots a
  JOIN app.memories m ON m.id=a.memory_id WHERE a.id=$2 AND ($3='' OR a.owner_id=nullif($3,'')::uuid)
   AND NOT a.terminal AND a.state<>'RESERVED'
   AND a.memory_generation=m.lifecycle_generation AND app.can_view_memory($1,m)`, actor, asset, owner).
		Scan(&out.Fence.AssetID, &out.Fence.UploadID, &out.Fence.MemoryID, &out.Fence.OwnerID, &out.Fence.AssetGeneration,
			&out.Fence.MemoryGeneration, &out.Fence.OwnerGeneration, &state, &kind, &out.Filename, &raw)
	if err != nil {
		return out, Translate(err)
	}
	out.Owner = actor == out.Fence.OwnerID
	out.Fence.RecoveryEpoch = s.Epoch
	if variant == "" {
		if !out.Owner {
			return out, fault.New("resource_not_found")
		}
		return out, nil
	}
	if state != "READY" {
		return out, fault.New("resource_not_found")
	}
	var descriptor wire.Descriptor
	if err = json.Unmarshal(raw, &descriptor); err != nil {
		return out, err
	}
	for _, item := range descriptor.Variants {
		if item.ID == variant &&
			(out.Owner || item.MetadataSanitized || kind == "ATTACHMENT" && item.Role == "DOWNLOAD") {
			out.ManifestID = descriptor.ManifestID
			out.Variant = &item
			return out, nil
		}
	}
	return out, fault.New("resource_not_found")
}
