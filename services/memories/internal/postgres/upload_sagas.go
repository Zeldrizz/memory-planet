package postgres

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	attachments "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/fault"
)

func (s *Store) StartUpload(
	ctx context.Context,
	c memory.Command,
	memoryID string,
	in wire.Input,
	maxBytes int64,
) (memory.Mutation, error) {
	if err := uploads.ValidateAdmission(&in, maxBytes); err != nil {
		return memory.Mutation{}, err
	}
	var err error
	c, err = s.collaborationCommand(ctx, c, memoryID, nil)
	if err != nil {
		return memory.Mutation{}, err
	}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		if err := verifyCollaborationLocks(ctx, tx, c, memoryID, nil); err != nil {
			return memory.Mutation{}, err
		}
		record, err := lockedEditableMemory(ctx, tx, c.Actor, memoryID)
		if err != nil {
			return memory.Mutation{}, err
		}
		uploadID, assetID := uuid.NewString(), uuid.NewString()
		scoped := Store{Pool: tx, Epoch: s.Epoch, Actor: record.OwnerID}
		receipt, err := scoped.ReserveAttachment(
			ctx,
			attachments.Reservation{
				AssetID:       assetID,
				UploadID:      uploadID,
				MemoryID:      memoryID,
				OwnerID:       record.OwnerID,
				Kind:          uploads.Kind(in),
				DisplayName:   in.Filename,
				RequestHash:   c.Hash,
				RecoveryEpoch: s.Epoch,
			},
		)
		if err != nil {
			return memory.Mutation{}, err
		}
		preparation := wire.Preparation{
			Fence:       receipt.Fence,
			Input:       in,
			Kind:        uploads.Kind(in),
			RequestHash: c.Hash,
		}
		encoded, err := json.Marshal(preparation)
		if err != nil {
			return memory.Mutation{}, err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.upload_sagas(id,owner_id,asset_id,preparation,actor_id) VALUES($1,$2,$3,$4,$5)`,
			uploadID,
			record.OwnerID,
			assetID,
			encoded, c.Actor,
		); err != nil {
			return memory.Mutation{}, err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,aggregate_generation,dedupe_key,max_attempts)
   VALUES($1,'UPLOAD_SAGA','upload_saga',$2,$3,$4,2147483647)`,
			record.OwnerID,
			uploadID,
			receipt.Fence.AssetGeneration,
			"upload-saga:"+uploadID,
		); err != nil {
			return memory.Mutation{}, err
		}
		return memory.Mutation{ID: uploadID, Status: 201, Pending: true}, nil
	})
}
func (s *Store) UploadPreparation(ctx context.Context, id string) (uploads.Work, error) {
	return s.uploadPreparation(ctx, "", id)
}

func (s *Store) uploadPreparation(ctx context.Context, owner, id string) (uploads.Work, error) {
	var out uploads.Work
	var raw []byte
	err := s.Pool.QueryRow(ctx, `SELECT preparation,state,coalesce(error_code,'') FROM app.upload_sagas WHERE id=$1 AND ($2='' OR owner_id=nullif($2,'')::uuid)`, id, owner).
		Scan(&raw, &out.State, &out.ErrorCode)
	if err != nil {
		return out, Translate(err)
	}
	err = json.Unmarshal(raw, &out.Preparation)
	return out, err
}
func (s *Store) CompleteUploadBinding(ctx context.Context, receipt wire.Prepared) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		current, active, err := lockAttachment(ctx, tx, receipt.Fence, s.Epoch)
		if err != nil {
			return err
		}
		var raw []byte
		var state, actor string
		if err = tx.QueryRow(ctx, `SELECT preparation,state,coalesce(actor_id::text,'') FROM app.upload_sagas WHERE id=$1 FOR UPDATE`, receipt.Fence.UploadID).
			Scan(&raw, &state, &actor); err != nil {
			return err
		}
		var preparation wire.Preparation
		if err = json.Unmarshal(raw, &preparation); err != nil {
			return err
		}
		if preparation.Fence != receipt.Fence || !bytes.Equal(preparation.RequestHash, receipt.RequestHash) {
			return fault.New("state_conflict")
		}
		if state == "BOUND" {
			return nil
		}
		if state != "PENDING" {
			return fault.New("state_conflict")
		}
		if err = finishUploadIdempotency(ctx, tx, receipt.Fence.OwnerID, receipt.Fence.UploadID); err != nil {
			return err
		}
		if !active {
			// Cancel only the original reservation, never the slot's newer fence.
			current.Fence = preparation.Fence
			current.Descriptor = attachments.Descriptor{}
			if err = saveAction(ctx, tx, current, "CANCEL_UPLOAD", 0, ""); err != nil {
				return err
			}
			_, err = tx.Exec(
				ctx,
				`UPDATE app.upload_sagas SET state='CANCELLED',error_code='state_conflict',completed_at=now() WHERE id=$1`,
				receipt.Fence.UploadID,
			)
			return err
		}
		if current.State != "RESERVED" {
			return fault.New("state_conflict")
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.attachment_slots SET state='AWAITING_UPLOAD',updated_at=now() WHERE id=$1`,
			receipt.Fence.AssetID,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.upload_sagas SET state='BOUND',completed_at=now() WHERE id=$1`,
			receipt.Fence.UploadID,
		); err != nil {
			return err
		}
		if err := auditAs(
			ctx,
			tx,
			receipt.Fence.OwnerID, actor,
			"attachment.bound",
			"media",
			receipt.Fence.AssetID,
			current.Version,
		); err != nil {
			return err
		}
		return appendAttachmentBinding(ctx, tx, receipt.Fence, current.Version)
	})
}
func (s *Store) RejectUpload(ctx context.Context, preparation wire.Preparation, code string) error {
	switch code {
	case "quota_exceeded",
		"rate_limited",
		"payload_too_large",
		"validation_failed",
		"invalid_request",
		"state_conflict":
	default:
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		current, _, err := lockAttachment(ctx, tx, preparation.Fence, s.Epoch)
		if err != nil {
			return err
		}
		var raw []byte
		var state string
		if err = tx.QueryRow(ctx, `SELECT preparation,state FROM app.upload_sagas WHERE id=$1 FOR UPDATE`, preparation.Fence.UploadID).
			Scan(&raw, &state); err != nil {
			return err
		}
		var stored wire.Preparation
		if err = json.Unmarshal(raw, &stored); err != nil {
			return err
		}
		if stored.Fence != preparation.Fence || !bytes.Equal(stored.RequestHash, preparation.RequestHash) {
			return fault.New("state_conflict")
		}
		if state != "PENDING" {
			return nil
		}
		if err = finishUploadIdempotency(
			ctx,
			tx,
			preparation.Fence.OwnerID,
			preparation.Fence.UploadID,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.upload_sagas SET state='REJECTED',error_code=$2,completed_at=now() WHERE id=$1`,
			preparation.Fence.UploadID,
			code,
		); err != nil {
			return err
		}
		if current.State == "RESERVED" && current.Fence == preparation.Fence {
			_, err = tx.Exec(
				ctx,
				`UPDATE app.attachment_slots SET state='CANCELLED',terminal=true,generation=generation+1,updated_at=now() WHERE id=$1`,
				preparation.Fence.AssetID,
			)
		}
		if err != nil {
			return err
		}
		// A previous attempt may have committed Media's reservation before its
		// response was lost. Even a later definitive refusal needs an immutable
		// cancellation, including a negative tombstone when nothing was created.
		current.Fence = preparation.Fence
		current.Descriptor = attachments.Descriptor{}
		return saveAction(ctx, tx, current, "CANCEL_UPLOAD", 0, "")
	})
}

func finishUploadIdempotency(ctx context.Context, tx pgx.Tx, owner, id string) error {
	_, err := tx.Exec(
		ctx,
		`UPDATE app.idempotency_records SET state='SUCCEEDED',expires_at=greatest(expires_at,now()+interval '24 hours')
  WHERE resource_id=$2 AND EXISTS(SELECT 1 FROM app.upload_sagas WHERE id=$2 AND owner_id=$1)`,
		owner,
		id,
	)
	return err
}

func (s *Store) ProveUploadPreparation(
	ctx context.Context,
	id string,
	status identity.AccountStatus,
) (wire.Preparation, error) {
	work, err := s.UploadPreparation(ctx, id)
	if err != nil {
		return wire.Preparation{}, err
	}
	in := work.Preparation
	if in.Fence.RecoveryEpoch != s.Epoch || status.ID != in.Fence.OwnerID || status.State != "ACTIVE" || !status.Provisioned ||
		status.Generation != in.Fence.OwnerGeneration {
		return in, fault.New("state_conflict")
	}
	if work.State != "PENDING" && work.State != "BOUND" {
		return in, fault.New("state_conflict")
	}
	var valid bool
	err = s.Pool.QueryRow(ctx, `SELECT EXISTS(
    SELECT 1 FROM app.attachment_slots a
    JOIN app.memories m ON m.id=a.memory_id AND m.owner_id=a.owner_id
    JOIN app.subjects o ON o.id=a.owner_id
    WHERE a.id=$1 AND a.owner_id=$2 AND a.upload_session_id=$3 AND a.generation=$4 AND NOT a.terminal
        AND a.memory_generation=$5 AND m.lifecycle_generation=$5 AND m.state IN('DRAFT','PUBLISHED')
        AND a.owner_generation=$6 AND o.generation=$6
        AND o.state='ACTIVE' AND o.provisioned AND NOT o.tombstoned
)`, in.Fence.AssetID, in.Fence.OwnerID, in.Fence.UploadID, in.Fence.AssetGeneration, in.Fence.MemoryGeneration, in.Fence.OwnerGeneration).
		Scan(&valid)
	if err != nil {
		return in, Translate(err)
	}
	if !valid {
		return in, fault.New("state_conflict")
	}
	return in, nil
}
