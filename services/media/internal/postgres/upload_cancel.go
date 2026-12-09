package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	attachments "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func (s *Store) Cancellation(ctx context.Context, owner, id string) (attachments.Action, error) {
	var out attachments.Action
	var raw []byte
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT action FROM app.upload_cancellations WHERE id=$1 AND owner_id=$3 AND action->'fence'->>'recovery_epoch'=$2`, id, s.Epoch, owner).
			Scan(&raw)
	})
	if err != nil {
		return out, Translate(err)
	}
	if json.Unmarshal(raw, &out) != nil || out.ID != id || out.Fence.OwnerID != owner || !out.Valid() {
		return attachments.Action{}, fault.New("dependency_unavailable")
	}
	return out, nil
}

func (s *Store) BeginCancellation(
	ctx context.Context,
	status identity.AccountStatus,
	proof wire.Access,
	key string,
) (attachments.Action, error) {
	var out attachments.Action
	if key == "" || len(key) > 128 || strings.ContainsAny(key, "\r\n") {
		return out, fault.New("precondition_required")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		// Reads after a logical close retain access to this upload's status and
		// original cancellation. New commands require the live mutable fence.
		mutable := proof.Mutable
		proof.Mutable = false
		current, err := lockUpload(ctx, tx, status, proof, s.Epoch)
		if err != nil {
			return err
		}
		var raw []byte
		err = tx.QueryRow(ctx, `SELECT action FROM app.upload_cancellations WHERE upload_id=$1`, current.ID).
			Scan(&raw)
		if err == nil {
			if err = json.Unmarshal(raw, &out); err != nil {
				return err
			}
			if out.Reason != "" {
				return fault.New("state_conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if !mutable ||
			(current.State != "INITIALIZING" && current.State != "UPLOADING" && current.State != "FINALIZING") {
			return fault.New("state_conflict")
		}
		out = attachments.Action{ID: uuid.NewString(), Fence: proof.Fence, Kind: "CANCEL_UPLOAD"}
		return admitCancellation(ctx, tx, out, "ABORTING")
	})
	return out, err
}

// Caller holds owner, asset and upload locks; this is the shared admission for
// explicit cancellation, expiration and terminal transfer failure.
func admitCancellation(ctx context.Context, tx pgx.Tx, action attachments.Action, state string) error {
	raw, err := json.Marshal(action)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(
		ctx,
		`INSERT INTO app.upload_cancellations(id,upload_id,owner_id,action) VALUES($1,$2,$3,$4)`,
		action.ID,
		action.Fence.UploadID,
		action.Fence.OwnerID,
		raw,
	); err != nil {
		return err
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.upload_sessions SET state=$2,generation=generation+1,updated_at=now() WHERE id=$1`,
		action.Fence.UploadID,
		state,
	); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE app.jobs SET state='CANCELLED',lease_until=NULL,updated_at=now()
        WHERE aggregate_id=$1 AND kind IN ('UPLOAD_INIT','UPLOAD_COMPLETE') AND state IN ('PENDING','RUNNING','RETRY_WAIT')`, action.Fence.UploadID); err != nil {
		return err
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
        VALUES($1,'UPLOAD_CANCEL','upload_cancellation',$2,$3,2147483647)`,
		action.Fence.OwnerID,
		action.ID,
		"upload-cancel:"+action.ID,
	)
	return err
}
