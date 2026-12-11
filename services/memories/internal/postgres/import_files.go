package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	contract "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/imports"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/restorearchives"
)

// ImportFile reuses the ordinary slot saga. Only the first admission assigns
// display metadata; replay never replaces a caption edited by the owner.
func (s *Store) ImportFile(
	ctx context.Context,
	q wire.ImportFileRequest,
	status identity.AccountStatus,
) (contract.Preparation, error) {
	var out contract.Preparation
	input, err := imports.FileInput(q)
	if err != nil {
		return out, err
	}
	raw, err := json.Marshal(q)
	if err != nil {
		return out, err
	}
	hash := sha256.Sum256(raw)
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		if err := s.lockImport(ctx, tx, q.Workflow, status, false); err != nil {
			return err
		}
		var memoryID string
		var generation int64
		if err := tx.QueryRow(ctx, `SELECT memory_id::text,memory_generation FROM app.import_memory_receipts
   WHERE workflow_id=$1 AND source_key=$2`, q.ID, q.ItemKey).Scan(&memoryID, &generation); err != nil {
			return err
		}
		var live bool
		if err := tx.QueryRow(ctx, `SELECT state IN('DRAFT','PUBLISHED') AND lifecycle_generation=$3 FROM app.memories
   WHERE id=$1 AND owner_id=$2 FOR UPDATE`, memoryID, q.OwnerID, generation).
			Scan(&live); err != nil {
			return err
		}
		if !live {
			return fault.New("state_conflict")
		}
		uploadID, assetID, _, blocked, err := restorearchives.ImportFileRoute(ctx, tx, q)
		if err != nil {
			return err
		}
		if blocked {
			return fault.New("state_conflict")
		}
		var previous []byte
		var state string
		var admission *string
		err = tx.QueryRow(ctx, `SELECT u.preparation,u.state,e.admission_epoch::text
			FROM app.upload_sagas u LEFT JOIN app.legacy_import_file_epochs e ON e.upload_id=u.id AND e.destination_epoch=$2
			WHERE u.id=$1`, uploadID, s.Epoch).
			Scan(&previous, &state, &admission)
		if err == nil {
			if err = json.Unmarshal(previous, &out); err != nil {
				return err
			}
			acceptedHash := hash
			if admission != nil {
				original := q
				original.RecoveryEpoch = *admission
				payload, err := json.Marshal(original)
				if err != nil {
					return err
				}
				acceptedHash = sha256.Sum256(payload)
			}
			if out.Import == nil || *out.Import != q.ImportFileRef || out.Input != input ||
				!bytes.Equal(out.RequestHash, acceptedHash[:]) {
				return fault.New("idempotency_conflict")
			}
			slot, active, err := lockAttachment(ctx, tx, out.Fence, s.Epoch)
			if err != nil {
				return err
			}
			if !active || slot.Terminal || (state != "PENDING" && state != "BOUND") {
				return fault.New("state_conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		readable, _ := json.Marshal([]string{q.OwnerID})
		if _, err = tx.Exec(
			ctx,
			`SELECT set_config('app.readable_owners',$1,true)`,
			string(readable),
		); err != nil {
			return err
		}
		scoped := Store{Pool: tx, Epoch: s.Epoch, Actor: q.OwnerID}
		name := q.DisplayName
		if name == "" {
			name = input.Filename
		}
		slot, err := scoped.ReserveAttachment(
			ctx,
			attachments.Reservation{
				AssetID:       assetID,
				UploadID:      uploadID,
				OwnerID:       q.OwnerID,
				MemoryID:      memoryID,
				Kind:          uploads.Kind(input),
				DisplayName:   name,
				RequestHash:   hash[:],
				RecoveryEpoch: s.Epoch,
			},
		)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.attachment_slots SET caption=$2 WHERE id=$1`,
			assetID,
			q.Caption,
		); err != nil {
			return err
		}
		ref := q.ImportFileRef
		out = contract.Preparation{
			Import:      &ref,
			Fence:       slot.Fence,
			Input:       input,
			Kind:        uploads.Kind(input),
			RequestHash: hash[:],
		}
		encoded, err := json.Marshal(out)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.upload_sagas(id,owner_id,asset_id,preparation) VALUES($1,$2,$3,$4)`,
			uploadID,
			q.OwnerID,
			assetID,
			encoded,
		); err != nil {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,aggregate_generation,dedupe_key,max_attempts)
   VALUES($1,'UPLOAD_SAGA','upload_saga',$2,$3,$4,2147483647)`,
			q.OwnerID,
			uploadID,
			slot.Fence.AssetGeneration,
			"upload-saga:"+uploadID,
		)
		return err
	})
	return out, err
}
