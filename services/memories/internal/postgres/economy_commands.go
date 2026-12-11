package postgres

import (
	"context"
	"encoding/json"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/economy"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

// A pending admission reserves the logical If-Match version. Only its committed
// physical receipt advances that version; rejections leave it unchanged.
func noPendingEconomy(ctx context.Context, tx pgx.Tx, id string) error {
	var pending bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.economy_commands WHERE asset_id=$1 AND state='PENDING')`, id).
		Scan(&pending); err != nil {
		return err
	}
	if pending {
		return fault.New("dependency_unavailable")
	}
	return nil
}

func (s *Store) AdmitEconomyCommand(
	ctx context.Context,
	c memory.Command,
	id string,
	version int64,
	variant string,
	cancel bool,
) (memory.Mutation, error) {
	var err error
	c, err = s.attachmentCommand(ctx, c, id)
	if err != nil {
		return memory.Mutation{}, err
	}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		out := memory.Mutation{ID: uuid.NewString(), Pending: true, Status: 202}
		current, err := s.slotForCommand(ctx, tx, c.Actor, id)
		if err != nil {
			return out, err
		}
		if current.Fence.OwnerID != c.Actor {
			return out, fault.New("operation_not_allowed")
		}
		if current.Version != version {
			return out, fault.New("version_conflict")
		}
		if err = noPendingEconomy(ctx, tx, id); err != nil {
			return out, err
		}
		if current.State != "READY" || !current.Descriptor.OriginalAvailable || current.Kind == "ATTACHMENT" {
			return out, fault.New("state_conflict")
		}
		if !cancel {
			found := false
			for _, v := range current.Descriptor.Variants {
				if v.ID == variant && v.MetadataSanitized &&
					((current.Kind == "IMAGE" && v.Role == "DISPLAY") || (current.Kind != "IMAGE" && v.Role == "PLAYBACK")) {
					found = true
				}
			}
			if !found {
				return out, fault.New("state_conflict")
			}
		}
		admission := wire.Admission{
			ID:         out.ID,
			Fence:      current.Fence,
			ManifestID: current.Descriptor.ManifestID,
			VariantID:  variant,
			Version:    version,
			Cancel:     cancel,
		}
		raw, err := json.Marshal(admission)
		if err != nil {
			return out, err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.economy_commands(id,asset_id,owner_id,admission,admission_hash) VALUES($1,$2,$3,$4,$5)`,
			out.ID,
			id,
			current.Fence.OwnerID,
			raw,
			privacy.HexHash(raw),
		); err != nil {
			return out, err
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
            VALUES($1,'ECONOMY_COMMAND','economy_command',$2,$3,2147483647)`,
			current.Fence.OwnerID,
			out.ID,
			"economy-command:"+out.ID,
		)
		return out, err
	})
}
func (s *Store) EconomyCommand(ctx context.Context, id string) (wire.Admission, error) {
	var raw []byte
	var out wire.Admission
	if err := s.Pool.QueryRow(ctx, `SELECT admission FROM app.economy_commands WHERE id=$1`, id).
		Scan(&raw); err != nil {
		return out, Translate(err)
	}
	err := json.Unmarshal(raw, &out)
	if err == nil && out.Fence.RecoveryEpoch != s.Epoch {
		return out, fault.New("state_conflict")
	}
	return out, err
}
func (s *Store) AcknowledgeEconomyCommand(ctx context.Context, receipt wire.Receipt) error {
	if receipt.ErrorCode != "" && receipt.ErrorCode != "state_conflict" &&
		receipt.ErrorCode != "resource_not_found" {
		return fault.New("invalid_request")
	}
	admission, err := s.EconomyCommand(ctx, receipt.ID)
	if err != nil {
		return err
	}
	raw, _ := json.Marshal(admission)
	if privacy.HexHash(raw) != receipt.AdmissionHash {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		current, active, err := lockAttachment(ctx, tx, admission.Fence, s.Epoch)
		if err != nil {
			return err
		}
		record, err := readEconomyReceipt(ctx, tx, admission.Fence.OwnerID, receipt.ID, true)
		if err != nil {
			return err
		}
		if record.state != "PENDING" {
			if record.source == "LEGACY" {
				return retainLegacyEconomyReceipt(ctx, tx, record, receipt)
			}
			if _, err = record.result(receipt.ID, receipt.AdmissionHash); err != nil {
				return err
			}
			if record.source != "PHYSICAL" {
				return fault.New("state_conflict")
			}
			previous, err := decodeEconomyReceipt(record.physical, receipt.ID, receipt.AdmissionHash)
			if err != nil {
				return err
			}
			if previous != receipt {
				return fault.New("state_conflict")
			}
			return nil
		}
		physical, err := json.Marshal(receipt)
		if err != nil {
			return err
		}
		if !active || current.Version != admission.Version {
			receipt.ErrorCode = "state_conflict"
		}
		state := "FAILED"
		if receipt.ErrorCode == "" {
			state = "SUCCEEDED"
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.attachment_slots SET version=version+1,updated_at=now() WHERE id=$1`,
				admission.Fence.AssetID,
			); err != nil {
				return err
			}
			if err = audit(
				ctx,
				tx,
				admission.Fence.OwnerID,
				"media.economy_command",
				"media",
				admission.Fence.AssetID,
				current.Version+1,
			); err != nil {
				return err
			}
		}
		data, err := json.Marshal(receipt)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.economy_commands SET state=$2,receipt=$3,physical_receipt=$4,receipt_source='PHYSICAL',completed_at=now() WHERE id=$1`,
			receipt.ID,
			state,
			data,
			physical,
		); err != nil {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.idempotency_records SET state='SUCCEEDED',expires_at=greatest(expires_at,now()+interval '24 hours')
            WHERE actor_id=$1 AND safe_result->>'id'=$2`,
			admission.Fence.OwnerID,
			receipt.ID,
		)
		return err
	})
}
func (s *Store) EconomyCommandReceipt(ctx context.Context, owner, id string) (wire.Receipt, error) {
	record, err := readEconomyReceipt(ctx, s.Pool, owner, id, false)
	if err != nil {
		return wire.Receipt{}, Translate(err)
	}
	return record.result(id, record.hash)
}
