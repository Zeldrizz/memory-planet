package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/discovery"
	"memoryplanet/contracts/economy"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restoreeconomy"
)

func RestoreEconomyPage(ctx context.Context, tx pgx.Tx, after string) (wire.EconomyPage, error) {
	out := wire.EconomyPage{Items: []wire.EconomyAdmission{}}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	if after != "" && !discovery.ValidID(after) {
		return out, errors.New("invalid economy restore cursor")
	}
	rows, err := tx.Query(
		ctx,
		`SELECT id::text,owner_id::text,asset_id::text,admission,admission_hash FROM app.economy_commands
 WHERE (state='PENDING' OR receipt_source='LEGACY') AND ($1='' OR id>nullif($1,'')::uuid) ORDER BY id LIMIT 129`,
		after,
	)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, owner, asset, hash string
		var a economy.Admission
		if err = rows.Scan(&id, &owner, &asset, &a, &hash); err != nil {
			return out, err
		}
		in := wire.EconomyAdmission{Stamp: stamp, Admission: a}
		if !in.Valid() || id != a.ID || owner != a.Fence.OwnerID || asset != a.Fence.AssetID ||
			hash != in.Hash() {
			return out, errors.New("logical economy admission changed")
		}
		if len(out.Items) == 128 {
			out.Next = out.Items[127].Admission.ID
			break
		}
		out.Items = append(out.Items, in)
	}
	return out, rows.Err()
}
func ApplyRestoreEconomy(ctx context.Context, tx pgx.Tx, in wire.EconomyResolution) error {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if !in.Valid() || in.Stamp != stamp {
		return errors.New("invalid economy outcome binding")
	}
	prior, found, err := restoreeconomy.Lookup(ctx, tx, stamp, in.Admission.ID)
	if err != nil {
		return err
	}
	if found {
		if prior != in {
			return errors.New("economy recovery retry changed")
		}
		return nil
	}
	var a economy.Admission
	var state, hash, owner, asset, source string
	if err = tx.QueryRow(ctx, `SELECT admission,admission_hash,state,owner_id::text,asset_id::text,receipt_source FROM app.economy_commands WHERE id=$1 FOR UPDATE`, in.Admission.ID).
		Scan(&a, &hash, &state, &owner, &asset, &source); err != nil {
		return err
	}
	if a != in.Admission || hash != in.Hash() || (state != "PENDING" && source != "LEGACY") || owner != a.Fence.OwnerID ||
		asset != a.Fence.AssetID {
		return errors.New("logical economy command differs from historical outcome")
	}
	if source == "LEGACY" && state != "PENDING" {
		if !in.Delivered {
			return errors.New("historical terminal command lacks authoritative physical receipt")
		}
		record, err := readEconomyReceipt(ctx, tx, owner, a.ID, false)
		if err != nil {
			return err
		}
		if err = retainLegacyEconomyReceipt(ctx, tx, record, in.Receipt); err != nil {
			return err
		}
		return finishRestoreEconomy(ctx, tx, in)
	}
	var bound bool
	if err = tx.QueryRow(ctx, `SELECT owner_id=$2 AND memory_id=$3 AND upload_session_id=$4 AND version>=$5
 FROM app.attachment_slots WHERE id=$1 FOR UPDATE`, asset, owner, a.Fence.MemoryID, a.Fence.UploadID, a.Version).Scan(&bound); err != nil {
		return err
	}
	if !bound {
		return errors.New("economy restore attachment binding mismatch")
	}
	state = "FAILED"
	if in.Receipt.ErrorCode == "" {
		state = "SUCCEEDED"
		// A historical acceptance settles its logical version exactly once, even if
		// privacy replay has since closed the attachment. It cannot reopen content.
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.attachment_slots SET version=version+1,updated_at=now() WHERE id=$1 AND owner_id=$2`,
			asset,
			owner,
		); err != nil {
			return err
		}
	}
	var physical any
	source = "RECOVERY_UNDELIVERED"
	if in.Delivered {
		physical = in.Receipt
		source = "PHYSICAL"
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.economy_commands SET state=$2,receipt=$3,physical_receipt=$4,receipt_source=$5,completed_at=now() WHERE id=$1`,
		a.ID, state, in.Receipt, physical, source,
	); err != nil {
		return err
	}
	return finishRestoreEconomy(ctx, tx, in)
}

func finishRestoreEconomy(ctx context.Context, tx pgx.Tx, in wire.EconomyResolution) error {
	owner, a := in.Admission.Fence.OwnerID, in.Admission
	if _, err := tx.Exec(
		ctx,
		`UPDATE app.idempotency_records SET state='SUCCEEDED',expires_at=greatest(expires_at,now()+interval '24 hours') WHERE actor_id=$1 AND safe_result->>'id'=$2`,
		owner,
		a.ID,
	); err != nil {
		return err
	}
	if _, err := tx.Exec(
		ctx,
		`UPDATE app.jobs SET state='CANCELLED',lease_token=NULL,lease_until=NULL,heartbeat_at=NULL,last_error_code='processing_interrupted',updated_at=now()
 WHERE kind='ECONOMY_COMMAND' AND aggregate_id=$1 AND state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED')`,
		a.ID,
	); err != nil {
		return err
	}
	if _, err := tx.Exec(
		ctx,
		`UPDATE app.job_attempts SET finished_at=now(),outcome='CANCELLED',error_code='processing_interrupted'
 WHERE finished_at IS NULL AND job_id IN (SELECT id FROM app.jobs WHERE kind='ECONOMY_COMMAND' AND aggregate_id=$1)`,
		a.ID,
	); err != nil {
		return err
	}
	return restoreeconomy.Save(ctx, tx, in)
}
func VerifyRestoreEconomy(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	var invalid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.economy_commands WHERE state='PENDING' OR receipt_source='LEGACY') OR EXISTS(
 SELECT 1 FROM app.restore_economy_commands r LEFT JOIN app.economy_commands c ON c.id=r.command_id
 LEFT JOIN app.attachment_slots a ON a.id=c.asset_id WHERE r.restore_id=$1
 AND (c.id IS NULL OR a.id IS NULL OR a.owner_id IS DISTINCT FROM c.owner_id
 OR a.memory_id::text IS DISTINCT FROM r.response->'admission'->'fence'->>'memory_id'
 OR a.upload_session_id::text IS DISTINCT FROM r.response->'admission'->'fence'->>'upload_id'
 OR a.version<(r.response->'admission'->>'version')::bigint + CASE WHEN coalesce(c.receipt->>'error_code','')='' THEN 1 ELSE 0 END
 OR c.admission IS DISTINCT FROM r.response->'admission'
 OR c.owner_id::text IS DISTINCT FROM r.response->'admission'->'fence'->>'owner_id'
 OR c.asset_id::text IS DISTINCT FROM r.response->'admission'->'fence'->>'asset_id'
 OR c.admission_hash IS DISTINCT FROM r.response->'receipt'->>'admission_hash'
 OR c.completed_at IS NULL
 OR c.state IS DISTINCT FROM CASE WHEN coalesce(c.receipt->>'error_code','')='' THEN 'SUCCEEDED' ELSE 'FAILED' END
 OR (c.receipt IS DISTINCT FROM r.response->'receipt' AND c.receipt->>'error_code' IS DISTINCT FROM 'state_conflict')
 OR (coalesce((r.response->>'delivered')::boolean,false) AND (c.receipt_source<>'PHYSICAL' OR c.physical_receipt IS DISTINCT FROM r.response->'receipt'))
 OR (NOT coalesce((r.response->>'delivered')::boolean,false) AND (c.receipt_source<>'RECOVERY_UNDELIVERED' OR c.receipt IS DISTINCT FROM r.response->'receipt'))))
 OR EXISTS(SELECT 1 FROM app.jobs j JOIN app.restore_economy_commands r ON r.command_id=j.aggregate_id
 WHERE r.restore_id=$1 AND j.kind='ECONOMY_COMMAND' AND j.state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED'))`, stamp.RestoreID).
		Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return errors.New("logical economy recovery incomplete")
	}
	return nil
}
