package recovery

import (
	"context"
	_ "embed"
	"errors"
	"reflect"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/database"
)

//go:embed activation.sql
var ActivationSchema string

// ActivationVerifier belongs to the domain owner. It must check current data,
// not merely the presence of a previous successful reconciliation receipt.
type ActivationVerifier func(context.Context, pgx.Tx, wire.ActivationPlan) error

// ActivateRestore separates preparation, barrier release and CONNECT grants.
// A partial release leaves every runtime login disconnected. A partial enable
// happens only after every owner has released the same verified plan. Starting
// workloads and opening the web boundary are later coordinator operations.
func ActivateRestore(
	ctx context.Context,
	db database.Beginner,
	target RestoreTarget,
	in wire.ActivationCommand,
	verify ActivationVerifier,
) (out wire.ActivationReceipt, err error) {
	digest, err := in.Plan.Digest()
	if err != nil || (verify == nil && in.Action != "confirm") || !target.Valid() || target.ID != in.Plan.Stamp.RestoreID ||
		target.Epoch != in.Plan.Stamp.Epoch ||
		target.Snapshot.SetID != in.Plan.Stamp.SnapshotID ||
		target.Snapshot.Epoch != in.Plan.Stamp.SnapshotEpoch {
		return out, ErrFence
	}
	stage := ""
	switch in.Action {
	case "prepare":
		if len(in.Receipts) != 0 {
			return out, ErrFence
		}
	case "release":
		stage = "PREPARED"
	case "enable":
		stage = "RELEASED"
	case "confirm":
		if in.Plan.Layout == nil {
			return out, ErrFence
		}
		stage = "ENABLED"
	default:
		return out, errors.New("unknown restore activation action")
	}
	if stage != "" {
		if err = in.Plan.CheckReceipts(in.Receipts, stage); err != nil {
			return out, err
		}
	}
	newID := uuid.NewSHA1(uuid.MustParse(target.ID), []byte("database:"+target.Owner+":"+target.TargetDatabase)).
		String()
	out = wire.ActivationReceipt{
		Stamp:      in.Plan.Stamp,
		Owner:      target.Owner,
		PlanSHA256: digest,
		DatabaseID: newID,
		Stage:      "PREPARED",
	}
	err = database.InTx(ctx, db, func(tx pgx.Tx) error {
		lock := " FOR UPDATE"
		if in.Action == "confirm" {
			if _, e := tx.Exec(ctx, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"); e != nil {
				return e
			}
			lock = ""
		}
		var phase, actualID string
		var bound, connected, privileged, activity bool
		if e := tx.QueryRow(ctx, `SELECT phase,database_id::text,
   current_database()=$1 AND restore_database=$1 AND source_database=$2 AND restore_id=$3 AND restore_epoch=$4
   AND recovery_set_id=$5 AND epoch=$6 AND replay_digest=$7 AND replay_verified_at IS NOT NULL,
   has_database_privilege($8,current_database(),'CONNECT'),pg_has_role(session_user,$9,'MEMBER'),
   EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND usename=$8)
   FROM runtime.recovery_barrier WHERE singleton`+lock, target.TargetDatabase, target.SourceDatabase, target.ID, target.Epoch, target.Snapshot.SetID, target.Snapshot.Epoch, in.Plan.Stamp.JournalDigest, "mp_"+target.Owner+"_runtime", "mp_"+target.Owner+"_owner").Scan(&phase, &actualID, &bound, &connected, &privileged, &activity); e != nil {
			return e
		}
		if !bound || !privileged || (phase != "RESTORING" && phase != "RELEASED") {
			return ErrFence
		}
		primary, epoch, err := activationPrimary(ctx, tx, target, in.Plan.Layout, lock)
		if err != nil {
			return err
		}
		receiptKey := target.Owner
		localPlan := in.Plan
		if in.Plan.Layout != nil {
			receiptKey = primary.Key()
			newID = primary.DestinationID(target.ID)
			out.DatabaseID, out.Shard = newID, primary.Shard
			localPlan = in.Plan.ForPrimary(primary)
		}
		var saved wire.ActivationReceipt
		var savedStage string
		var releases, enables map[string]wire.ActivationReceipt
		e := tx.QueryRow(ctx, `SELECT prepared,stage,release_receipts,enable_receipts FROM runtime.restore_activation WHERE restore_id=$1`, target.ID).
			Scan(&saved, &savedStage, &releases, &enables)
		exists := e == nil
		if e != nil && !errors.Is(e, pgx.ErrNoRows) {
			return e
		}
		if exists && saved != out {
			return errors.New("restore activation plan changed")
		}
		if savedStage == "ENABLED" {
			if phase != "RELEASED" || actualID != newID || !connected {
				return ErrFence
			}
			if in.Action == "confirm" {
				var ready bool
				if e = tx.QueryRow(ctx, `SELECT NOT restore_required AND recovery_epoch=$1
FROM app.runtime_control WHERE singleton`, target.Epoch).Scan(&ready); e != nil || !ready {
					return ErrFence
				}
				if e = in.Plan.CheckReceipts(enables, "RELEASED"); e != nil {
					return ErrFence
				}
			} else if in.Action != "enable" || !reflect.DeepEqual(enables, in.Receipts) {
				return ErrFence
			}
			if in.Plan.Layout != nil && epoch != target.Epoch {
				return ErrFence
			}
			if in.Action == "confirm" {
				if e = verifyActivationRoutes(ctx, tx, primary, target.Epoch, lock); e != nil {
					return e
				}
				out.DatabaseName = target.TargetDatabase
			}
			out.Stage = "ENABLED"
			return nil
		}
		if in.Action == "confirm" {
			return ErrFence
		}

		// A completed historical activation may be read idempotently above;
		// every new prepare/release/enable must certify all deployed consumers.
		if e := in.Plan.Broker.ValidateCurrent(); e != nil {
			return e
		}
		if connected || activity {
			return errors.New("restore runtime must remain disconnected")
		}
		if (phase == "RESTORING" && actualID != target.DatabaseID) ||
			(phase == "RELEASED" && (actualID != newID || savedStage != "RELEASED")) {
			return ErrFence
		}
		if _, e = tx.Exec(
			ctx,
			`SELECT set_config('memoryplanet.restore_id',$1,true),set_config('memoryplanet.activation','verify',true)`,
			target.ID,
		); e != nil {
			return e
		}
		if layout := in.Plan.Layout; layout != nil {
			if epoch != layout.SourceEpoch {
				return ErrFence
			}
			if e = verifyActivationRoutes(ctx, tx, primary, layout.SourceEpoch, lock); e != nil {
				return e
			}
		}
		if e = verify(ctx, tx, localPlan); e != nil {
			return e
		}
		switch in.Action {
		case "prepare":
			if phase != "RESTORING" || exists && savedStage != "PREPARED" {
				return ErrFence
			}
			_, e = tx.Exec(
				ctx,
				`INSERT INTO runtime.restore_activation(restore_id,plan_sha256,database_id,prepared,stage) VALUES($1,$2,$3,$4,'PREPARED') ON CONFLICT(restore_id) DO NOTHING`,
				target.ID,
				digest,
				newID,
				out,
			)
		case "release":
			if !exists || (savedStage != "PREPARED" && savedStage != "RELEASED") ||
				in.Receipts[receiptKey] != out {
				return ErrFence
			}
			if savedStage == "RELEASED" && !reflect.DeepEqual(releases, in.Receipts) {
				return ErrFence
			}
			if _, e = tx.Exec(
				ctx,
				`UPDATE runtime.restore_activation SET stage='RELEASED',release_receipts=$2,released_at=coalesce(released_at,clock_timestamp()) WHERE restore_id=$1`,
				target.ID,
				in.Receipts,
			); e != nil {
				return e
			}
			_, e = tx.Exec(
				ctx,
				`UPDATE runtime.recovery_barrier SET phase='RELEASED',database_id=$1,released_at=coalesce(released_at,clock_timestamp()) WHERE singleton`,
				newID,
			)
			out.Stage = "RELEASED"
		case "enable":
			expected := out
			expected.Stage = "RELEASED"
			if !exists || savedStage != "RELEASED" || phase != "RELEASED" ||
				in.Receipts[receiptKey] != expected {
				return ErrFence
			}
			// The routing epoch and runtime grant become visible in the same commit.
			if layout := in.Plan.Layout; layout != nil {
				if e = enableActivationRoutes(ctx, tx, primary, layout.SourceEpoch, target.Epoch); e != nil {
					return e
				}
			}
			tag, updateErr := tx.Exec(
				ctx,
				`UPDATE app.runtime_control SET restore_required=false WHERE singleton AND recovery_epoch=$1`,
				target.Epoch,
			)
			if updateErr != nil {
				return updateErr
			}
			if tag.RowsAffected() != 1 {
				return errors.New("runtime control missing during activation")
			}
			if _, e = tx.Exec(
				ctx,
				"GRANT CONNECT ON DATABASE "+pgx.Identifier{
					target.TargetDatabase,
				}.Sanitize()+" TO "+pgx.Identifier{
					"mp_" + target.Owner + "_runtime",
				}.Sanitize(),
			); e != nil {
				return e
			}
			_, e = tx.Exec(
				ctx,
				`UPDATE runtime.restore_activation SET stage='ENABLED',enable_receipts=$2,enabled_at=clock_timestamp() WHERE restore_id=$1`,
				target.ID,
				in.Receipts,
			)
			out.Stage = "ENABLED"
		}
		return e
	})
	return out, err
}
