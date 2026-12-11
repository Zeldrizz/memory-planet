package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/shards"
)

const restoreCommandPageSize = 128

type RestoreCommandTransaction func(context.Context, string, func(pgx.Tx, recovery.RestoreTarget) error) error

type RestoreCommandAudit struct {
	Stamp            wire.Stamp `json:"stamp"`
	Primaries        int        `json:"primaries"`
	Completed        uint64     `json:"completed"`
	AwaitingAck      uint64     `json:"awaiting_ack"`
	WithoutReceipt   uint64     `json:"without_receipt"`
	VerifiedReceipts uint64     `json:"verified_receipts"`
}

// AuditRestoredOwnerCommands checks command authority while application logins
// remain closed. The audit classifies work without changing or executing it.
func AuditRestoredOwnerCommands(ctx context.Context, plan wire.ActivationPlan, transact RestoreCommandTransaction) (RestoreCommandAudit, error) {
	out := RestoreCommandAudit{Stamp: plan.Stamp}
	if _, err := plan.Digest(); err != nil || plan.Layout == nil || transact == nil {
		return out, errors.New("physical recovery plan required for command audit")
	}
	var routes [shards.BucketCount]string
	var primaries []string
	for key, p := range plan.Layout.Primaries {
		if p.Owner != "memories" {
			continue
		}
		primaries = append(primaries, key)
		for _, span := range p.Buckets {
			for i := span.First; i <= span.Last; i++ {
				routes[i] = key
			}
		}
	}
	slices.Sort(primaries)
	out.Primaries = len(primaries)
	if out.Primaries == 0 {
		return out, errors.New("Memories primaries are absent from recovery plan")
	}

	inspect := func(key string, fn func(pgx.Tx) error) error {
		p := plan.Layout.Primaries[key]
		return transact(ctx, key, func(tx pgx.Tx, target recovery.RestoreTarget) error {
			if err := verifyRestoreCommandPrimary(ctx, tx, plan, p, target); err != nil {
				return err
			}
			return fn(tx)
		})
	}
	covered := map[string]uint64{}
	for _, source := range primaries {
		after := "00000000-0000-0000-0000-000000000000"
		for {
			groups := make(map[string][]ownerCommandWorkflow)
			previous := after
			err := inspect(source, func(tx pgx.Tx) error {
				rows, err := tx.Query(ctx, ownerWorkflowSelect+`
 WHERE id>$1 ORDER BY id LIMIT $2`, after, restoreCommandPageSize)
				if err != nil {
					return err
				}
				defer rows.Close()
				for rows.Next() {
					w, err := scanOwnerWorkflow(rows, plan.Layout.SourceEpoch)
					if err != nil {
						return errors.New("stored owner command fingerprint is invalid")
					}
					actor, actorErr := shards.OwnerBucket(w.actor)
					target, targetErr := shards.OwnerBucket(w.target)
					if actorErr != nil || targetErr != nil || routes[actor] != source || routes[target] == "" {
						return errors.New("owner command differs from the signed shard placement")
					}
					groups[routes[target]] = append(groups[routes[target]], w)
					after = w.id
				}
				return rows.Err()
			})
			if err != nil {
				return RestoreCommandAudit{}, fmt.Errorf("cannot audit command page on %s: %w", source, err)
			}
			if previous == after {
				break
			}
			for target, commands := range groups {
				err = inspect(target, func(tx pgx.Tx) error {
					found, err := readRestoredCommandReceipts(ctx, tx, commands, &out)
					covered[target] += found
					return err
				})
				if err != nil {
					return RestoreCommandAudit{}, fmt.Errorf("cannot verify receipts on %s: %w", target, err)
				}
			}
		}
	}
	for _, primary := range primaries {
		if err := inspect(primary, func(tx pgx.Tx) error {
			var total uint64
			if err := tx.QueryRow(ctx, "SELECT count(*) FROM app.owner_command_receipts").Scan(&total); err != nil {
				return err
			}
			if total != covered[primary] {
				return errors.New("target contains a receipt without its authoritative actor command")
			}
			return nil
		}); err != nil {
			return RestoreCommandAudit{}, fmt.Errorf("cannot confirm receipt coverage on %s: %w", primary, err)
		}
	}
	return out, nil
}

func verifyRestoreCommandPrimary(ctx context.Context, tx pgx.Tx, plan wire.ActivationPlan, p wire.ActivationShard, target recovery.RestoreTarget) error {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil || stamp != plan.Stamp || target.Owner != p.Owner || target.DatabaseID != p.SourceDatabaseID {
		return errors.New("command audit connection differs from the signed recovery target")
	}
	var matches bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM runtime.shard_identity
 WHERE singleton AND service=$1 AND shard_id=$2 AND recovery_epoch=$3)`,
		p.Owner, p.Shard, plan.Layout.SourceEpoch).Scan(&matches)
	if err != nil || !matches {
		return errors.New("command audit primary has a different shard identity")
	}
	return nil
}

func readRestoredCommandReceipts(ctx context.Context, tx pgx.Tx, commands []ownerCommandWorkflow, out *RestoreCommandAudit) (uint64, error) {
	ids := make([]string, 0, len(commands))
	byID := make(map[string]ownerCommandWorkflow, len(commands))
	for _, command := range commands {
		ids = append(ids, command.id)
		byID[command.id] = command
	}
	rows, err := tx.Query(ctx, `SELECT id::text,actor_id::text,target_id::text,recovery_epoch::text,binding_hash,outcome,receipt_hash
 FROM app.owner_command_receipts WHERE id=ANY($1::uuid[])`, ids)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var found uint64
	for rows.Next() {
		var id, actor, target, epoch string
		var binding, raw, receipt []byte
		if err := rows.Scan(&id, &actor, &target, &epoch, &binding, &raw, &receipt); err != nil {
			return 0, err
		}
		w, ok := byID[id]
		var outcome ownedOutcome
		if !ok || actor != w.actor || target != w.target || epoch != w.epoch || !bytes.Equal(binding, w.binding) ||
			json.Unmarshal(raw, &outcome) != nil || !outcome.valid() {
			return 0, errors.New("target receipt differs from the stored command")
		}
		hash := ownerReceiptHash(w, outcome)
		if !bytes.Equal(hash[:], receipt) || w.state != "ACCEPTED" && !bytes.Equal(receipt, w.receiptHash) {
			return 0, errors.New("target receipt fingerprint or final result differs")
		}
		delete(byID, id)
		found++
		if w.state == "ACCEPTED" {
			out.AwaitingAck++
		} else {
			out.Completed++
		}
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for _, command := range byID {
		if command.state != "ACCEPTED" {
			return 0, errors.New("completed command is missing its target receipt")
		}
		out.WithoutReceipt++
	}
	out.VerifiedReceipts += found
	return found, nil
}
