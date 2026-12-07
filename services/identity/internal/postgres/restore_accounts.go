package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/discovery"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

const restoreAccountsSource = `SELECT u.id::text,u.state,u.generation,u.version,
 coalesce(p.id::text,''),coalesce(p.generation,0),coalesce(p.state,''),coalesce(d.id::text,''),coalesce(d.state,''),
 coalesce(CASE WHEN i.state='DURABLE' AND i.journal_reference=i.envelope_hash THEN i.journal_reference END,'')
 FROM app.users u LEFT JOIN app.account_provisioning p ON p.owner_id=u.id
 LEFT JOIN app.account_deletions d ON d.owner_id=u.id LEFT JOIN app.privacy_intents i ON i.id=d.id`

func restoreAccountEntry(rows pgx.Rows) (wire.AccountFence, error) {
	var a wire.AccountFence
	err := rows.Scan(
		&a.ID,
		&a.State,
		&a.Generation,
		&a.Version,
		&a.ProvisionID,
		&a.ProvisionGeneration,
		&a.ProvisionState,
		&a.DeletionID,
		&a.DeletionState,
		&a.DeletionReference,
	)
	if err != nil {
		return a, err
	}
	if !a.Valid() {
		return a, errors.New("invalid authoritative account fence")
	}
	return a, nil
}
func restoreAccountStamp(ctx context.Context, tx pgx.Tx) (wire.Stamp, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return stamp, err
	}
	var ready bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_runtime WHERE restore_id=$1 AND stamp=$2::jsonb)`, stamp.RestoreID, stamp).
		Scan(&ready)
	if err != nil {
		return stamp, err
	}
	if !ready {
		return stamp, errors.New("Identity runtime recovery required")
	}
	var missing bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.account_deletions d
 JOIN app.privacy_intents i ON i.id=d.id WHERE i.state='DURABLE' AND NOT EXISTS(
 SELECT 1 FROM app.privacy_replays p WHERE p.event_id=i.id AND p.envelope_digest=i.journal_reference
 AND i.journal_reference=i.envelope_hash))`).Scan(&missing); err != nil {
		return stamp, err
	}
	if missing {
		return stamp, errors.New("deletion reference not verified against current journal")
	}
	return stamp, nil
}
func RestoreAccountPage(ctx context.Context, tx pgx.Tx, after string) (wire.AccountPage, error) {
	out := wire.AccountPage{Items: []wire.AccountFence{}}
	stamp, err := restoreAccountStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	if after != "" && !discovery.ValidID(after) {
		return out, errors.New("invalid account cursor")
	}
	rows, err := tx.Query(
		ctx,
		restoreAccountsSource+` WHERE nullif($1,'')::uuid IS NULL OR u.id>nullif($1,'')::uuid ORDER BY u.id LIMIT 129`,
		after,
	)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		a, err := restoreAccountEntry(rows)
		if err != nil {
			return out, err
		}
		out.Items = append(out.Items, a)
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	if len(out.Items) > 128 {
		out.Items = out.Items[:128]
		out.Next = out.Items[127].ID
	}
	return out, nil
}
func RestoreAccountProof(ctx context.Context, tx pgx.Tx) (wire.AccountProof, error) {
	stamp, err := restoreAccountStamp(ctx, tx)
	if err != nil {
		return wire.AccountProof{}, err
	}
	b, err := wire.NewAccountBuilder(stamp)
	if err != nil {
		return wire.AccountProof{}, err
	}
	rows, err := tx.Query(ctx, restoreAccountsSource+` ORDER BY u.id`)
	if err != nil {
		return wire.AccountProof{}, err
	}
	defer rows.Close()
	for rows.Next() {
		a, err := restoreAccountEntry(rows)
		if err != nil {
			return wire.AccountProof{}, err
		}
		if err = b.Add(a); err != nil {
			return wire.AccountProof{}, err
		}
	}
	return b.Seal(), rows.Err()
}
