package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

// RestoreAccountFence consumes Identity lifecycle authority inside an already
// closed target. Existing tombstones and workflow identities cannot be replaced.
func RestoreAccountFence(ctx context.Context, tx pgx.Tx, stamp wire.Stamp, a wire.AccountFence) error {
	var invalid bool
	if err := tx.QueryRow(ctx, `SELECT (EXISTS(SELECT 1 FROM app.owners o WHERE o.id=$1 AND
 (o.generation>$2 OR (o.tombstoned AND NOT $3) OR o.identity_version>$4))) AND $4::bigint>0`, a.ID, a.Generation, a.Deleted(), a.Version).Scan(&invalid); err != nil {
		return err
	}
	if invalid {
		return errors.New("account authority would regress lifecycle")
	}
	if _, err := tx.Exec(ctx, `UPDATE app.owners SET generation=$2::bigint,identity_version=$3,tombstoned=$5
 WHERE id=$1::uuid AND $3::bigint>0 AND $4::text IN ('ACTIVE','PENDING_VERIFICATION','DELETING','DELETED')
 AND generation<=$2 AND (NOT tombstoned OR $5::boolean)`, a.ID, a.Generation, a.Version, a.State, a.Deleted()); err != nil {
		return err
	}

	return restoreDeletion(ctx, tx, stamp, a)
}

func restoreDeletion(ctx context.Context, tx pgx.Tx, stamp wire.Stamp, a wire.AccountFence) error {
	var id string
	var generation int64
	var reference string
	err := tx.QueryRow(ctx, `SELECT workflow_id::text,generation,coalesce(journal_reference,'') FROM app.account_deletions WHERE owner_id=$1 FOR UPDATE`, a.ID).
		Scan(&id, &generation, &reference)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if !a.Deleted() || id != a.DeletionID || generation > a.Generation {
		return errors.New("deletion authority mismatch")
	}
	if reference != "" && reference != a.DeletionReference {
		return errors.New("deletion journal authority mismatch")
	}

	_, err = tx.Exec(
		ctx,
		`UPDATE app.account_deletions SET generation=$2,recovery_epoch=$3,completed_at=CASE WHEN $4::text='PENDING' THEN NULL ELSE completed_at END
 WHERE owner_id=$1 AND $4::text IN ('PENDING','SUCCEEDED')`,
		a.ID,
		a.Generation,
		stamp.Epoch,
		a.DeletionState,
	)
	return err
}

func VerifyRestoreAccounts(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	var invalid bool
	if err := tx.QueryRow(ctx, `WITH a AS (SELECT owner_id AS id,record,(record->>'generation')::bigint AS generation,
 (record->>'version')::bigint AS version,record->>'state' AS state,
 record->>'state' IN ('DELETING','DELETED') AS deleted FROM app.restore_account_fences WHERE restore_id=$2)
 SELECT EXISTS(SELECT 1 FROM app.owners o FULL JOIN a ON a.id=o.id
 WHERE (a.id IS NULL AND NOT o.tombstoned)
 OR (o.id IS NOT NULL AND a.id IS NOT NULL AND
 (o.generation<>a.generation OR o.tombstoned<>a.deleted OR o.identity_version<>a.version))
 )

 OR EXISTS(SELECT 1 FROM app.account_deletions d LEFT JOIN a ON a.id=d.owner_id
 WHERE a.id IS NULL OR NOT a.deleted OR d.workflow_id::text IS DISTINCT FROM a.record->>'deletion_id'
 OR (a.record->>'deletion_state'='PENDING' AND d.completed_at IS NOT NULL)
 OR d.generation<>a.generation OR d.recovery_epoch<>$1 OR (coalesce(d.journal_reference,'')<>'' AND d.journal_reference IS DISTINCT FROM a.record->>'deletion_reference'))`, stamp.Epoch, stamp.RestoreID).
		Scan(&invalid); err != nil {
		return err
	}
	if invalid {
		return errors.New("local account lifecycle differs from Identity")
	}
	return nil
}
