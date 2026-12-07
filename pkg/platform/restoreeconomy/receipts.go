// Package restoreeconomy owns technical exchange receipts only. The domain
// outcome is read/applied/validated exclusively by each service's repository.
package restoreeconomy

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func Lookup(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	id string,
) (out wire.EconomyResolution, found bool, err error) {
	err = tx.QueryRow(ctx, `SELECT response FROM app.restore_economy_commands WHERE restore_id=$1 AND command_id=$2`, stamp.RestoreID, id).
		Scan(&out)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, false, nil
	}
	if err != nil {
		return out, false, err
	}
	if !out.Valid() || out.Stamp != stamp || out.Admission.ID != id {
		return out, false, errors.New("economy recovery receipt changed")
	}
	return out, true, nil
}
func Save(ctx context.Context, tx pgx.Tx, r wire.EconomyResolution) error {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if !r.Valid() || r.Stamp != stamp {
		return errors.New("invalid economy recovery resolution")
	}
	result, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_economy_commands(restore_id,command_id,response) VALUES($1,$2,$3)
 ON CONFLICT(restore_id,command_id) DO UPDATE SET response=excluded.response
 WHERE app.restore_economy_commands.response=excluded.response`,
		stamp.RestoreID,
		r.Admission.ID,
		r,
	)
	if err == nil && result.RowsAffected() != 1 {
		return errors.New("economy recovery retry changed payload")
	}
	return err
}

func Proof(
	ctx context.Context,
	tx pgx.Tx,
	validate func(context.Context, pgx.Tx, wire.Stamp) error,
	peer *wire.EconomyProof,
) (wire.EconomyProof, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return wire.EconomyProof{}, err
	}
	if validate == nil {
		return wire.EconomyProof{}, errors.New("economy verifier missing")
	}
	if err = validate(ctx, tx, stamp); err != nil {
		return wire.EconomyProof{}, err
	}
	b, err := wire.NewEconomyBuilder(stamp)
	if err != nil {
		return wire.EconomyProof{}, err
	}
	rows, err := tx.Query(
		ctx,
		`SELECT command_id::text,response FROM app.restore_economy_commands WHERE restore_id=$1 ORDER BY command_id`,
		stamp.RestoreID,
	)
	if err != nil {
		return wire.EconomyProof{}, err
	}
	for rows.Next() {
		var id string
		var r wire.EconomyResolution
		if err = rows.Scan(&id, &r); err != nil {
			break
		}
		if err = b.Add(id, r); err != nil {
			break
		}
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return wire.EconomyProof{}, err
	}
	out := b.Seal()
	if peer == nil {
		return out, nil
	}
	if !peer.Valid() || *peer != out {
		return out, errors.New("economy recovery inventories disagree")
	}
	result, err := tx.Exec(ctx, `INSERT INTO app.restore_economy_proof(restore_id,proof) VALUES($1,$2)
 ON CONFLICT(restore_id) DO UPDATE SET proof=excluded.proof WHERE app.restore_economy_proof.proof=excluded.proof`, stamp.RestoreID, out)
	if err == nil && result.RowsAffected() != 1 {
		err = errors.New("economy recovery proof changed")
	}
	return out, err
}
