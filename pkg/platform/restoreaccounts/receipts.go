// Package restoreaccounts owns only technical offline exchange receipts. Domain
// lifecycle validation and mutation are supplied by each database's sole owner.
package restoreaccounts

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

type Apply func(context.Context, pgx.Tx, wire.Stamp, wire.AccountFence) error

func Accept(ctx context.Context, tx pgx.Tx, stamp wire.Stamp, a wire.AccountFence, apply Apply) error {
	current, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if !stamp.Valid() || current != stamp || !a.Valid() || apply == nil {
		return errors.New("invalid account exchange binding")
	}
	var previous wire.AccountFence
	var priorStamp wire.Stamp
	err = tx.QueryRow(ctx, `SELECT stamp,record FROM app.restore_account_fences WHERE owner_id=$1 AND restore_id=$2`, a.ID, stamp.RestoreID).
		Scan(&priorStamp, &previous)
	if err == nil && (priorStamp != stamp || previous != a) {
		return errors.New("account restore receipt changed")
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if err = apply(ctx, tx, stamp, a); err != nil {
		return err
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.restore_account_fences(owner_id,stamp,record) VALUES($1,$2,$3) ON CONFLICT(restore_id,owner_id) DO NOTHING`,
		a.ID,
		stamp,
		a,
	)
	return err
}

func Proof(
	ctx context.Context,
	tx pgx.Tx,
	validate func(context.Context, pgx.Tx, wire.Stamp) error,
	peer *wire.AccountProof,
) (wire.AccountProof, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return wire.AccountProof{}, err
	}
	if validate == nil {
		return wire.AccountProof{}, errors.New("account verifier missing")
	}
	if err = validate(ctx, tx, stamp); err != nil {
		return wire.AccountProof{}, err
	}
	b, err := wire.NewAccountBuilder(stamp)
	if err != nil {
		return wire.AccountProof{}, err
	}
	rows, err := tx.Query(
		ctx,
		`SELECT owner_id::text,stamp,record FROM app.restore_account_fences WHERE restore_id=$1 ORDER BY owner_id`,
		stamp.RestoreID,
	)
	if err != nil {
		return wire.AccountProof{}, err
	}
	for rows.Next() {
		var id string
		var receiptStamp wire.Stamp
		var a wire.AccountFence
		if err = rows.Scan(&id, &receiptStamp, &a); err != nil {
			break
		}
		if receiptStamp != stamp || id != a.ID {
			err = errors.New("account receipt uses another restore")
			break
		}
		if err = b.Add(a); err != nil {
			break
		}
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return wire.AccountProof{}, err
	}
	proof := b.Seal()
	if peer == nil {
		return proof, nil
	}
	if !peer.Valid() || *peer != proof {
		return proof, errors.New("account authority agreement failed")
	}
	_, err = tx.Exec(ctx, `INSERT INTO app.restore_account_proof(restore_id,proof) VALUES($1,$2)
 ON CONFLICT(restore_id) DO UPDATE SET proof=excluded.proof,verified_at=now()`, stamp.RestoreID, proof)
	return proof, err
}
