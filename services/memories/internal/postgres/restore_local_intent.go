package postgres

import (
	"bytes"
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/privacysink"
)

// A local intent and its live restriction commit in the same transaction. An
// exact copy in the restored database proves that this restriction is already
// included in the backup. Reapplying it could erase a later authorized edit.
// A different producer's event does not establish coverage on this database.
func localRestrictionCovered(ctx context.Context, tx pgx.Tx, event privacysink.Verified) (bool, error) {
	intent := event.Intent
	if intent.Producer != "memories" && !(event.SchemaVersion == 1 && intent.Producer == "") {
		return false, nil
	}
	var owner, action, digest string
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT owner_id::text,action,envelope_hash,envelope
        FROM app.privacy_intents WHERE id=$1`, intent.ID).Scan(&owner, &action, &digest, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if owner != intent.OwnerID || action != intent.Action || digest != event.Receipt.Reference ||
		len(raw) == 0 || wire.HexHash(raw) != digest || !bytes.Equal(raw, event.RawEnvelope) {
		return false, errors.New("restored local restriction conflicts with verified journal event")
	}
	return true, nil
}
