package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/fault"
)

// The caller holds the storage-account lock. This receipt and its effect commit
// together; validation failure rolls both back. Keys never contain credentials.
func uploadCommand(
	ctx context.Context,
	tx pgx.Tx,
	owner, id, action, key string,
	payload []byte,
) (bool, error) {
	if key == "" || len(key) > 128 || strings.ContainsAny(key, "\r\n") {
		return false, fault.New("precondition_required")
	}
	keyHash, requestHash := sha256.Sum256([]byte(key)), sha256.Sum256(payload)
	var previous []byte
	err := tx.QueryRow(ctx, `SELECT request_hash FROM app.upload_commands
        WHERE owner_id=$1 AND upload_id=$2 AND action=$3 AND key_hash=$4`, owner, id, action, keyHash[:]).Scan(&previous)
	if err == nil {
		if !bytes.Equal(previous, requestHash[:]) {
			return false, fault.New("idempotency_conflict")
		}
		return true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return false, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO app.upload_commands(owner_id,upload_id,action,key_hash,request_hash)
        VALUES($1,$2,$3,$4,$5)`, owner, id, action, keyHash[:], requestHash[:])
	return false, err
}
