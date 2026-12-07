package events

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

type CheckpointReader interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

func Checkpoint(ctx context.Context, db CheckpointReader) (out wire.EventCheckpoint, err error) {
	out.Algorithm = "sha256-lines-v1"
	out.OutboxCount, out.OutboxSHA256, err = digestCheckpointRows(
		ctx,
		db,
		`SELECT event_id::text||':'||encode(sha256(envelope),'hex') FROM runtime.outbox ORDER BY event_id`,
	)
	if err != nil {
		return out, err
	}
	out.InboxCount, out.InboxSHA256, err = digestCheckpointRows(
		ctx,
		db,
		`SELECT producer||':'||event_id::text||':'||encode(envelope_sha256,'hex') FROM runtime.inbox ORDER BY producer,event_id`,
	)
	if err != nil {
		return out, err
	}
	err = db.QueryRow(ctx, `SELECT (SELECT count(*) FROM runtime.outbox WHERE dispatched_at IS NULL),(SELECT count(*) FROM runtime.quarantine WHERE resolved_at IS NULL)`).
		Scan(&out.Pending, &out.Quarantined)
	return out, err
}
func digestCheckpointRows(ctx context.Context, db CheckpointReader, query string) (int64, string, error) {
	rows, err := db.Query(ctx, query)
	if err != nil {
		return 0, "", err
	}
	defer rows.Close()
	h := sha256.New()
	var n int64
	for rows.Next() {
		var value string
		if err = rows.Scan(&value); err != nil {
			return 0, "", err
		}
		_, _ = io.WriteString(h, value+"\n")
		n++
	}
	return n, hex.EncodeToString(h.Sum(nil)), rows.Err()
}
