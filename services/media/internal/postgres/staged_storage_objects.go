package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// VisitStagedStorageObjects covers the available catalogue and retained
// recoverable objects while excluding terminal privacy and archive records.
func VisitStagedStorageObjects(ctx context.Context, tx pgx.Tx, visit func(id, key, health string, size *int64, digest *string) error) error {
	rows, err := tx.Query(ctx, `
SELECT b.id::text, b.object_key, b.health, b.actual_bytes, b.sha256
FROM app.blob_objects b
WHERE (b.state='AVAILABLE' OR
      (b.state='RETIRED' AND b.health='HEALTHY' AND b.actual_bytes IS NOT NULL AND b.sha256 IS NOT NULL))
  AND `+restoreBlobEligible+`
ORDER BY b.id`)
	if err != nil {
		return errors.New("cannot inspect staged Media objects")
	}
	defer rows.Close()
	for rows.Next() {
		var id, key, health string
		var size *int64
		var digest *string
		if err := rows.Scan(&id, &key, &health, &size, &digest); err != nil {
			return errors.New("invalid staged Media object row")
		}
		if err := visit(id, key, health, size, digest); err != nil {
			return err
		}
	}
	if rows.Err() != nil {
		return errors.New("staged Media object scan did not complete")
	}
	return nil
}
