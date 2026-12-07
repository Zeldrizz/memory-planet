package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

// A PARTIAL import may resume its retained source, but a terminal close is
// irreversible. Capacity accounting is serialized with new archive admissions.
func (s *Store) ResumeImport(ctx context.Context, w wire.Workflow, status identity.AccountStatus) error {
	if w.Kind != "IMPORT" {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var limit int
		if err := tx.QueryRow(ctx, `SELECT owner_active_operations FROM app.archive_capacity WHERE singleton FOR UPDATE`).
			Scan(&limit); err != nil {
			return err
		}
		if err := lockArchiveOwner(ctx, tx, w, status, false); err != nil {
			return err
		}
		current, err := archiveReservation(ctx, tx, w.ID)
		if err != nil {
			return err
		}
		if current.Workflow != w || current.Released || current.State == "CLOSED" {
			return fault.New("state_conflict")
		}
		if current.State == "ACTIVE" {
			return nil
		}
		if current.State != "RETAINED" {
			return fault.New("state_conflict")
		}
		var active int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.archive_workflows WHERE owner_id=$1 AND state='ACTIVE'`, w.OwnerID).
			Scan(&active); err != nil {
			return err
		}
		if active >= limit {
			return fault.New("rate_limited")
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.archive_workflows SET state='ACTIVE',updated_at=now() WHERE id=$1`,
			w.ID,
		)
		return err
	})
}
