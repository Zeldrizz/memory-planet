package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/storage"
	"memoryplanet/platform/fault"
)

// TrashPage returns identifiers only to Media. Every page is tied to the same
// authoritative revision; no offset pagination, content or approximate counts.
func (s *Store) TrashPage(
	ctx context.Context,
	status identity.AccountStatus,
	q wire.TrashQuery,
) (wire.TrashPage, error) {
	out := wire.TrashPage{
		OwnerID:         status.ID,
		OwnerGeneration: status.Generation,
		RecoveryEpoch:   s.Epoch,
		IDs:             []string{},
	}
	if status.State != "ACTIVE" || status.Blocked || !status.Provisioned || q.RecoveryEpoch != s.Epoch {
		return out, fault.New("resource_not_found")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := refreshSubject(ctx, tx, status); err != nil {
			return err
		}
		var active bool
		if err := tx.QueryRow(ctx, `SELECT state='ACTIVE' AND NOT tombstoned AND generation=$2 AND version<=$3 FROM app.subjects WHERE id=$1 FOR UPDATE`, status.ID, status.Generation, status.Version).
			Scan(&active); err != nil {
			return err
		}
		if !active {
			return fault.New("resource_not_found")
		}
		// The revision is locked across the page query. Audited writers cannot
		// commit a different lifecycle without advancing this row.
		if err := tx.QueryRow(ctx, `SELECT spatial_revision FROM app.owner_revisions WHERE owner_id=$1 FOR SHARE`, status.ID).
			Scan(&out.Revision); err != nil {
			return err
		}
		if q.Revision != 0 && q.Revision != out.Revision {
			return fault.New("version_conflict")
		}
		rows, err := tx.Query(ctx, `SELECT id::text FROM app.memories WHERE owner_id=$1 AND state='TRASHED'
            AND (nullif($2,'')::uuid IS NULL OR id>nullif($2,'')::uuid) ORDER BY id LIMIT $3`, status.ID, q.After, wire.TrashPageSize+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err = rows.Scan(&id); err != nil {
				return err
			}
			out.IDs = append(out.IDs, id)
		}
		if err = rows.Err(); err != nil {
			return err
		}
		if len(out.IDs) > wire.TrashPageSize {
			out.IDs = out.IDs[:wire.TrashPageSize]
			out.Next = out.IDs[len(out.IDs)-1]
		}
		return nil
	})
	return out, err
}
