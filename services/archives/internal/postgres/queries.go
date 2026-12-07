package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) ExportList(ctx context.Context, status identity.AccountStatus) ([]workflow.Status, error) {
	out := []workflow.Status{}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		rows, err := tx.Query(
			ctx,
			`SELECT id::text,CASE WHEN state='READY' AND expires_at<=now() THEN 'EXPIRED' ELSE state END,
            counts,1,created_at,expires_at,error_code,result_bytes,result_sha256
            FROM app.workflows WHERE owner_id=$1 AND admitted AND kind='EXPORT' ORDER BY created_at DESC,id DESC LIMIT 50`,
			status.ID,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var item workflow.Status
			if err = rows.Scan(
				&item.ID,
				&item.State,
				&item.Counts,
				&item.ManifestVersion,
				&item.CreatedAt,
				&item.ExpiresAt,
				&item.ErrorCode,
				&item.Bytes,
				&item.SHA256,
			); err != nil {
				return err
			}
			out = append(out, item)
		}
		return rows.Err()
	})
	return out, err
}

func (s *Store) Download(
	ctx context.Context,
	status identity.AccountStatus,
	id string,
) (wire.Workflow, wire.Output, error) {
	var workflow wire.Workflow
	var output wire.Output
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		var raw []byte
		err := tx.QueryRow(ctx, `SELECT id::text,owner_id::text,kind,generation,owner_generation,recovery_epoch::text,output FROM app.workflows
            WHERE id=$1 AND owner_id=$2 AND owner_generation=$3 AND recovery_epoch=$4 AND admitted AND kind='EXPORT'
                AND state='READY' AND NOT closed AND expires_at>now() FOR SHARE`, id, status.ID, status.Generation, s.Epoch).
			Scan(&workflow.ID, &workflow.OwnerID, &workflow.Kind, &workflow.Generation, &workflow.OwnerGeneration, &workflow.RecoveryEpoch, &raw)
		if err != nil {
			return err
		}
		if json.Unmarshal(raw, &output) != nil || !output.Ready {
			return fault.New("resource_not_found")
		}
		return nil
	})
	return workflow, output, err
}
