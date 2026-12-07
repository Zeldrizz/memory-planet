package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
)

func (s *Store) RenewUpload(
	ctx context.Context,
	status identity.AccountStatus,
	proof wire.Access,
	key string,
) (processing.Upload, error) {
	var out processing.Upload
	if !proof.Mutable {
		return out, fault.New("state_conflict")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var err error
		out, err = lockUpload(ctx, tx, status, proof, s.Epoch)
		if err != nil {
			return err
		}
		repeated, err := uploadCommand(ctx, tx, status.ID, out.ID, "renew", key, []byte(`"renew"`))
		if err != nil {
			return err
		}
		if !repeated {
			tag, err := tx.Exec(ctx, `UPDATE app.upload_sessions SET expires_at=now()+interval '24 hours',
                renew_count=renew_count+1,updated_at=now()
                WHERE id=$1 AND state='UPLOADING' AND expires_at>now() AND renew_count<3`, out.ID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return fault.New("operation_expired")
			}
			out, err = lockUpload(ctx, tx, status, proof, s.Epoch)
			if err != nil {
				return err
			}
		}
		return readParts(ctx, tx, &out)
	})
	return out, err
}
