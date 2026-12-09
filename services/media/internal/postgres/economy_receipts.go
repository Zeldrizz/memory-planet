package postgres

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/economy"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

func (s *Store) EconomyCommandReceipt(ctx context.Context, owner, id string) (wire.Receipt, error) {
	if !upload.ValidID(owner) || !upload.ValidID(id) {
		return wire.Receipt{}, fault.New("invalid_request")
	}
	var out wire.Receipt
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var raw, hash []byte
		if err := tx.QueryRow(ctx, `SELECT receipt,admission_hash FROM app.economy_commands WHERE id=$1 AND owner_id=$2 AND recovery_epoch=$3`, id, owner, s.Epoch).Scan(&raw, &hash); err != nil {
			return err
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		err := decoder.Decode(&out)
		var extra any
		if err != nil || decoder.Decode(&extra) != io.EOF || len(hash) != 32 || out.ID != id || out.AdmissionHash != hex.EncodeToString(hash) || (out.ErrorCode != "" && out.ErrorCode != "state_conflict" && out.ErrorCode != "resource_not_found") {
			return fault.New("dependency_unavailable")
		}
		return nil
	})
	if err != nil {
		return wire.Receipt{}, err
	}
	return out, nil
}
