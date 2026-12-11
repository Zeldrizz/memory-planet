package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/platform/fault"
)

// Accepted quota work remains bound to its author even after that author's
// session is revoked. This check is placement, not a second admission decision.
func lockAdminAuthor(ctx context.Context, store *Store, owner, id string) error {
	var valid bool
	if err := store.Pool.QueryRow(ctx, `SELECT actor_id=$2 FROM app.admin_commands WHERE id=$1 FOR UPDATE`, id, owner).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return fault.New("resource_not_found")
	}
	return nil
}

func (s *Store) AdminAdmissionFor(ctx context.Context, owner, id string) (wire.Admission, error) {
	var out wire.Admission
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		scoped := &Store{Pool: tx, Epoch: s.Epoch}
		if err := lockAdminAuthor(ctx, scoped, owner, id); err != nil {
			return err
		}
		var err error
		out, err = scoped.AdminAdmission(ctx, id)
		if err == nil && out.Command.ActorID != owner {
			return fault.New("state_conflict")
		}
		return err
	})
	if err != nil {
		return wire.Admission{}, err
	}
	return out, nil
}

func (s *Store) AdminReceiptFor(ctx context.Context, owner string, receipt wire.Receipt) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		scoped := &Store{Pool: tx, Epoch: s.Epoch}
		if err := lockAdminAuthor(ctx, scoped, owner, receipt.CommandID); err != nil {
			return err
		}
		return scoped.AdminReceipt(ctx, receipt)
	})
}

func (s *RoutedRepository) AdminAdmissionFor(ctx context.Context, owner, id string) (wire.Admission, error) {
	var out wire.Admission
	err := s.owned(ctx, owner, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.AdminAdmissionFor(ctx, owner, id)
		return err
	})
	if err != nil {
		return wire.Admission{}, err
	}
	return out, nil
}

func (s *RoutedRepository) AdminReceiptFor(ctx context.Context, owner string, receipt wire.Receipt) error {
	return s.owned(ctx, owner, func(ctx context.Context, store *Store) error {
		return store.AdminReceiptFor(ctx, owner, receipt)
	})
}
