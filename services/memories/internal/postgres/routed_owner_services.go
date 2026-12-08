package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	auditwire "memoryplanet/contracts/audit"
	identity "memoryplanet/contracts/identity"
	storagewire "memoryplanet/contracts/storage"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/provisioning"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// RoutedOwnerServices keeps owner-local inventory, audit and admission separate
// from cross-owner user commands. None of these methods scans another primary
// to find an owner or holds an SQL root during an Identity request.
type RoutedOwnerServices struct {
	reads     *RoutedReads
	directory access.Directory
}

func NewRoutedOwnerServices(router *shards.Router, directory access.Directory) (*RoutedOwnerServices, error) {
	if directory == nil {
		return nil, errors.New("Identity directory required")
	}
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	return &RoutedOwnerServices{reads: reads, directory: directory}, nil
}

func (r *RoutedOwnerServices) Provision(ctx context.Context, command identity.ProvisionCommand, status identity.AccountStatus) error {
	if err := validateOwnerFact(command.OwnerID, status); err != nil {
		return err
	}
	if !canonicalID(command.WorkflowID) || !canonicalID(command.RecoveryEpoch) || command.Generation < 1 {
		return fault.New("invalid_request")
	}
	if command.RecoveryEpoch != r.reads.router.Catalog().Epoch() || status.Generation != command.Generation ||
		status.State != "ACTIVE" && status.State != "PENDING_VERIFICATION" {
		return fault.New("state_conflict")
	}
	return r.reads.ownedSQL(ctx, command.OwnerID, func(ctx context.Context, store *Store, tx pgx.Tx) error {
		if err := store.Provision(ctx, command, status); err != nil {
			return err
		}
		if _, err := readRevision(ctx, store, command.OwnerID, -1); err != nil {
			return err
		}
		var private int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM app.access_categories WHERE owner_id=$1 AND is_private_system`, command.OwnerID).Scan(&private); err != nil {
			return err
		}
		if private != 1 {
			return fault.New("dependency_unavailable")
		}
		return nil
	})
}

func (r *RoutedOwnerServices) TrashPage(ctx context.Context, status identity.AccountStatus, q storagewire.TrashQuery) (storagewire.TrashPage, error) {
	if err := validateOwnerFact(status.ID, status); err != nil {
		return storagewire.TrashPage{}, err
	}
	if q.Revision < 0 || q.After != "" && (!canonicalID(q.After) || q.Revision == 0) {
		return storagewire.TrashPage{}, fault.New("invalid_request")
	}
	var out storagewire.TrashPage
	err := r.reads.ownedSQL(ctx, status.ID, func(ctx context.Context, store *Store, _ pgx.Tx) error {
		var err error
		out, err = store.TrashPage(ctx, status, q)
		if err != nil {
			return err
		}
		if out.OwnerID != status.ID || out.OwnerGeneration != status.Generation || out.RecoveryEpoch != r.reads.router.Catalog().Epoch() || out.Revision < 1 || len(out.IDs) > storagewire.TrashPageSize {
			return fault.New("dependency_unavailable")
		}
		previous := q.After
		for _, id := range out.IDs {
			if !canonicalID(id) || id <= previous {
				return fault.New("dependency_unavailable")
			}
			previous = id
		}
		if out.Next != "" && (len(out.IDs) != storagewire.TrashPageSize || out.Next != previous) {
			return fault.New("dependency_unavailable")
		}
		return nil
	})
	if err != nil {
		return storagewire.TrashPage{}, err
	}
	return out, nil
}

func (r *RoutedOwnerServices) AuditWindow(ctx context.Context, actor string, window auditwire.Window) (auditwire.Page, error) {
	if !window.Valid() {
		return auditwire.Page{}, fault.New("invalid_request")
	}
	status, err := freshOwnerStatus(ctx, r.directory, actor)
	if err != nil {
		return auditwire.Page{}, err
	}
	if status.State != "ACTIVE" || status.Blocked || !status.Provisioned {
		return auditwire.Page{}, fault.New("authentication_required")
	}
	var out auditwire.Page
	err = r.reads.ownedSQL(ctx, actor, func(ctx context.Context, store *Store, tx pgx.Tx) error {
		if err := refreshSubject(ctx, tx, status); err != nil {
			return err
		}
		var active bool
		if err := tx.QueryRow(ctx, `SELECT state='ACTIVE' AND NOT tombstoned AND provisioned AND generation=$2 AND version<=$3 FROM app.subjects WHERE id=$1 FOR SHARE`, actor, status.Generation, status.Version).Scan(&active); err != nil {
			return err
		}
		if !active {
			return fault.New("authentication_required")
		}
		var err error
		out, err = store.AuditWindow(ctx, actor, window)
		return err
	})
	if err != nil {
		return auditwire.Page{}, err
	}
	return out, nil
}

// The caller has already authenticated before the handle lookup. Admission is
// pinned to that caller's owner bucket, so a failed route cannot fall back to
// a second independent rate-limit counter.
func (r *RoutedOwnerServices) LimitLookup(ctx context.Context, actor string) error {
	var admission error
	err := r.reads.ownedSQL(ctx, actor, func(ctx context.Context, store *Store, _ pgx.Tx) error {
		admission = store.LimitLookup(ctx, actor)
		if fault.Code(admission) == "rate_limited" {
			return nil
		}
		return admission
	})
	if err != nil {
		return err
	}
	return admission
}

var _ provisioning.Repository = (*RoutedOwnerServices)(nil)
