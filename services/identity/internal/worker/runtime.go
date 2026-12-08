package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	admin "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/config"
	"memoryplanet/identity/internal/deletion"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/internal/provisioning"
	"memoryplanet/platform/events"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/recovery"
)

type Repository interface {
	jobs.Repository
	ExecuteAccountAdmin(context.Context, string, string) error
	ExecuteOperatorRole(context.Context, string) error
	provisioning.Repository
	deletion.Repository
	privacyRepository
	AdminAdmissionFor(context.Context, string, string) (admin.Admission, error)
	AdminReceiptFor(context.Context, string, admin.Receipt) error
}

type runtime struct {
	repository                  Repository
	outbox                      events.OutboxRepository
	registration                func(context.Context) (bool, error)
	pollInterval, errorInterval time.Duration
}

// Run keeps the explicitly selected one-database deployment mode. Registration
// is synchronous there; no synthetic asynchronous registration loop is added.
func Run(ctx context.Context, cfg config.Config, pool *pgxpool.Pool, store *postgres.Store, logger *slog.Logger) error {
	if pool == nil || store == nil || cfg.Epoch != store.Epoch {
		return errors.New("invalid local worker dependencies")
	}
	outbox := events.LocalOutbox{Pool: pool, Producer: "identity", Epoch: cfg.Epoch, Check: func(ctx context.Context) error {
		return recovery.ReadyEpoch(ctx, pool, cfg.Epoch)
	}}
	return run(ctx, cfg, runtime{repository: store, outbox: outbox, pollInterval: time.Second, errorInterval: 2 * time.Second}, logger)
}

func RunRouted(ctx context.Context, cfg config.Config, store *postgres.RoutedRepository, logger *slog.Logger) error {
	if store == nil || cfg.Epoch != store.RecoveryEpoch() {
		return errors.New("invalid routed worker dependencies")
	}
	outbox, err := store.OutboxRepository()
	if err != nil {
		return err
	}
	return run(ctx, cfg, runtime{repository: store, outbox: outbox, registration: store.RegistrationOnce,
		pollInterval: 100 * time.Millisecond, errorInterval: 200 * time.Millisecond}, logger)
}

var _ Repository = (*postgres.Store)(nil)
var _ Repository = (*postgres.RoutedRepository)(nil)
