package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/discovery/internal/cacheadmin"
	"memoryplanet/discovery/internal/candidatecache"
	"memoryplanet/discovery/internal/config"
	"memoryplanet/discovery/internal/deletion"
	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/discovery/internal/transport"
	"memoryplanet/discovery/internal/worker"
	"memoryplanet/discovery/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identityclient"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/runtimehealth"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/telemetry"
)

func run(ctx context.Context, logger *slog.Logger) error {
	if len(os.Args) == 3 && os.Args[1] == "probe" {
		return runtimehealth.Probe(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), os.Args[2])
	}
	if len(os.Args) == 2 && os.Args[1] == "configure-cache-upgrade" {
		return cacheadmin.RunUpgrade(ctx)
	}
	if len(os.Args) == 2 && os.Args[1] == "configure-cache" {
		return cacheadmin.Run(ctx)
	}
	if len(os.Args) == 2 && os.Args[1] == "configure-broker" {
		deadline, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		return worker.ConfigureBroker(deadline)
	}
	if len(os.Args) == 2 && os.Args[1] == "migrate" {
		deadline, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		return migrations.Apply(deadline, os.Getenv("MP_DATABASE_URL"))
	}
	if len(os.Args) == 4 && os.Args[1] == "import-catalog" {
		deadline, cancel := context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()
		conn, err := pgx.Connect(deadline, os.Getenv("MP_DATABASE_URL"))
		if err != nil {
			return errors.New("catalog operator connection failed")
		}
		defer conn.Close(context.Background())
		if _, err := conn.Exec(deadline, "SET ROLE mp_discovery_owner"); err != nil {
			return errors.New("catalog import requires Discovery migration credentials")
		}
		store := postgres.Store{Pool: conn, Epoch: os.Getenv("MP_RECOVERY_EPOCH")}
		count, err := store.ImportCities(deadline, os.Args[2], os.Args[3], 100000)
		if err != nil {
			return errors.New("catalog import rejected; previous complete catalog retained")
		}
		logger.Info("city catalog imported", "cities", count)
		return nil
	}
	c, err := config.Load()
	if err != nil {
		return err
	}
	pool, err := database.Open(ctx, c.DSN, "discovery", 8)
	if err != nil {
		return err
	}
	defer pool.Close()
	telemetry.Default().ObserveDatabase(pool)
	return runtimehealth.Run(
		ctx,
		os.Getenv("MP_DIAGNOSTICS_ADDR"),
		func(ctx context.Context) error { return recovery.ReadyEpoch(ctx, pool, c.Epoch) },
		func(ctx context.Context) error {
			store := &postgres.Store{Pool: pool, Epoch: c.Epoch}
			if len(os.Args) == 2 && os.Args[1] == "worker" {
				return worker.Run(ctx, c, store, events.LocalInbox{
					Pool:  pool,
					Check: func(ctx context.Context) error { return recovery.ReadyEpoch(ctx, pool, c.Epoch) },
				}, logger)
			}
			authTLS, err := identitytls.Client(c.TLS, "identity")
			if err != nil {
				return err
			}
			client := servicehttp.Client(authTLS)
			defer client.CloseIdleConnections()
			authority := &identityclient.Client{
				Audience: "discovery",
				RPC:      servicehttp.RPC{HTTP: client, Endpoint: c.IdentityURL},
			}
			tlsConfig, err := identitytls.Server(c.TLS)
			if err != nil {
				return err
			}
			var projection transport.Projection = store
			if c.Cache.Mode != "off" {
				cache, key, err := candidatecache.Open(c.Cache, c.TLS)
				if err != nil {
					return err
				}
				defer cache.Close()
				cached, err := candidatecache.New(store, cache, key, telemetry.Default().Registry)
				if err != nil {
					return err
				}
				projection = cached
			}
			server := transport.Server{
				Projection: projection,
				Deleter:    deletion.Service{Identity: authority, Repository: store, Epoch: c.Epoch},
				Catalog:    store,
				Config:     c,
				Ready:      store.Ready,
				Logger:     logger,
			}
			listener, err := net.Listen("tcp", c.Listen)
			if err != nil {
				return errors.New("discovery listener unavailable")
			}
			defer listener.Close()
			logger.Info("discovery service started", "transport", "mtls")
			return servicehttp.Serve(
				ctx,
				listener,
				recovery.ProtectEpoch(pool, c.Epoch, server.Handler()),
				tlsConfig,
			)
		},
	)
}

func main() {
	logger := diagnostics.NewLogger(os.Stdout, "discovery")
	slog.SetDefault(logger)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger); err != nil {
		logger.With(diagnostics.Cause(err)).Error("discovery stopped")
		os.Exit(1)
	}
}
