package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"

	"memoryplanet/discovery/internal/candidatecache"
	"memoryplanet/discovery/internal/config"
	"memoryplanet/discovery/internal/deletion"
	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/discovery/internal/transport"
	"memoryplanet/platform/identityclient"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/telemetry"
)

type apiRepository interface {
	transport.Projection
	transport.Catalog
	deletion.Repository
	Ready(context.Context) error
}

func serveAPI(ctx context.Context, c config.Config, logger *slog.Logger, repository apiRepository,
	fence *shards.Router, protect func(http.Handler) http.Handler) error {
	authTLS, err := identitytls.Client(c.TLS, "identity")
	if err != nil {
		return err
	}
	client := servicehttp.Client(authTLS)
	defer client.CloseIdleConnections()
	authority := &identityclient.Client{Audience: "discovery", RPC: servicehttp.RPC{HTTP: client, Endpoint: c.IdentityURL}}
	tlsConfig, err := identitytls.Server(c.TLS)
	if err != nil {
		return err
	}
	var projection transport.Projection = repository
	if c.Cache.Mode != "off" {
		cache, key, err := candidatecache.Open(c.Cache, c.TLS)
		if err != nil {
			return err
		}
		defer cache.Close()
		cached, err := candidatecache.New(repository, cache, key, telemetry.Default().Registry)
		if err != nil {
			return err
		}
		projection = cached
		if fence != nil {
			guarded, err := postgres.NewGuardedCandidates(fence, cached)
			if err != nil {
				return err
			}
			projection = guarded
		}
	}
	server := transport.Server{
		Projection: projection, Deleter: deletion.Service{Identity: authority, Repository: repository, Epoch: c.Epoch},
		Catalog: repository, Config: c, Ready: repository.Ready, Logger: logger,
	}
	listener, err := net.Listen("tcp", c.Listen)
	if err != nil {
		return errors.New("discovery listener unavailable")
	}
	defer listener.Close()
	handler := server.Handler()
	if protect != nil {
		handler = protect(handler)
	}
	logger.Info("discovery service started", "transport", "mtls")
	return servicehttp.Serve(ctx, listener, handler, tlsConfig)
}
