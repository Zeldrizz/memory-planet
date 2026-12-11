package recoveryset

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/shards"
)

// VerifyRuntimePoolers checks the application path after the direct SQL
// confirmation. It uses the same restricted role and transaction fence as
// the application, without granting access or changing domain data.
func (v Verified) VerifyRuntimePoolers(ctx context.Context, plan wire.ActivationPlan, confirmed map[string]wire.ActivationReceipt, cfg RuntimeCatalogueConfig) (int, error) {
	bundle, err := v.RuntimeCatalogues(plan, confirmed, cfg)
	if err != nil {
		return 0, err
	}
	directory, err := os.MkdirTemp("", "mp-verify-poolers-")
	if err != nil {
		return 0, errors.New("private temporary credential directory unavailable")
	}
	defer os.RemoveAll(directory)

	for _, secret := range bundle.Items {
		catalog, err := shards.Parse(bytes.NewReader(secret.Data["catalog.json"]))
		if err != nil {
			return 0, err
		}
		dir := filepath.Join(directory, catalog.Service())
		if err := writeVerificationFiles(dir, catalog, secret.Data); err != nil {
			return 0, err
		}
		primaries := make([]wire.ActivationShard, 0, len(catalog.Endpoints()))
		for _, endpoint := range catalog.Endpoints() {
			primaries = append(primaries, plan.Layout.Primaries[catalog.Service()+"/"+endpoint.ID])
		}
		if err := verifyRuntimeOwner(ctx, catalog, dir, primaries, restoredDatabaseName(catalog.Service(), plan.Stamp.RestoreID)); err != nil {
			return 0, err
		}
	}
	return len(confirmed), nil
}

func writeVerificationFiles(dir string, catalog *shards.Catalog, data map[string][]byte) error {
	if err := os.Mkdir(dir, 0700); err != nil {
		return errors.New("private service credentials could not be staged for verification")
	}
	ca := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(ca, data["ca.crt"], 0600); err != nil {
		return errors.New("private SQL CA could not be staged for verification")
	}
	for _, endpoint := range catalog.Endpoints() {
		address, err := url.Parse(string(data[endpoint.DSNFile]))
		if err != nil || address == nil {
			return errors.New("invalid restored runtime endpoint")
		}
		query := address.Query()
		query.Set("sslrootcert", ca)
		address.RawQuery = query.Encode()
		if err := os.WriteFile(filepath.Join(dir, endpoint.DSNFile), []byte(address.String()), 0600); err != nil {
			return errors.New("restored runtime connection file could not be staged for verification")
		}
	}
	return nil
}

func verifyRuntimeOwner(ctx context.Context, catalog *shards.Catalog, directory string, primaries []wire.ActivationShard, expectedDatabase string) error {
	options := shards.DefaultOptions()
	options.MaxConnsPerShard = 1
	router, err := shards.Open(ctx, catalog, directory, options)
	if err != nil {
		return fmt.Errorf("%s: cannot initialize the restored runtime router", catalog.Service())
	}
	defer router.Close()

	sort.Slice(primaries, func(i, j int) bool { return primaries[i].Shard < primaries[j].Shard })
	group, request := errgroup.WithContext(ctx)
	group.SetLimit(4)
	for _, primary := range primaries {
		group.Go(func() error {
			for _, span := range primary.Buckets {
				err := router.WithBucket(request, span.First, func(ctx context.Context, tx pgx.Tx, route shards.Route) error {
					if route.ShardID != primary.Shard || route.Generation != span.Generation {
						return errors.New("unexpected bucket route")
					}
					var actualDB string
					var backendTLS bool
					err := tx.QueryRow(ctx, `SELECT current_database(), EXISTS(
    SELECT FROM pg_stat_ssl WHERE pid=pg_backend_pid() AND ssl AND version='TLSv1.3'
)`).Scan(&actualDB, &backendTLS)
					if err != nil || actualDB != expectedDatabase || !backendTLS {
						return errors.New("unexpected database name or PostgreSQL TLS session")
					}
					return nil
				})
				if err != nil {
					// PostgreSQL and driver errors can contain private addresses or DSNs.
					return fmt.Errorf("%s: runtime pooler did not verify bucket %d", primary.Key(), span.First)
				}
			}
			return nil
		})
	}
	return group.Wait()
}
