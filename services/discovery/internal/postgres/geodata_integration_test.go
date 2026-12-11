//go:build integration

package postgres_test

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/discovery/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/testkit"
)

func cityZIP(t *testing.T, body string) (string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cities500.zip")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	writer := zip.NewWriter(file)
	entry, err := writer.Create("cities500.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = entry.Write([]byte(body)); err != nil {
		t.Fatal(err)
	}
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	return path, hex.EncodeToString(digest[:])
}

func TestCityCatalogMultilingualLookupAndFailedImportRollback(t *testing.T) {
	s, runtime := catalogFixture(t)
	ctx := context.Background()
	row := "1835848\tSeoul\tSeoul\tСеул,서울,SEOUL\t37.566\t126.978\tP\tPPLC\tKR\t\t11\t\t\t\t9600000\t\t0\tAsia/Seoul\t2026-09-01\n"
	path, hash := cityZIP(t, row)
	count, err := s.ImportCities(ctx, path, hash, 1)
	if err != nil || count != 1 {
		t.Fatal(count, err)
	}
	var before, after time.Time
	if err := s.Pool.QueryRow(ctx, "SELECT imported_at FROM geodata.catalog_version WHERE singleton").Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ImportCities(ctx, path, hash, 1); err != nil {
		t.Fatal(err)
	}
	if err := s.Pool.QueryRow(ctx, "SELECT imported_at FROM geodata.catalog_version WHERE singleton").Scan(&after); err != nil {
		t.Fatal(err)
	}
	if !before.Equal(after) {
		t.Fatal("same catalogue was rewritten", before, after)
	}
	for _, q := range []string{"сеул", "СЕУЛ", "서울", "Seoul", "ＳＥＯＵＬ"} {
		places, err := runtime.SearchCities(ctx, q)
		if err != nil || len(places) != 1 || places[0].Country != "KR" || places[0].ID != "geonames:1835848" {
			t.Fatal(q, places, err)
		}
	}
	places, err := runtime.SearchCities(ctx, "Se%")
	if err != nil || len(places) != 0 {
		t.Fatal("query wildcard expanded", places, err)
	}
	corrupt, badHash := cityZIP(t, row+"broken row\n")
	if _, err = s.ImportCities(ctx, corrupt, badHash, 1); err == nil {
		t.Fatal("malformed catalog accepted")
	}
	places, err = runtime.SearchCities(ctx, "Сеул")
	if err != nil || len(places) != 1 {
		t.Fatal("failed import destroyed old catalog", err)
	}
	if _, err = s.ImportCities(
		ctx,
		path,
		"0000000000000000000000000000000000000000000000000000000000000000",
		1,
	); err == nil {
		t.Fatal("checksum mismatch accepted")
	}
}

func catalogFixture(t *testing.T) (*postgres.Store, *postgres.Store) {
	t.Helper()
	ctx := context.Background()
	cfg := testkit.OwnedDatabase(t, "discovery")
	if err := migrations.Apply(ctx, cfg.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, cfg.MigrationDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	if _, err = conn.Exec(ctx, "SET ROLE mp_discovery_owner"); err != nil {
		t.Fatal(err)
	}
	pool, err := database.Open(ctx, cfg.RuntimeDSN, "catalog-test", 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return &postgres.Store{
			Pool:  conn,
			Epoch: cfg.RecoveryEpoch,
		}, &postgres.Store{
			Pool:  pool,
			Epoch: cfg.RecoveryEpoch,
		}
}
