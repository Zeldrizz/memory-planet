package shards

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func preparationFixture(t *testing.T, spec Spec) Preparation {
	t.Helper()
	directory := t.TempDir()
	for _, endpoint := range spec.Shards {
		raw := "host=pg.example.test user=mp_discovery_migration dbname=mp_discovery password=test-only-secret sslmode=verify-full"
		if err := os.WriteFile(filepath.Join(directory, endpoint.DSNFile), []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "catalog.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return Preparation{Service: spec.Service, Epoch: spec.RecoveryEpoch, CatalogueFile: path}
}

func TestPreparationValidatesTheWholeCatalogueBeforeSchemaChanges(t *testing.T) {
	cases := []struct {
		name   string
		change func(*testing.T, *Preparation)
	}{
		{"service", func(_ *testing.T, in *Preparation) { in.Service = "memories" }},
		{"epoch", func(_ *testing.T, in *Preparation) { in.Epoch = "352ab470-5a3c-4010-bc47-5c4195b70cd5" }},
		{"pooled-second-endpoint", func(t *testing.T, in *Preparation) {
			spec := testSpec()
			spec.Shards[1].ConnectionMode = TransactionPool
			raw, err := json.Marshal(spec)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(in.CatalogueFile, raw, 0600); err != nil {
				t.Fatal(err)
			}
		}},
		{"missing-second-credential", func(t *testing.T, in *Preparation) {
			if err := os.Remove(filepath.Join(filepath.Dir(in.CatalogueFile), "01.dsn")); err != nil {
				t.Fatal(err)
			}
		}},
		{"wrong-second-login", func(t *testing.T, in *Preparation) {
			path := filepath.Join(filepath.Dir(in.CatalogueFile), "01.dsn")
			if err := os.WriteFile(path, []byte("host=pg.example.test user=mp_discovery_runtime sslmode=verify-full"), 0600); err != nil {
				t.Fatal(err)
			}
		}},
		{"unverified-second-endpoint", func(t *testing.T, in *Preparation) {
			path := filepath.Join(filepath.Dir(in.CatalogueFile), "01.dsn")
			if err := os.WriteFile(path, []byte("host=pg.example.test user=mp_discovery_migration sslmode=require"), 0600); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := preparationFixture(t, testSpec())
			tc.change(t, &in)
			calls := 0
			err := Prepare(t.Context(), in, func(context.Context, string) error { calls++; return nil })
			if err == nil || calls != 0 {
				t.Fatal("invalid late input partially migrated an earlier shard", calls, err)
			}
		})
	}
}

func TestPreparationSeparatesSchemaUpgradeFromInitialPlacement(t *testing.T) {
	spec := testSpec()
	spec.MapVersion = 2
	spec.Placements[0].Generation = 2
	in := preparationFixture(t, spec)
	in.InitializePlacement = true
	calls := 0
	migrate := func(context.Context, string) error { calls++; return nil }
	if err := Prepare(t.Context(), in, migrate); err == nil || calls != 0 {
		t.Fatal("initializer accepted moved placement", calls, err)
	}
	in.InitializePlacement = false
	if err := Prepare(t.Context(), in, migrate); err != nil || calls != 2 {
		t.Fatal("schema upgrade changed placement or missed a primary", calls, err)
	}
}

func TestPreparationCancellationAndSecretSafeErrors(t *testing.T) {
	in := preparationFixture(t, testSpec())
	ctx, cancel := context.WithCancel(t.Context())
	calls := 0
	err := Prepare(ctx, in, func(context.Context, string) error { calls++; cancel(); return nil })
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatal("cancellation did not stop the next shard", calls, err)
	}
	err = Prepare(t.Context(), in, func(_ context.Context, dsn string) error { return errors.New(dsn) })
	if err == nil || strings.Contains(err.Error(), "test-only-secret") || strings.Contains(err.Error(), "password") {
		t.Fatal("migration error exposed credentials", err)
	}
}
