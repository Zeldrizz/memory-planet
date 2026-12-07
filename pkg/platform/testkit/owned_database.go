package testkit

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type OwnedDatabaseConfig struct{ RuntimeDSN, MigrationDSN, RecoveryEpoch string }

// OwnedDatabase uses the fixture operator solely to create a fresh test DB with
// the same owner/runtime/migration privileges as the real service. It never
// empties or applies migrations to the running service database.
func OwnedDatabase(t *testing.T, owner string) OwnedDatabaseConfig {
	t.Helper()
	if !regexp.MustCompile(`^[a-z]+$`).MatchString(owner) {
		t.Fatal("invalid fixture owner")
	}
	directory := os.Getenv("MP_FIXTURE_DIR")
	if directory == "" {
		t.Fatal("MP_FIXTURE_DIR required")
	}
	source, err := os.ReadFile(filepath.Join(directory, "bootstrap.json"))
	if err != nil {
		t.Fatal("read fixture metadata")
	}
	var fixture struct {
		Epoch    string `json:"recovery_epoch"`
		Password string `json:"postgres_password"`
		Owners   map[string]struct {
			Runtime   string `json:"runtime_password"`
			Migration string `json:"migration_password"`
		} `json:"owners"`
	}
	if err := json.Unmarshal(source, &fixture); err != nil {
		t.Fatal("decode fixture metadata")
	}
	credentials, ok := fixture.Owners[owner]
	if !ok {
		t.Fatal("fixture owner not provisioned")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	address := url.URL{
		Scheme:   "postgres",
		Host:     "127.0.0.1:25432",
		Path:     "/postgres",
		RawQuery: "sslmode=disable",
		User:     url.UserPassword("fixture_operator", fixture.Password),
	}
	admin, err := pgx.Connect(ctx, address.String())
	if err != nil {
		t.Fatal("connect fixture operator")
	}
	name := "mp_ms_it_" + owner + "_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	quoted := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(
		ctx,
		"CREATE DATABASE "+quoted+" OWNER "+pgx.Identifier{"mp_" + owner + "_owner"}.Sanitize(),
	); err != nil {
		admin.Close(ctx)
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP DATABASE "+quoted+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
		admin.Close(ctx)
	})
	for _, statement := range []string{"REVOKE ALL ON DATABASE " + quoted + " FROM PUBLIC", "GRANT CONNECT ON DATABASE " + quoted + " TO " + pgx.Identifier{"mp_" + owner + "_runtime"}.Sanitize() + ", " + pgx.Identifier{"mp_" + owner + "_migration"}.Sanitize()} {
		if _, err := admin.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	address.Path = "/" + name
	setup, err := pgx.Connect(ctx, address.String())
	if err != nil {
		t.Fatal("connect owned test database")
	}
	defer setup.Close(ctx)
	if owner == "memories" || owner == "discovery" {
		if _, err := setup.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS postgis"); err != nil {
			t.Fatal("install fixture spatial extension: ", err)
		}
	}
	ownerRole := pgx.Identifier{"mp_" + owner + "_owner"}.Sanitize()
	runtimeRole := pgx.Identifier{"mp_" + owner + "_runtime"}.Sanitize()
	for _, schema := range []string{"app", "runtime"} {
		for _, statement := range []string{
			"CREATE SCHEMA " + schema + " AUTHORIZATION " + ownerRole,
			"GRANT USAGE ON SCHEMA " + schema + " TO " + runtimeRole,
			"ALTER DEFAULT PRIVILEGES FOR ROLE " + ownerRole + " IN SCHEMA " + schema + " GRANT SELECT,INSERT,UPDATE,DELETE ON TABLES TO " + runtimeRole,
			"ALTER DEFAULT PRIVILEGES FOR ROLE " + ownerRole + " IN SCHEMA " + schema + " GRANT USAGE,SELECT ON SEQUENCES TO " + runtimeRole,
		} {
			if _, err := setup.Exec(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := setup.Exec(ctx, "REVOKE CREATE ON SCHEMA public FROM PUBLIC"); err != nil {
		t.Fatal(err)
	}
	result := OwnedDatabaseConfig{RecoveryEpoch: fixture.Epoch}
	address.User = url.UserPassword("mp_"+owner+"_migration", credentials.Migration)
	result.MigrationDSN = address.String()
	address.User = url.UserPassword("mp_"+owner+"_runtime", credentials.Runtime)
	result.RuntimeDSN = address.String()
	return result
}
