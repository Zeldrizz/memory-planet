//go:build integration

package database_test

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/testkit"
)

func TestRuntimeDatabaseOwnership(t *testing.T) {
	directory := os.Getenv("MP_FIXTURE_DIR")
	if directory == "" {
		t.Skip("MP_FIXTURE_DIR required for isolated database ownership fixture")
	}
	data, err := os.ReadFile(filepath.Join(directory, "bootstrap.json"))
	if err != nil {
		t.Fatal("read fixture metadata")
	}
	var fixture struct {
		Owners map[string]struct {
			Runtime   string `json:"runtime_password"`
			Migration string `json:"migration_password"`
		} `json:"owners"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal("decode fixture metadata")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	source := testkit.Endpoint(t, "DATABASE_URL", "postgres", "postgresql")
	connect := func(owner, kind, password, database string) (*pgx.Conn, error) {
		location := url.URL{
			Scheme:   "postgres",
			Host:     source.Host,
			Path:     "/" + database,
			User:     url.UserPassword("mp_"+owner+"_"+kind, password),
			RawQuery: "sslmode=disable&connect_timeout=2",
		}
		return pgx.Connect(ctx, location.String())
	}
	for owner, credentials := range fixture.Owners {
		t.Run(owner, func(t *testing.T) {
			migration, err := connect(owner, "migration", credentials.Migration, "mp_"+owner)
			if err != nil {
				t.Fatal("own migration connection denied")
			}
			defer migration.Close(ctx)
			if _, err := migration.Exec(
				ctx,
				"SET ROLE "+pgx.Identifier{"mp_" + owner + "_owner"}.Sanitize(),
			); err != nil {
				t.Fatal(err)
			}
			table := pgx.Identifier{
				"app",
				"isolation_" + strings.ReplaceAll(uuid.NewString(), "-", ""),
			}.Sanitize()
			if _, err := migration.Exec(ctx, "CREATE TABLE "+table+" (id int PRIMARY KEY)"); err != nil {
				t.Fatal(err)
			}
			defer migration.Exec(context.Background(), "DROP TABLE "+table)
			runtime, err := connect(owner, "runtime", credentials.Runtime, "mp_"+owner)
			if err != nil {
				t.Fatal("own runtime connection denied")
			}
			defer runtime.Close(ctx)
			// New tables remain private until the owner grants their explicit policy.
			if _, err := runtime.Exec(ctx, "SELECT * FROM "+table); err == nil {
				t.Fatal("unclassified table inherited runtime privileges")
			}
			if _, err := migration.Exec(
				ctx,
				"GRANT SELECT, INSERT ON "+table+" TO "+pgx.Identifier{"mp_" + owner + "_runtime"}.Sanitize(),
			); err != nil {
				t.Fatal(err)
			}
			if _, err := runtime.Exec(ctx, "INSERT INTO "+table+" VALUES (1)"); err != nil {
				t.Fatal(err)
			}
			var count int
			if err := runtime.QueryRow(ctx, "SELECT count(*) FROM "+table).
				Scan(&count); err != nil ||
				count != 1 {
				t.Fatal("own data inaccessible")
			}
			for _, query := range []string{"SET ROLE " + pgx.Identifier{"mp_" + owner + "_owner"}.Sanitize(), "CREATE TABLE app.unauthorized(id int)", "CREATE EXTENSION dblink"} {
				if _, err := runtime.Exec(ctx, query); err == nil {
					t.Fatal("runtime accepted privileged command")
				}
			}
			for foreign := range fixture.Owners {
				if foreign != owner {
					connection, err := connect(owner, "runtime", credentials.Runtime, "mp_"+foreign)
					if err == nil {
						connection.Close(ctx)
						t.Fatalf("cross-owner connection accepted: %s", foreign)
					}
				}
			}
			for _, database := range []string{"postgres", "template1"} {
				connection, err := connect(owner, "runtime", credentials.Runtime, database)
				if err == nil {
					connection.Close(ctx)
					t.Fatalf("administrative database accessible: %s", database)
				}
			}
		})
	}
}
