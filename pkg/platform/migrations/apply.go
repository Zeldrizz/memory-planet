// Package migrations applies immutable, transactional migrations using a
// dedicated migration login. Application startup never invokes this package.
package migrations

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/database"
)

type Migration struct{ Name, SQL string }

var serviceName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,40}$`)
var fileName = regexp.MustCompile(`^[0-9]{6}_[a-z0-9_]+\.sql$`)

func Apply(ctx context.Context, dsn, service string, steps []Migration, policies ...RuntimePolicy) error {
	if len(policies) > 1 {
		return errors.New("one runtime policy required")
	}
	if !serviceName.MatchString(service) {
		return errors.New("invalid migration owner")
	}
	steps = append([]Migration(nil), steps...)
	sort.Slice(steps, func(i, j int) bool { return steps[i].Name < steps[j].Name })
	for i, step := range steps {
		if !fileName.MatchString(step.Name) || step.SQL == "" || (i > 0 && steps[i-1].Name >= step.Name) {
			return errors.New("invalid migration sequence")
		}
	}
	connection, err := database.OpenMigration(ctx, dsn, service)
	if err != nil {
		return errors.New("migration connection unavailable")
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = connection.Close(cleanup)
	}()
	var login string
	if err := connection.QueryRow(ctx, `SELECT session_user`).
		Scan(&login); err != nil ||
		login != "mp_"+service+"_migration" {
		return errors.New("dedicated migration login required")
	}
	if _, err := connection.Exec(
		ctx,
		"SET ROLE "+pgx.Identifier{"mp_" + service + "_owner"}.Sanitize(),
	); err != nil {
		return errors.New("migration owner role unavailable")
	}
	if _, err := connection.Exec(
		ctx,
		`SELECT pg_advisory_lock(hashtextextended($1,0))`,
		"migration/"+service,
	); err != nil {
		return err
	}
	if len(policies) == 1 {
		if err := policies[0].lockDefaults(ctx, connection, service); err != nil {
			return err
		}
	}
	if _, err := connection.Exec(
		ctx,
		`CREATE TABLE IF NOT EXISTS runtime.schema_migrations(name text PRIMARY KEY,sha256 text NOT NULL,applied_at timestamptz NOT NULL DEFAULT now())`,
	); err != nil {
		return err
	}
	for _, step := range steps {
		digest := sha256.Sum256([]byte(step.SQL))
		expected := hex.EncodeToString(digest[:])
		var actual string
		err := connection.QueryRow(ctx, `SELECT sha256 FROM runtime.schema_migrations WHERE name=$1`, step.Name).
			Scan(&actual)
		if err == nil {
			if actual != expected {
				return fmt.Errorf("applied migration changed: %s", step.Name)
			}
			continue
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		tx, err := connection.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, step.SQL); err == nil {
			var installed bool
			err = tx.QueryRow(ctx, `SELECT to_regprocedure('runtime.install_recovery_guards()') IS NOT NULL`).
				Scan(&installed)
			if err == nil && installed {
				_, err = tx.Exec(ctx, `SELECT runtime.install_recovery_guards()`)
			}
		}
		if err == nil {
			_, err = tx.Exec(
				ctx,
				`INSERT INTO runtime.schema_migrations(name,sha256) VALUES($1,$2)`,
				step.Name,
				expected,
			)
		}
		if err != nil {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			_ = tx.Rollback(cleanup)
			cancel()
			return fmt.Errorf("migration %s failed: %w", step.Name, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	if len(policies) == 1 {
		return policies[0].reconcile(ctx, connection, service)
	}
	return nil
}
