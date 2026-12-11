// Package restorecli supplies an offline, operator-only runner. Each executable
// imports its own repository effects; the runner contains no domain SQL.
package restorecli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/database"

	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/securetoken"
)

type Config struct {
	Target      recovery.RestoreTarget          `json:"target"`
	DSN         string                          `json:"database_url"`
	JournalURL  string                          `json:"journal_url"`
	TLS         identitytls.Files               `json:"tls"`
	ProducerTLS *identitytls.Files              `json:"producer_tls,omitempty"`
	Keys        map[string]securetoken.Keyring  `json:"journal_keys"`
	Activation  *recoveryset.ActivationEvidence `json:"activation_evidence,omitempty"`
}

func load(path, owner string) (Config, error) {
	var c Config
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return c, errors.New("private restore configuration required")
	}
	f, err := os.Open(path)
	if err != nil {
		return c, errors.New("restore configuration unavailable")
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil || len(raw) > 1<<20 {
		return c, errors.New("invalid restore configuration size")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&c); err != nil {
		return c, errors.New("invalid restore configuration")
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return c, errors.New("trailing restore configuration")
	}
	if !c.Target.Valid() || c.Target.Owner != owner {
		return c, recovery.ErrFence
	}
	address, err := url.Parse(c.DSN)
	if err != nil || (address.Scheme != "postgres" && address.Scheme != "postgresql") || address.User == nil ||
		address.User.Username() != "mp_"+owner+"_migration" ||
		address.Path != "/"+c.Target.TargetDatabase {
		return c, errors.New("restore owner connection mismatch")
	}
	connection, err := database.DedicatedConfig(c.DSN, owner, "migration")
	if err != nil || connection.ConnConfig.Database != c.Target.TargetDatabase {
		return c, errors.New("restore requires a verified TLS connection to the target database")
	}
	if _, err = identitytls.ParseEndpoint(c.JournalURL); err != nil {
		return c, err
	}
	if len(c.Keys) == 0 {
		return c, errors.New("restore journal keys missing")
	}
	for producer, keys := range c.Keys {
		switch producer {
		case "", "identity", "memories", "media", "archives":
		default:
			return c, errors.New("unknown journal producer")
		}
		if len(keys.Keys) == 0 {
			return c, errors.New("journal keyring empty")
		}
		for id, key := range keys.Keys {
			if id == "" || len(key) != 32 {
				return c, errors.New("invalid journal key")
			}
		}
	}
	return c, nil
}

// openDatabase applies the same authentication and primary ownership checks
// as schema migration. Long restore scans remain bounded by the step deadline.
func (c Config) openDatabase(ctx context.Context) (*pgx.Conn, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return nil, errors.New("restore database deadline required")
	}
	conn, err := database.OpenMigration(ctx, c.DSN, c.Target.Owner)
	if err != nil {
		return nil, err
	}
	role := pgx.Identifier{"mp_" + c.Target.Owner + "_owner"}.Sanitize()
	_, err = conn.Exec(ctx, "SET ROLE "+role)
	if err == nil {
		timeout := strconv.FormatInt(max(1, time.Until(deadline).Milliseconds()), 10)
		_, err = conn.Exec(ctx, "SELECT set_config('statement_timeout',$1,false)", timeout)
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = conn.Close(cleanup)
		return nil, errors.New("restore database session could not be initialized")
	}
	return conn, nil
}
