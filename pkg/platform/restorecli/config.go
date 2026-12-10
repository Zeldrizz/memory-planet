// Package restorecli supplies an offline, operator-only runner. Each executable
// imports its own repository effects; the runner contains no domain SQL.
package restorecli

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"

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
