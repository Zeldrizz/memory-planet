package config

import (
	"encoding/json"
	"errors"
	"os"
	"strconv"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

type Keys struct {
	Cursor  securetoken.Keyring `json:"cursor"`
	Journal securetoken.Keyring `json:"journal"`
}
type Config struct {
	ShardCatalogFile                                               string
	ShardOptions                                                   shards.Options
	ArchivesURL                                                    string
	DiscoveryURL                                                   string
	MaxFileBytes                                                   int64
	LegacyReferenceLookup                                          bool
	Listen, DSN, Epoch, IdentityURL, JournalURL, MediaURL, NATSURL string
	TLS                                                            identitytls.Files
	Keys                                                           Keys
}

func Load() (Config, error) {
	cfg := Config{
		ShardCatalogFile: os.Getenv("MP_SHARD_CATALOG_FILE"),
		ShardOptions:     shards.DefaultOptions(),
		ArchivesURL:      os.Getenv("MP_ARCHIVES_URL"),
		DiscoveryURL:     os.Getenv("MP_DISCOVERY_URL"),
		MediaURL:         os.Getenv("MP_MEDIA_URL"),
		Listen:           os.Getenv("MP_LISTEN"),
		DSN:              os.Getenv("MP_DATABASE_URL"),
		Epoch:            os.Getenv("MP_RECOVERY_EPOCH"),
		IdentityURL: os.Getenv(
			"MP_IDENTITY_URL",
		),
		JournalURL: os.Getenv("MP_JOURNAL_URL"),
		NATSURL:    os.Getenv("MP_NATS_URL"),
		TLS: identitytls.Files{
			Certificate: os.Getenv("MP_TLS_CERT_FILE"),
			Key:         os.Getenv("MP_TLS_KEY_FILE"),
			CA:          os.Getenv("MP_TLS_CA_FILE"),
		},
	}
	if raw := os.Getenv("MP_LEGACY_REFERENCE_LOOKUP"); raw != "" {
		enabled, err := strconv.ParseBool(raw)
		if err != nil {
			return cfg, errors.New("invalid legacy reference lookup setting")
		}
		cfg.LegacyReferenceLookup = enabled
	}
	cfg.MaxFileBytes = 0
	if raw := os.Getenv("MP_MAX_FILE_BYTES"); raw != "" {
		size, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || size < 0 || size > wire.MaxBytes {
			return cfg, errors.New("invalid maximum file size")
		}
		cfg.MaxFileBytes = size
	}
	epoch, err := uuid.Parse(cfg.Epoch)
	if err != nil || epoch == uuid.Nil || epoch.String() != cfg.Epoch || cfg.Listen == "" || cfg.ShardCatalogFile == "" || cfg.DSN != "" {
		return cfg, errors.New("memories configuration incomplete")
	}
	if raw := os.Getenv("MP_DATABASE_MAX_CONNS_PER_SHARD"); raw != "" {
		count, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || count < 1 || count > 200 {
			return cfg, errors.New("invalid Memories shard connection limit")
		}
		cfg.ShardOptions.MaxConnsPerShard = int32(count)
	}
	for _, endpoint := range []string{cfg.IdentityURL, cfg.JournalURL, cfg.MediaURL, cfg.DiscoveryURL, cfg.ArchivesURL} {
		if _, err := identitytls.ParseEndpoint(endpoint); err != nil {
			return cfg, err
		}
	}
	source, err := os.ReadFile(os.Getenv("MP_KEYS_FILE"))
	if err != nil || json.Unmarshal(source, &cfg.Keys) != nil {
		return cfg, errors.New("memories encryption keys unavailable")
	}
	for _, ring := range []securetoken.Keyring{cfg.Keys.Cursor, cfg.Keys.Journal} {
		if _, err := ring.Key(ring.Current); err != nil {
			return cfg, err
		}
	}
	return cfg, nil
}
