package config

import (
	"errors"
	"os"
	"strconv"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/shards"
)

type Config struct {
	ShardCatalogFile                                       string
	ShardOptions                                           shards.Options
	Inspector, Scratch                                     string
	Listen, DSN, Epoch, IdentityURL, MemoriesURL, MediaURL string
	TLS                                                    identitytls.Files
}

func Load() (Config, error) {
	cfg := Config{
		ShardCatalogFile: os.Getenv("MP_SHARD_CATALOG_FILE"),
		ShardOptions:     shards.DefaultOptions(),
		Inspector:        os.Getenv("MP_ARCHIVE_INSPECTOR"),
		Scratch:          os.Getenv("MP_SCRATCH_DIR"),
		Listen:           os.Getenv("MP_LISTEN"),
		DSN:              os.Getenv("MP_DATABASE_URL"),
		Epoch:            os.Getenv("MP_RECOVERY_EPOCH"),
		IdentityURL:      os.Getenv("MP_IDENTITY_URL"),
		MemoriesURL:      os.Getenv("MP_MEMORIES_URL"),
		MediaURL:         os.Getenv("MP_MEDIA_URL"),
		TLS: identitytls.Files{
			Certificate: os.Getenv("MP_TLS_CERT_FILE"),
			Key:         os.Getenv("MP_TLS_KEY_FILE"),
			CA:          os.Getenv("MP_TLS_CA_FILE"),
		},
	}
	if cfg.Listen == "" || cfg.ShardCatalogFile == "" || cfg.DSN != "" || !workflow.ValidID(cfg.Epoch) {
		return cfg, errors.New("archives configuration incomplete")
	}
	if raw := os.Getenv("MP_DATABASE_MAX_CONNS_PER_SHARD"); raw != "" {
		count, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || count < 1 || count > 200 {
			return cfg, errors.New("invalid Archives shard connection limit")
		}
		cfg.ShardOptions.MaxConnsPerShard = int32(count)
	}
	for _, endpoint := range []string{cfg.IdentityURL, cfg.MemoriesURL, cfg.MediaURL} {
		if _, err := identitytls.ParseEndpoint(endpoint); err != nil {
			return cfg, err
		}
	}
	return cfg, nil
}
