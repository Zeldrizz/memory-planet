package config

import (
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"strconv"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/s3store"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

type Keys struct {
	Journal securetoken.Keyring `json:"journal"`
}
type Config struct {
	ShardCatalogFile                             string
	ShardOptions                                 shards.Options
	NATSURL                                      string
	Keys                                         Keys
	JournalURL, ArchivesURL                      string
	Storage                                      s3store.Config
	Listen, DSN, Epoch, IdentityURL, MemoriesURL string
	MaxFileBytes                                 int64
	TLS                                          identitytls.Files
}

func Load() (Config, error) {
	cfg := Config{
		ShardCatalogFile: os.Getenv("MP_SHARD_CATALOG_FILE"),
		ShardOptions:     shards.DefaultOptions(),
		NATSURL:          os.Getenv("MP_NATS_URL"),
		JournalURL:       os.Getenv("MP_JOURNAL_URL"),
		ArchivesURL:      os.Getenv("MP_ARCHIVES_URL"),
		Storage: s3store.Config{
			S3Region:         os.Getenv("MP_S3_REGION"),
			S3Endpoint:       os.Getenv("MP_S3_ENDPOINT"),
			S3PublicEndpoint: os.Getenv("MP_S3_PUBLIC_ENDPOINT"),
			S3Bucket:         os.Getenv("MP_S3_BUCKET"),
			S3AccessKey:      os.Getenv("MP_S3_ACCESS_KEY"),
			S3SecretKey:      os.Getenv("MP_S3_SECRET_KEY"),
		},
		Listen:       os.Getenv("MP_LISTEN"),
		DSN:          os.Getenv("MP_DATABASE_URL"),
		Epoch:        os.Getenv("MP_RECOVERY_EPOCH"),
		IdentityURL:  os.Getenv("MP_IDENTITY_URL"),
		MemoriesURL:  os.Getenv("MP_MEMORIES_URL"),
		MaxFileBytes: 0,
		TLS: identitytls.Files{
			Certificate: os.Getenv("MP_TLS_CERT_FILE"),
			Key:         os.Getenv("MP_TLS_KEY_FILE"),
			CA:          os.Getenv("MP_TLS_CA_FILE"),
		},
	}
	if raw := os.Getenv("MP_MAX_FILE_BYTES"); raw != "" {
		size, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || size < 0 || size > wire.MaxBytes {
			return cfg, errors.New("invalid maximum file size")
		}
		cfg.MaxFileBytes = size
	}
	epoch, err := uuid.Parse(cfg.Epoch)
	if err != nil || epoch == uuid.Nil || epoch.String() != cfg.Epoch || cfg.Listen == "" || cfg.ShardCatalogFile == "" || cfg.DSN != "" {
		return cfg, errors.New("media configuration incomplete")
	}
	if raw := os.Getenv("MP_DATABASE_MAX_CONNS_PER_SHARD"); raw != "" {
		count, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || count < 1 || count > 200 {
			return cfg, errors.New("invalid Media shard connection limit")
		}
		cfg.ShardOptions.MaxConnsPerShard = int32(count)
	}
	for _, endpoint := range []string{cfg.IdentityURL, cfg.MemoriesURL, cfg.JournalURL, cfg.ArchivesURL} {
		if _, err := identitytls.ParseEndpoint(endpoint); err != nil {
			return cfg, err
		}
	}

	for _, endpoint := range []string{cfg.Storage.S3Endpoint, cfg.Storage.S3PublicEndpoint} {
		parsed, err := url.Parse(endpoint)
		if err != nil || parsed.Host == "" || parsed.User != nil ||
			(parsed.Scheme != "http" && parsed.Scheme != "https") {
			return cfg, errors.New("media object storage endpoint invalid")
		}
	}
	if cfg.Storage.S3AccessKey == "" || cfg.Storage.S3SecretKey == "" || cfg.Storage.S3Bucket == "" ||
		cfg.Storage.S3Region == "" {
		return cfg, errors.New("media object storage configuration incomplete")
	}
	raw, err := os.ReadFile(os.Getenv("MP_KEYS_FILE"))
	if err != nil || json.Unmarshal(raw, &cfg.Keys) != nil {
		return cfg, errors.New("media encryption keys unavailable")
	}
	if _, err = cfg.Keys.Journal.Key(cfg.Keys.Journal.Current); err != nil {
		return cfg, err
	}
	return cfg, nil
}
