// Package config validates Discovery's independently supplied configuration.
package config

import (
	"errors"
	"net/url"
	"os"
	"strconv"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/discovery/internal/candidatecache"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/shards"
)

type Config struct {
	ShardCatalogFile, CatalogSHA                                     string
	ShardOptions                                                     shards.Options
	Cache                                                            candidatecache.Config
	Listen, DSN, Epoch, IdentityURL, MemoriesURL                     string
	TLS                                                              identitytls.Files
	MapProvider, MapStyleURL, MapKey, SearchProvider, SearchEndpoint string
	MaxFileBytes                                                     int64
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func Load() (Config, error) {
	c := Config{
		ShardCatalogFile: os.Getenv("MP_SHARD_CATALOG_FILE"),
		CatalogSHA:       os.Getenv("MP_GEONAMES_SHA256"),
		ShardOptions:     shards.DefaultOptions(),
		Listen:           os.Getenv("MP_LISTEN"),
		DSN:              os.Getenv("MP_DATABASE_URL"),
		Epoch:            os.Getenv("MP_RECOVERY_EPOCH"),
		IdentityURL:      os.Getenv("MP_IDENTITY_URL"),
		MemoriesURL:      os.Getenv("MP_MEMORIES_URL"),
		TLS: identitytls.Files{
			Certificate: os.Getenv("MP_TLS_CERT_FILE"),
			Key:         os.Getenv("MP_TLS_KEY_FILE"),
			CA:          os.Getenv("MP_TLS_CA_FILE"),
		},
		MapProvider: env(
			"MP_MAP_PROVIDER",
			"openfreemap",
		),
		MapStyleURL: env("MP_MAP_STYLE_URL", "https://tiles.openfreemap.org/styles/liberty"),
		MapKey: os.Getenv(
			"MP_MAP_KEY",
		),
		SearchProvider: env("MP_SEARCH_PROVIDER", "photon"),
		SearchEndpoint: env("MP_SEARCH_ENDPOINT", "https://photon.komoot.io/api/"),
		MaxFileBytes:   0,
	}
	id, err := uuid.Parse(c.Epoch)
	if err != nil || id == uuid.Nil || id.String() != c.Epoch || c.Listen == "" || (c.DSN == "") == (c.ShardCatalogFile == "") {
		return c, errors.New("discovery configuration incomplete")
	}
	if raw := os.Getenv("MP_DATABASE_MAX_CONNS_PER_SHARD"); raw != "" {
		count, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || count < 1 || count > 200 {
			return c, errors.New("invalid database shard connection limit")
		}
		c.ShardOptions.MaxConnsPerShard = int32(count)
	}
	for _, u := range []string{c.IdentityURL, c.MemoriesURL} {
		if _, err = identitytls.ParseEndpoint(u); err != nil {
			return c, err
		}
	}
	for _, raw := range []string{c.MapStyleURL, c.SearchEndpoint} {
		u, e := url.Parse(raw)
		if e != nil || u.User != nil ||
			(u.Host == "" && (u.Scheme != "" || len(u.Path) < 1 || u.Path[0] != '/')) ||
			(u.Host != "" && u.Scheme != "https" && u.Scheme != "http") {
			return c, errors.New("invalid public map endpoint")
		}
	}
	if raw := os.Getenv("MP_MAX_FILE_BYTES"); raw != "" {
		c.MaxFileBytes, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || c.MaxFileBytes < 0 || c.MaxFileBytes > wire.MaxBytes {
			return c, errors.New("invalid maximum file size")
		}
	}
	c.Cache, err = candidatecache.ParseConfig(os.Getenv("MP_REDIS_MODE"), os.Getenv("MP_REDIS_ADDRESSES"), os.Getenv("MP_REDIS_PASSWORD_FILE"), os.Getenv("MP_REDIS_CACHE_KEY_FILE"))
	if err != nil {
		return c, err
	}
	return c, nil
}
func (c Config) MapConfig() map[string]any {
	return map[string]any{
		"renderer":   "maplibre",
		"provider":   c.MapProvider,
		"style_url":  c.MapStyleURL,
		"api_key":    c.MapKey,
		"projection": "globe",
		"search": map[string]any{
			"provider":       c.SearchProvider,
			"endpoint":       c.SearchEndpoint,
			"on_submit_only": false,
		},
		"attribution":    "© OpenMapTiles · © OpenStreetMap contributors",
		"satellite":      false,
		"max_file_bytes": c.MaxFileBytes,
	}
}
