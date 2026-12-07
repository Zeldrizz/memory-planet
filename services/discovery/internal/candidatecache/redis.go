package candidatecache

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"memoryplanet/platform/identitytls"
)

type Config struct {
	Mode                  string
	Addresses             []string
	PasswordFile, KeyFile string
}

func ParseConfig(mode, addresses, password, key string) (Config, error) {
	c := Config{Mode: mode, PasswordFile: password, KeyFile: key}
	if mode == "off" || (mode == "" && addresses == "") {
		c.Mode = "off"
		return c, nil
	}
	if mode != "single" && mode != "cluster" {
		return c, errors.New("Redis mode must be off, single or cluster")
	}
	if addresses == "" || password == "" || key == "" {
		return c, errors.New("Redis addresses and credential files required")
	}
	seen := map[string]bool{}
	for _, address := range strings.Split(addresses, ",") {
		host, port, err := net.SplitHostPort(address)
		n, parse := strconv.Atoi(port)
		if err != nil || parse != nil || n < 1 || n > 65535 || host == "" || strings.ContainsAny(host, " /@?#\r\n\t") || seen[address] {
			return c, errors.New("invalid or duplicate Redis address")
		}
		seen[address] = true
		c.Addresses = append(c.Addresses, address)
	}
	if len(c.Addresses) > 128 || (mode == "single" && len(c.Addresses) != 1) {
		return c, errors.New("invalid Redis endpoint count")
	}
	return c, nil
}

type Redis struct{ client redis.UniversalClient }

func Open(c Config, files identitytls.Files) (*Redis, []byte, error) {
	if c.Mode == "off" {
		return nil, nil, errors.New("Redis is disabled")
	}
	checked, err := ParseConfig(c.Mode, strings.Join(c.Addresses, ","), c.PasswordFile, c.KeyFile)
	if err != nil {
		return nil, nil, err
	}
	password, err := os.ReadFile(checked.PasswordFile)
	if err != nil {
		return nil, nil, errors.New("read Redis credentials")
	}
	text := strings.TrimSpace(string(password))
	if len(text) < 32 || len(text) > 256 || strings.ContainsAny(text, "\x00\r\n") {
		return nil, nil, errors.New("invalid Redis credentials")
	}
	encoded, err := os.ReadFile(checked.KeyFile)
	if err != nil {
		return nil, nil, errors.New("read Redis cache signing key")
	}
	key, err := hex.DecodeString(strings.TrimSpace(string(encoded)))
	if err != nil || len(key) != 32 {
		return nil, nil, errors.New("invalid Redis cache signing key")
	}
	tls, err := identitytls.Client(files, "redis")
	if err != nil {
		return nil, nil, err
	}
	// These limits are per node. No command, dial or MOVED retry consumes the
	// optional cache budget; failed topology discovery falls back to SQL.
	options := &redis.UniversalOptions{
		Addrs:                 checked.Addresses,
		Username:              "discovery",
		Password:              text,
		Protocol:              2,
		TLSConfig:             tls,
		MaxRetries:            -1,
		DialerRetries:         1,
		MaxRedirects:          -1,
		DialTimeout:           cacheTimeout,
		ReadTimeout:           cacheTimeout,
		WriteTimeout:          cacheTimeout,
		PoolTimeout:           cacheTimeout,
		PoolSize:              8,
		MaxActiveConns:        16,
		MinIdleConns:          0,
		ConnMaxIdleTime:       time.Minute,
		ConnMaxLifetime:       10 * time.Minute,
		ContextTimeoutEnabled: true,
		DisableIdentity:       true,
	}
	// Cluster mode is explicit even when the seed list contains one address.
	var client redis.UniversalClient
	if checked.Mode == "cluster" {
		client = redis.NewClusterClient(options.Cluster())
	} else {
		client = redis.NewClient(options.Simple())
	}
	return &Redis{client: client}, key, nil
}
func (r *Redis) Close() error { return r.client.Close() }
func (r *Redis) Read(ctx context.Context, key string) ([]byte, error) {
	raw, err := r.client.GetRange(ctx, key, 0, maxValueBytes).Bytes()
	r.refreshTopology(err)
	return raw, err
}
func (r *Redis) Write(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	err := r.client.Set(ctx, key, value, ttl).Err()
	r.refreshTopology(err)
	return err
}

// A disabled command retry must not leave the slot map pointing at a dead
// primary. The SDK coalesces this asynchronous refresh; the failed command
// still returns immediately and follows the ordinary source fallback.
func (r *Redis) refreshTopology(err error) {
	cluster, ok := r.client.(*redis.ClusterClient)
	if ok && topologyMayHaveChanged(err) {
		cluster.ReloadState(context.Background())
	}
}

func topologyMayHaveChanged(err error) bool {
	if err == nil || errors.Is(err, redis.Nil) || errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, redis.ErrClusterTopologyUnhealthy) {
		return true
	}
	var network net.Error
	if errors.As(err, &network) {
		return true
	}
	for _, prefix := range []string{"MOVED ", "ASK ", "CLUSTERDOWN ", "READONLY ", "MASTERDOWN "} {
		if redis.HasErrorPrefix(err, prefix) {
			return true
		}
	}
	return false
}
