package shards

import (
	"crypto/tls"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

func connectionConfiguration(dsn, service, role string) (*pgxpool.Config, error) {
	configuration, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// A pgx parser error may contain its original DSN, including a password.
		return nil, errors.New("invalid database shard connection configuration")
	}
	connection := configuration.ConnConfig
	if connection.TLSConfig == nil || connection.TLSConfig.InsecureSkipVerify ||
		connection.TLSConfig.ServerName == "" || len(connection.Fallbacks) > 0 ||
		connection.Host == "" || strings.ContainsAny(connection.Host, "/\\ \t\r\n") ||
		(connection.TLSConfig.MaxVersion != 0 && connection.TLSConfig.MaxVersion < tls.VersionTLS13) {
		return nil, errors.New("database shard endpoint requires one verified TLS hostname")
	}
	if connection.User != "mp_"+service+"_"+role {
		return nil, errors.New("database shards require their dedicated login")
	}
	connection.TLSConfig.MinVersion = tls.VersionTLS13
	connection.ChannelBinding = "require"
	return configuration, nil
}
