package database

import (
	"crypto/tls"
	"errors"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

var dedicatedService = regexp.MustCompile(`^[a-z][a-z0-9_]{0,40}$`)

// DedicatedConfig requires verified TLS 1.3 and a service-scoped login. Both
// migration and direct runtime connections require SCRAM channel binding.
func DedicatedConfig(dsn, service, role string) (*pgxpool.Config, error) {
	if !dedicatedService.MatchString(service) || (role != "runtime" && role != "migration") {
		return nil, errors.New("invalid dedicated database service or role")
	}
	configuration, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// A pgx parser error may contain its original DSN, including a password.
		return nil, errors.New("invalid database connection configuration")
	}
	connection := configuration.ConnConfig
	if connection.TLSConfig == nil || connection.TLSConfig.InsecureSkipVerify ||
		connection.TLSConfig.ServerName == "" || len(connection.Fallbacks) > 0 ||
		connection.Host == "" || strings.ContainsAny(connection.Host, "/\\ \t\r\n") ||
		(connection.TLSConfig.MaxVersion != 0 && connection.TLSConfig.MaxVersion < tls.VersionTLS13) {
		return nil, errors.New("database endpoint requires one verified TLS hostname")
	}
	if connection.User != "mp_"+service+"_"+role {
		return nil, errors.New("database endpoint requires its dedicated service login")
	}
	connection.TLSConfig.MinVersion = tls.VersionTLS13
	connection.ChannelBinding = "require"
	connection.RequireAuth = "scram-sha-256"
	return configuration, nil
}
