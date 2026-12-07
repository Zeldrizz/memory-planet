package config

import (
	"encoding/json"
	"errors"
	"net/url"
	"os"

	"github.com/google/uuid"
	"memoryplanet/platform/identitytls"
	security "memoryplanet/platform/securetoken"
)

type Keys struct {
	Journal security.Keyring `json:"journal"`
	CSRF    security.Keyring `json:"csrf"`
	Mail    security.Keyring `json:"mail"`
}
type Config struct {
	Listen, DSN, Epoch, Origin, SigningKey, SigningKeyID string
	TLS                                                  identitytls.Files
	Keys                                                 Keys
}

func Load() (Config, error) {
	result := Config{
		Listen:       os.Getenv("MP_LISTEN"),
		DSN:          os.Getenv("MP_DATABASE_URL"),
		Epoch:        os.Getenv("MP_RECOVERY_EPOCH"),
		Origin:       os.Getenv("MP_PUBLIC_ORIGIN"),
		SigningKey:   os.Getenv("MP_SIGNING_KEY_FILE"),
		SigningKeyID: os.Getenv("MP_SIGNING_KEY_ID"),
		TLS: identitytls.Files{
			Certificate: os.Getenv("MP_TLS_CERT_FILE"),
			Key:         os.Getenv("MP_TLS_KEY_FILE"),
			CA:          os.Getenv("MP_TLS_CA_FILE"),
		},
	}
	epoch, err := uuid.Parse(result.Epoch)
	if err != nil || epoch == uuid.Nil || epoch.String() != result.Epoch || result.Listen == "" ||
		result.DSN == "" {
		return result, errors.New("identity configuration incomplete")
	}
	origin, err := url.Parse(result.Origin)
	if err != nil || origin.Host == "" || (origin.Scheme != "https" && origin.Scheme != "http") ||
		origin.User != nil ||
		origin.RawQuery != "" ||
		origin.Fragment != "" ||
		(origin.Path != "" && origin.Path != "/") {
		return result, errors.New("invalid public origin")
	}
	if origin.Scheme == "http" && origin.Hostname() != "localhost" && origin.Hostname() != "127.0.0.1" {
		return result, errors.New("public origin requires HTTPS")
	}
	source, err := os.ReadFile(os.Getenv("MP_KEYS_FILE"))
	if err != nil || json.Unmarshal(source, &result.Keys) != nil {
		return result, errors.New("identity encryption keys unavailable")
	}
	for _, keyring := range []security.Keyring{result.Keys.CSRF, result.Keys.Mail, result.Keys.Journal} {
		if _, err := keyring.Key(keyring.Current); err != nil {
			return result, err
		}
	}
	return result, nil
}
