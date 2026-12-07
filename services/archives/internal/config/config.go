package config

import (
	"errors"
	"os"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/platform/identitytls"
)

type Config struct {
	Inspector                                              string
	Scratch                                                string
	Listen, DSN, Epoch, IdentityURL, MemoriesURL, MediaURL string
	TLS                                                    identitytls.Files
}

func Load() (Config, error) {
	c := Config{Inspector: os.Getenv("MP_ARCHIVE_INSPECTOR"),
		Scratch: os.Getenv("MP_SCRATCH_DIR"),
		Listen:  os.Getenv("MP_LISTEN"),
		DSN:     os.Getenv("MP_DATABASE_URL"),
		Epoch:   os.Getenv("MP_RECOVERY_EPOCH"),
		IdentityURL: os.Getenv(
			"MP_IDENTITY_URL",
		),
		MemoriesURL: os.Getenv("MP_MEMORIES_URL"),
		MediaURL:    os.Getenv("MP_MEDIA_URL"),
		TLS: identitytls.Files{
			Certificate: os.Getenv("MP_TLS_CERT_FILE"),
			Key:         os.Getenv("MP_TLS_KEY_FILE"),
			CA:          os.Getenv("MP_TLS_CA_FILE"),
		},
	}
	if c.Listen == "" || c.DSN == "" || !workflow.ValidID(c.Epoch) {
		return c, errors.New("archives configuration incomplete")
	}
	for _, endpoint := range []string{c.IdentityURL, c.MemoriesURL, c.MediaURL} {
		if _, err := identitytls.ParseEndpoint(endpoint); err != nil {
			return c, err
		}
	}
	return c, nil
}
