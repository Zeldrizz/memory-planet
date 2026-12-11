package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"memoryplanet/platform/securetoken"
)

func environment(t *testing.T) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "cursor.json")
	data, _ := json.Marshal(
		securetoken.Keyring{Current: "test", Keys: map[string][]byte{"test": make([]byte, 32)}},
	)
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	for key, value := range map[string]string{"MP_LISTEN": "127.0.0.1:8080", "MP_PUBLIC_ORIGIN": "http://localhost:28088", "MP_COOKIE_NAME": "mp_test", "MP_WEB_DIR": t.TempDir(), "MP_CURSOR_KEYS_FILE": file, "MP_SECURE_COOKIES": "false", "MP_TRUSTED_PROXIES": "", "MP_CONNECT_ORIGINS": "https://tiles.example.test"} {
		t.Setenv(key, value)
	}
	for _, owner := range []string{"IDENTITY", "MEMORIES", "MEDIA", "DISCOVERY", "ARCHIVES"} {
		t.Setenv("MP_"+owner+"_URL", "https://owner.test:8443")
	}
}
func TestConfigurationRejectsPublicCleartextAndCSPInjection(t *testing.T) {
	environment(t)
	if _, err := Load(); err != nil {
		t.Fatal(err)
	}
	for _, origin := range []string{"http://public.example", "https://site.test;script-src", "https://user:secret@site.test", "http://localhost/path"} {
		t.Run(origin, func(t *testing.T) {
			t.Setenv("MP_PUBLIC_ORIGIN", origin)
			if _, err := Load(); err == nil {
				t.Fatal("unsafe origin allowed")
			}
		})
	}
	t.Setenv("MP_CONNECT_ORIGINS", "https://tiles.example.test;default-src")
	if _, err := Load(); err == nil {
		t.Fatal("CSP injection allowed")
	}
}
func TestSecureOriginAndScopedEndpoints(t *testing.T) {
	environment(t)
	t.Setenv("MP_PUBLIC_ORIGIN", "https://planet.example")
	if _, err := Load(); err == nil {
		t.Fatal("insecure session on HTTPS")
	}
	t.Setenv("MP_SECURE_COOKIES", "true")
	t.Setenv("MP_COOKIE_NAME", "__Host-mp_session")
	if _, err := Load(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MP_MEMORIES_URL", "http://owner.test:8443")
	if _, err := Load(); err == nil {
		t.Fatal("cleartext owner")
	}
}

func TestOwnerlessLookupIsOptIn(t *testing.T) {
	environment(t)
	for _, tc := range []struct {
		setting string
		enabled bool
	}{
		{setting: ""},
		{setting: "false"},
		{setting: "true", enabled: true},
	} {
		t.Setenv("MP_ALLOW_OWNERLESS_OPERATION_LOOKUP", tc.setting)
		c, err := Load()
		if err != nil || c.AllowOwnerlessOperationLookup != tc.enabled {
			t.Fatalf("unexpected ownerless lookup setting %q: %v", tc.setting, err)
		}
	}
	t.Setenv("MP_ALLOW_OWNERLESS_OPERATION_LOOKUP", "enabled")
	if _, err := Load(); err == nil {
		t.Fatal("invalid migration flag accepted")
	}
}
