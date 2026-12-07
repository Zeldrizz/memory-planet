package config

import (
	"testing"
	"time"
)

func TestSLIDemoDefaultsAndLocalOrigins(t *testing.T) {
	environment(t)
	clearSLIDemo(t)
	config, err := Load()
	if err != nil || config.SLIDemo != (SLIDemo{}) {
		t.Fatalf("default configuration changed: %v, %v", config.SLIDemo, err)
	}

	for _, origin := range []string{"http://localhost:28088", "http://127.0.0.1:8080", "http://[::1]:8080"} {
		t.Run(origin, func(t *testing.T) {
			t.Setenv("MP_PUBLIC_ORIGIN", origin)
			t.Setenv("MP_SLI_DEMO_ENABLED", "true")
			t.Setenv("MP_SLI_DEMO_FAILURE_EVERY", "2")
			t.Setenv("MP_SLI_DEMO_DELAY", "1s")
			config, err := Load()
			if err != nil || config.SLIDemo != (SLIDemo{Enabled: true, FailureEvery: 2, Delay: time.Second}) {
				t.Fatalf("local demo rejected: %v, %v", config.SLIDemo, err)
			}
		})
	}
}

func clearSLIDemo(t *testing.T) {
	t.Helper()
	for _, name := range []string{"MP_SLI_DEMO_ENABLED", "MP_SLI_DEMO_FAILURE_EVERY", "MP_SLI_DEMO_DELAY"} {
		t.Setenv(name, "")
	}
}

func TestSLIDemoRejectsUnsafeOrInvalidConfiguration(t *testing.T) {
	tests := []struct {
		name   string
		values map[string]string
	}{
		{"public_https", map[string]string{"MP_PUBLIC_ORIGIN": "https://planet.example", "MP_SECURE_COOKIES": "true", "MP_SLI_DEMO_ENABLED": "true"}},
		{"local_https", map[string]string{"MP_PUBLIC_ORIGIN": "https://localhost", "MP_SECURE_COOKIES": "true", "MP_SLI_DEMO_ENABLED": "true"}},
		{"bad_enabled", map[string]string{"MP_SLI_DEMO_ENABLED": "yes"}},
		{"negative_period", map[string]string{"MP_SLI_DEMO_ENABLED": "true", "MP_SLI_DEMO_FAILURE_EVERY": "-1"}},
		{"overflow_period", map[string]string{"MP_SLI_DEMO_ENABLED": "true", "MP_SLI_DEMO_FAILURE_EVERY": "18446744073709551616"}},
		{"invalid_delay", map[string]string{"MP_SLI_DEMO_ENABLED": "true", "MP_SLI_DEMO_DELAY": "slow"}},
		{"negative_delay", map[string]string{"MP_SLI_DEMO_ENABLED": "true", "MP_SLI_DEMO_DELAY": "-1s"}},
		{"unbounded_delay", map[string]string{"MP_SLI_DEMO_ENABLED": "true", "MP_SLI_DEMO_DELAY": "5.001s"}},
		{"disabled_failure", map[string]string{"MP_SLI_DEMO_FAILURE_EVERY": "2"}},
		{"disabled_delay", map[string]string{"MP_SLI_DEMO_DELAY": "1s"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			environment(t)
			clearSLIDemo(t)
			for name, value := range test.values {
				t.Setenv(name, value)
			}
			if _, err := Load(); err == nil {
				t.Fatal("invalid SLI demo configuration accepted")
			}
		})
	}
}
