package testkit

import (
	"net/url"
	"os"
	"testing"
)

// Endpoint confines integration fixtures to an explicit loopback address. A
// missing variable cannot silently redirect tests to a running application.
func Endpoint(t *testing.T, name string, schemes ...string) *url.URL {
	t.Helper()
	endpoint, err := url.Parse(os.Getenv(name))
	if err != nil || endpoint == nil {
		t.Fatalf("%s must contain a valid fixture URL", name)
	}
	validScheme := false
	for _, scheme := range schemes {
		validScheme = validScheme || endpoint.Scheme == scheme
	}
	host := endpoint.Hostname()
	if !validScheme || (host != "127.0.0.1" && host != "localhost" && host != "::1") {
		t.Fatalf("%s must refer to an explicitly selected loopback fixture", name)
	}
	return endpoint
}
