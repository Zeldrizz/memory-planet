// Package identitytls authenticates service identities with verified mTLS URI SANs.
package identitytls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
)

const TrustDomain = "memoryplanet.local"

var workloadName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)

type Files struct {
	Certificate string
	Key         string
	CA          string
}

func URI(workload string) string {
	return "spiffe://" + TrustDomain + "/service/" + workload
}

// Identity reads only the verified leaf; unverified headers or certificates are
// never accepted as workload identity. Multiple URI identities are ambiguous.
func Identity(state *tls.ConnectionState) (string, error) {
	if state == nil || len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return "", errors.New("verified peer certificate required")
	}
	leaf := state.VerifiedChains[0][0]
	if len(leaf.URIs) != 1 {
		return "", errors.New("one workload URI required")
	}
	u := leaf.URIs[0]
	if u.Scheme != "spiffe" || u.Host != TrustDomain || u.User != nil ||
		u.RawQuery != "" || u.Fragment != "" || u.RawPath != "" {
		return "", errors.New("invalid workload URI")
	}
	const prefix = "/service/"
	if len(u.Path) <= len(prefix) || u.Path[:len(prefix)] != prefix {
		return "", errors.New("invalid workload path")
	}
	name := u.Path[len(prefix):]
	if !workloadName.MatchString(name) {
		return "", errors.New("invalid workload name")
	}
	return name, nil
}

func load(files Files) (tls.Certificate, *x509.CertPool, error) {
	cert, err := tls.LoadX509KeyPair(files.Certificate, files.Key)
	if err != nil {
		return tls.Certificate{}, nil, errors.New("load workload certificate and key")
	}
	data, err := os.ReadFile(files.CA)
	if err != nil {
		return tls.Certificate{}, nil, errors.New("read workload trust bundle")
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return tls.Certificate{}, nil, errors.New("invalid workload trust bundle")
	}
	return cert, pool, nil
}

func Server(files Files) (*tls.Config, error) {
	cert, pool, err := load(files)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		VerifyConnection: func(state tls.ConnectionState) error {
			_, err := Identity(&state)
			return err
		},
	}, nil
}

func Client(files Files, expectedWorkload string) (*tls.Config, error) {
	if !workloadName.MatchString(expectedWorkload) {
		return nil, errors.New("invalid expected workload")
	}
	cert, pool, err := load(files)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
		VerifyConnection: func(state tls.ConnectionState) error {
			peer, err := Identity(&state)
			if err != nil {
				return err
			}
			if peer != expectedWorkload {
				return errors.New("unexpected server workload")
			}
			return nil
		},
	}, nil
}

// Permit adds per-route authorization on top of transport authentication.
func Permit(next http.Handler, workloads ...string) http.Handler {
	allowed := make(map[string]bool, len(workloads))
	for _, name := range workloads {
		allowed[name] = true
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, err := Identity(r.TLS)
		if err != nil || !allowed[peer] {
			http.Error(w, "workload not permitted", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func ParseEndpoint(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, fmt.Errorf("internal endpoint must be an HTTPS origin")
	}
	return u, nil
}
