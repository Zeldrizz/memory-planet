// Package publicapi uses the same cookie/CSRF API as a browser. It never mints
// delegations, reads owner databases or bypasses authorization for a probe.
package publicapi

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

type Credentials struct {
	Email    string `json:"email"`
	Password string `json:"password"`
	UserID   string `json:"user_id"`
}

type Options struct {
	Origin        string
	ObjectOrigins []string
	Roots         *x509.CertPool
	Credentials   Credentials
}

type Client struct {
	origin      *url.URL
	objects     map[string]bool
	http        *http.Client
	objectHTTP  *http.Client
	credentials Credentials
	auth        sync.Mutex
	mu          sync.RWMutex
	session     Session
}

// New accepts HTTPS targets, plus loopback HTTP for the native development
// fixture. Redirects are returned as responses, never followed with cookies or
// a signed upload. The object client has no cookie jar at all.
func New(options Options) (*Client, error) {
	origin, err := parseOrigin(options.Origin)
	if err != nil || !validID(options.Credentials.UserID) || options.Credentials.Email == "" ||
		options.Credentials.Password == "" {
		return nil, &Error{Kind: InvalidConfiguration}
	}
	objects := make(map[string]bool, len(options.ObjectOrigins))
	for _, input := range options.ObjectOrigins {
		target, err := parseOrigin(input)
		if err != nil {
			return nil, &Error{Kind: InvalidConfiguration}
		}
		objects[target.String()] = true
	}
	jar, _ := cookiejar.New(nil)
	transport := &http.Transport{
		Proxy:                  http.ProxyFromEnvironment,
		DialContext:            (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: options.Roots},
		TLSHandshakeTimeout:    2 * time.Second,
		ResponseHeaderTimeout:  5 * time.Second,
		MaxResponseHeaderBytes: 64 << 10,
		MaxIdleConns:           12,
		MaxIdleConnsPerHost:    6,
		IdleConnTimeout:        30 * time.Second,
	}
	redirect := func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{origin: origin, objects: objects, credentials: options.Credentials,
		http:       &http.Client{Transport: transport, Jar: jar, CheckRedirect: redirect},
		objectHTTP: &http.Client{Transport: transport.Clone(), CheckRedirect: redirect}}, nil
}

func (c *Client) Close() {
	c.mu.RLock()
	client := c.http
	c.mu.RUnlock()
	client.CloseIdleConnections()
	c.objectHTTP.CloseIdleConnections()
}

func (c *Client) Origin() string { return c.origin.String() }
func (c *Client) UserID() string { return c.credentials.UserID }

func parseOrigin(input string) (*url.URL, error) {
	u, err := url.Parse(input)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Path != "" && u.Path != "/") || u.RawPath != "" || u.Opaque != "" {
		return nil, &Error{Kind: InvalidConfiguration}
	}
	if u.Scheme != "https" {
		address, err := netip.ParseAddr(u.Hostname())
		if u.Scheme != "http" || (!strings.EqualFold(u.Hostname(), "localhost") &&
			(err != nil || !address.IsLoopback())) {
			return nil, &Error{Kind: InvalidConfiguration}
		}
	}
	u.Path = ""
	return u, nil
}

func validID(input string) bool {
	id, err := uuid.Parse(input)
	return err == nil && id != uuid.Nil && id.String() == input
}
