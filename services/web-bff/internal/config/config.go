// Package config validates the public facade configuration. No domain credentials belong here.
package config

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"

	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
)

type Config struct {
	Listen, PublicOrigin, CookieName, WebDir string
	SecureCookies                            bool
	AllowOwnerlessOperationLookup            bool
	TLS                                      identitytls.Files
	Endpoints                                map[string]string
	TrustedProxies                           []netip.Prefix
	ConnectOrigins                           []string
	Cursor                                   securetoken.Keyring
	SLIDemo                                  SLIDemo
}

func Load() (Config, error) {
	c := Config{
		Listen:        os.Getenv("MP_LISTEN"),
		PublicOrigin:  os.Getenv("MP_PUBLIC_ORIGIN"),
		CookieName:    os.Getenv("MP_COOKIE_NAME"),
		WebDir:        os.Getenv("MP_WEB_DIR"),
		SecureCookies: os.Getenv("MP_SECURE_COOKIES") == "true",
		TLS: identitytls.Files{
			Certificate: os.Getenv("MP_TLS_CERT_FILE"),
			Key:         os.Getenv("MP_TLS_KEY_FILE"),
			CA:          os.Getenv("MP_TLS_CA_FILE"),
		},
		Endpoints: map[string]string{},
	}
	if c.Listen == "" || c.CookieName == "" || c.WebDir == "" {
		return c, errors.New("incomplete web-bff configuration")
	}
	cookie := (&http.Cookie{Name: c.CookieName, Value: "validation"}).Valid() == nil
	if !cookie {
		return c, errors.New("invalid session cookie name")
	}
	origin, err := url.Parse(c.PublicOrigin)
	if err != nil || origin.Host == "" || origin.User != nil || origin.Path != "" || origin.RawQuery != "" ||
		origin.Fragment != "" ||
		(origin.Scheme != "https" && origin.Scheme != "http") {
		return c, errors.New("invalid public origin")
	}
	if origin.Scheme == "http" {
		address, parseErr := netip.ParseAddr(origin.Hostname())
		if origin.Hostname() != "localhost" && (parseErr != nil || !address.IsLoopback()) {
			return c, errors.New("cleartext public origin must be loopback")
		}
	}
	if origin.Scheme == "https" && !c.SecureCookies {
		return c, errors.New("HTTPS requires secure cookies")
	}
	switch os.Getenv("MP_ALLOW_OWNERLESS_OPERATION_LOOKUP") {
	case "", "false":
	case "true":
		c.AllowOwnerlessOperationLookup = true
	default:
		return c, errors.New("invalid ownerless operation lookup setting")
	}
	c.SLIDemo, err = loadSLIDemo(origin)
	if err != nil {
		return c, err
	}
	for _, name := range []string{"identity", "memories", "media", "discovery", "archives"} {
		endpoint := strings.TrimSuffix(os.Getenv("MP_"+strings.ToUpper(name)+"_URL"), "/")
		if _, err = identitytls.ParseEndpoint(endpoint); err != nil {
			return c, err
		}
		c.Endpoints[name] = endpoint
	}
	for _, value := range strings.Fields(os.Getenv("MP_TRUSTED_PROXIES")) {
		prefix, err := netip.ParsePrefix(value)
		if err != nil {
			return c, errors.New("invalid trusted proxy")
		}
		c.TrustedProxies = append(c.TrustedProxies, prefix)
	}
	for _, value := range strings.Fields(os.Getenv("MP_CONNECT_ORIGINS")) {
		u, err := url.Parse(value)
		if err != nil || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" ||
			u.Fragment != "" ||
			(u.Scheme != "http" && u.Scheme != "https") ||
			strings.ContainsAny(value, ";\r\n\t '\"") {
			return c, errors.New("invalid CSP connect origin")
		}
		c.ConnectOrigins = append(c.ConnectOrigins, value)
	}
	data, err := os.ReadFile(os.Getenv("MP_CURSOR_KEYS_FILE"))
	if err != nil {
		return c, errors.New("read cursor keyring")
	}
	if json.Unmarshal(data, &c.Cursor) != nil {
		return c, errors.New("invalid cursor keyring")
	}
	if _, err = c.Cursor.Key(c.Cursor.Current); err != nil {
		return c, err
	}
	return c, nil
}
