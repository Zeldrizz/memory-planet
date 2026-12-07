// Package servicehttp supplies bounded transport and lifecycle mechanics.
package servicehttp

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/telemetry"
)

func Client(config *tls.Config) *http.Client {
	return ClientWithHeaderTimeout(config, 2*time.Second)
}

// ClientWithHeaderTimeout keeps trace propagation intact for long archive streams.
func ClientWithHeaderTimeout(config *tls.Config, headerTimeout time.Duration) *http.Client {
	if headerTimeout <= 0 {
		panic("positive response header timeout required")
	}
	return &http.Client{
		Transport: telemetry.Transport{Base: &http.Transport{
			Proxy:                 nil,
			TLSClientConfig:       config,
			DialContext:           (&net.Dialer{Timeout: 500 * time.Millisecond}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   16,
			MaxConnsPerHost:       32,
			IdleConnTimeout:       60 * time.Second,
			TLSHandshakeTimeout:   2 * time.Second,
			ResponseHeaderTimeout: headerTimeout,
		}},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// Serve owns graceful shutdown. The caller separates small metadata handlers
// from stream handlers; streams use context deadlines rather than a global
// short WriteTimeout that would break video playback.
func Serve(ctx context.Context, listener net.Listener, handler http.Handler, tlsConfig *tls.Config) error {
	if tlsConfig == nil {
		return errors.New("internal server requires TLS")
	}
	server := &http.Server{
		ErrorLog:          diagnostics.HTTPErrorLog(slog.Default()),
		Handler:           telemetry.Default().HTTP(handler),
		TLSConfig:         tlsConfig,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    32 << 10,
		BaseContext: func(net.Listener) context.Context {
			return context.WithoutCancel(ctx)
		},
	}
	finished := make(chan error, 1)
	go func() { finished <- server.ServeTLS(listener, "", "") }()
	select {
	case err := <-finished:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
		err := <-finished
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func Decode(w http.ResponseWriter, r *http.Request, maxBytes int64, target any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return errors.New("invalid request body")
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("request must contain one JSON value")
	}
	return nil
}

func JSON(w http.ResponseWriter, status int, body any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, err = w.Write(append(data, '\n'))
	return err
}
