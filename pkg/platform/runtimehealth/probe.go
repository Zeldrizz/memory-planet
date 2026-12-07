package runtimehealth

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"
)

// Probe uses loopback only. It requires neither a shell nor curl in scratch
// images and never loads application credentials into a second process.
func Probe(ctx context.Context, address, kind string) error {
	if kind != "live" && kind != "ready" {
		return errors.New("invalid probe kind")
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return errors.New("invalid diagnostics address")
	}
	if host == "::1" {
		host = "[::1]"
	} else {
		host = "127.0.0.1"
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(
		ctx,
		http.MethodGet,
		"http://"+host+":"+port+"/health/"+kind,
		nil,
	)
	if err != nil {
		return err
	}
	transport := &http.Transport{Proxy: nil}
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	response, err := client.Do(request)
	if err != nil {
		return errors.New("runtime probe unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		return errors.New("runtime probe not ready")
	}
	return nil
}
