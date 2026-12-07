package servicehttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
)

// RPC is a bounded metadata client. Streaming content uses Client directly with
// its own idle/deadline policy; no entire video/archive is decoded into memory.
type RPC struct {
	HTTP        *http.Client
	Endpoint    string
	Budget      time.Duration
	MaxResponse int64
}

func (c RPC) Call(ctx context.Context, method, path, authorization string, input, output any) error {
	if c.HTTP == nil {
		return fault.New("dependency_unavailable")
	}
	if _, err := identitytls.ParseEndpoint(c.Endpoint); err != nil {
		return err
	}
	if !strings.HasPrefix(path, "/internal/v1/") || strings.ContainsAny(path, "\r\n") {
		return errors.New("invalid internal endpoint path")
	}
	budget := c.Budget
	if budget <= 0 {
		budget = 2 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	var body io.Reader
	if input != nil {
		encoded, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.Endpoint+path, body)
	if err != nil {
		return fault.New("invalid_request")
	}
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	request.Header.Set("X-Request-ID", correlation.From(ctx))
	response, err := c.HTTP.Do(request)
	if err != nil {
		return fault.Wrap("dependency_unavailable", err)
	}
	defer response.Body.Close()
	max := c.MaxResponse
	if max <= 0 {
		max = 4 << 20
	}
	if response.StatusCode >= 400 {
		max = 64 << 10
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, max+1))
	if err != nil || int64(len(data)) > max {
		return fault.New("dependency_unavailable")
	}
	if response.StatusCode >= 400 {
		var failure struct {
			Code   string            `json:"code"`
			Fields map[string]string `json:"field_errors"`
		}
		if json.Unmarshal(data, &failure) != nil || failure.Code == "" {
			return fault.New("dependency_unavailable")
		}
		if response.StatusCode >= 500 {
			return fault.New("dependency_unavailable")
		}
		return &fault.Error{Code: failure.Code, Fields: failure.Fields}
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fault.New("dependency_unavailable")
	}
	if output == nil {
		if response.StatusCode != http.StatusNoContent {
			return fault.New("dependency_unavailable")
		}
		return nil
	}
	if json.Unmarshal(data, output) != nil {
		return fault.New("dependency_unavailable")
	}
	return nil
}
