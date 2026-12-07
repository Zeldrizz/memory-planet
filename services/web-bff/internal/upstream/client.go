// Package upstream is the facade's bounded network transport, without owner data access.
package upstream

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
)

type Client struct {
	HTTP     *http.Client
	Endpoint string
}
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

// Open builds a new request from an allowlist; browser authorization, forwarding,
// workload identity and hop-by-hop headers never reach the internal network.
func (c Client) Open(
	ctx context.Context,
	method, path, authorization string,
	body []byte,
	headers http.Header,
) (*http.Response, error) {
	if c.HTTP == nil || !strings.HasPrefix(path, "/internal/v1/") || strings.ContainsAny(path, "\r\n") {
		return nil, fault.New("dependency_unavailable")
	}
	request, err := http.NewRequestWithContext(ctx, method, c.Endpoint+path, bytes.NewReader(body))
	if err != nil {
		return nil, fault.New("invalid_request")
	}
	for _, name := range []string{"Content-Type", "If-Match", "Idempotency-Key", "Range", "If-Range", "If-None-Match", "If-Modified-Since"} {
		if value := headers.Get(name); value != "" {
			request.Header.Set(name, value)
		}
	}
	request.Header.Set("Authorization", authorization)
	request.Header.Set("X-Request-ID", correlation.From(ctx))
	// X-Client-IP is supplied exclusively by the public facade after proxy validation.
	if ip := headers.Get("X-Client-IP"); ip != "" {
		request.Header.Set("X-Client-IP", ip)
	}
	response, err := c.HTTP.Do(request)
	if err != nil {
		return nil, fault.Wrap("dependency_unavailable", err)
	}
	return response, nil
}

func (c Client) Request(
	ctx context.Context,
	method, path, authorization string,
	body []byte,
	headers http.Header,
) (Response, error) {
	out := Response{}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	response, err := c.Open(ctx, method, path, authorization, body, headers)
	if err != nil {
		return out, err
	}
	defer response.Body.Close()
	limit := int64(8 << 20)
	if response.StatusCode >= 400 {
		limit = 64 << 10
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil || int64(len(data)) > limit {
		return out, fault.New("dependency_unavailable")
	}
	if response.StatusCode >= 400 {
		return out, Failure(response.StatusCode, data)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return out, fault.New("dependency_unavailable")
	}
	return Response{Status: response.StatusCode, Header: response.Header, Body: data}, nil
}

func (c Client) JSON(ctx context.Context, method, path, authorization string, input, output any) error {
	var data []byte
	var err error
	if input != nil {
		data, err = json.Marshal(input)
		if err != nil {
			return err
		}
	}
	out, err := c.Request(
		ctx,
		method,
		path,
		authorization,
		data,
		http.Header{"Content-Type": []string{"application/json"}},
	)
	if err != nil {
		return err
	}
	if output == nil {
		if out.Status != 204 {
			return fault.New("dependency_unavailable")
		}
		return nil
	}
	if json.Unmarshal(out.Body, output) != nil {
		return fault.New("dependency_unavailable")
	}
	return nil
}

func Failure(status int, data []byte) error {
	var in struct {
		Code   string            `json:"code"`
		Fields map[string]string `json:"field_errors"`
	}
	if json.Unmarshal(data, &in) != nil || in.Code == "" {
		return fault.New("dependency_unavailable")
	}
	if status >= 500 {
		return fault.New("dependency_unavailable")
	}
	return &fault.Error{Code: in.Code, Fields: in.Fields}
}
