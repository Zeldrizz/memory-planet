package publicapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

const maxJSON = 8 << 20 // Matches the bounded BFF JSON response budget.

type Call struct {
	Key  string
	ETag string
	Want []int
}

type Response struct {
	Status    int
	ETag      string
	Location  string
	RequestID string
}

// JSON makes one application attempt. A failed action remains a failed action; callers may
// poll a declared asynchronous operation within their original deadline, but do
// not retry a 429, network error or 5xx to improve a measured result.
func (c *Client) JSON(ctx context.Context, method, path string, input, output any, call Call) (Response, error) {
	c.mu.RLock()
	client, csrf, actor := c.http, c.session.CSRF, c.session.User.ID
	c.mu.RUnlock()
	if actor != c.credentials.UserID || csrf == "" || path == "/api/v1/auth/login" {
		return Response{}, &Error{Kind: NotAuthenticated}
	}
	return c.exchange(ctx, client, csrf, method, path, input, output, call)
}

func (c *Client) exchange(ctx context.Context, client *http.Client, csrf, method, path string, input, output any, call Call) (Response, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	meta := Response{}
	relative, err := url.Parse(path)
	if err != nil || relative.IsAbs() || relative.Host != "" || relative.User != nil || relative.Fragment != "" ||
		!strings.HasPrefix(relative.Path, "/api/v1/") || strings.Contains(relative.Path, "/../") {
		return meta, &Error{Kind: InvalidRequest}
	}
	var body []byte
	if input != nil {
		body, err = json.Marshal(input)
		if err != nil || len(body) > 1<<20 {
			return meta, &Error{Kind: InvalidRequest}
		}
	}
	request, err := http.NewRequestWithContext(ctx, method, c.origin.ResolveReference(relative).String(), bytes.NewReader(body))
	if err != nil {
		return meta, &Error{Kind: InvalidRequest}
	}
	request.Header.Set("Accept", "application/json")
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if method != http.MethodGet && method != http.MethodHead {
		request.Header.Set("Origin", c.Origin())
		if csrf != "" {
			request.Header.Set("X-CSRF-Token", csrf)
		}
	}
	if call.Key != "" {
		request.Header.Set("Idempotency-Key", call.Key)
	}
	if call.ETag != "" {
		request.Header.Set("If-Match", call.ETag)
	}
	response, err := client.Do(request)
	if err != nil {
		return meta, networkError(ctx, err)
	}
	defer response.Body.Close()
	meta = Response{Status: response.StatusCode, ETag: response.Header.Get("ETag"),
		Location: response.Header.Get("Location"), RequestID: response.Header.Get("X-Request-ID")}
	want := call.Want
	if len(want) == 0 {
		want = []int{http.StatusOK}
	}
	if !slices.Contains(want, meta.Status) {
		if meta.Status == http.StatusUnauthorized {
			c.mu.Lock()
			if c.http == client {
				c.session.Expires = time.Time{}
			}
			c.mu.Unlock()
		}
		return meta, &Error{Kind: Status, Status: meta.Status}
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, maxJSON+1))
	if err != nil {
		return meta, networkError(ctx, err)
	}
	if len(raw) > maxJSON {
		return meta, &Error{Kind: InvalidResponse, Status: meta.Status}
	}
	if output == nil {
		return meta, nil
	}
	mediaType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" || json.Unmarshal(raw, output) != nil {
		return meta, &Error{Kind: InvalidResponse, Status: meta.Status}
	}
	return meta, nil
}
