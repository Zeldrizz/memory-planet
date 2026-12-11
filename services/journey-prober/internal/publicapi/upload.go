package publicapi

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// PutPart sends only the signed headers to an explicitly allowed object origin.
// A separate HTTP client ensures browser cookies and CSRF never reach S3.
func (c *Client) PutPart(ctx context.Context, target string, headers map[string]string, body []byte) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	u, err := url.Parse(target)
	if err != nil || u.User != nil || u.Fragment != "" || u.Host == "" ||
		!c.objects[u.Scheme+"://"+u.Host] {
		return "", &Error{Kind: InvalidRequest}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, u.String(), bytes.NewReader(body))
	if err != nil {
		return "", &Error{Kind: InvalidRequest}
	}
	for key, value := range headers {
		switch name := http.CanonicalHeaderKey(key); {
		case name == "Content-Length":
			length, err := strconv.ParseInt(value, 10, 64)
			if err != nil || length != int64(len(body)) {
				return "", &Error{Kind: InvalidRequest}
			}
		case name == "Host":
			if value != u.Host {
				return "", &Error{Kind: InvalidRequest}
			}
		case name == "Content-Type", name == "Content-Md5", strings.HasPrefix(name, "X-Amz-"):
			request.Header.Set(name, value)
		default:
			return "", &Error{Kind: InvalidRequest}
		}
	}
	response, err := c.objectHTTP.Do(request)
	if err != nil {
		return "", networkError(ctx, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", &Error{Kind: Status, Status: response.StatusCode}
	}
	etag := response.Header.Get("ETag")
	if etag == "" {
		return "", &Error{Kind: InvalidResponse, Status: response.StatusCode}
	}
	n, err := io.Copy(io.Discard, io.LimitReader(response.Body, 1025))
	if err != nil {
		return "", networkError(ctx, err)
	}
	if n > 1024 {
		return "", &Error{Kind: InvalidResponse, Status: response.StatusCode}
	}
	return etag, nil
}
