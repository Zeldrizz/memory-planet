// Package archive keeps small calendar snapshots outside the runtime volume.
package archive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"memoryplanet/platform/journey"
)

var ErrArchive = errors.New("calendar backup unavailable or invalid")

const limit = journey.ArchiveLimit + 1024

var scopePattern = regexp.MustCompile(`^[a-f0-9]{64}$`)
var bucketPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

type Config struct {
	Endpoint  string `json:"endpoint"`
	Region    string `json:"region"`
	Bucket    string `json:"bucket"`
	AccessKey string `json:"access_key"`
	SecretKey string `json:"secret_key"`
	PathStyle bool   `json:"path_style"`
}

type Store struct {
	client        *s3.Client
	http          *http.Client
	bucket, scope string
	now           func() time.Time
}

type envelope struct {
	Version int             `json:"version"`
	Scope   string          `json:"scope"`
	Payload json.RawMessage `json:"payload"`
}

func New(c Config, scope string, roots *x509.CertPool) (*Store, error) {
	if err := c.validate(scope); err != nil {
		return nil, err
	}
	transport := &http.Transport{
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots},
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
		MaxIdleConns:          2,
		MaxIdleConnsPerHost:   2,
		MaxConnsPerHost:       2,
		IdleConnTimeout:       30 * time.Second,
	}
	hc := &http.Client{
		Transport:     transport,
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return ErrArchive },
	}
	sdk := aws.Config{
		Region:      c.Region,
		Credentials: credentials.NewStaticCredentialsProvider(c.AccessKey, c.SecretKey, ""),
		HTTPClient:  hc,
		Retryer: func() aws.Retryer {
			return retry.NewStandard(func(options *retry.StandardOptions) { options.MaxAttempts = 1 })
		},
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}
	client := s3.NewFromConfig(sdk, func(o *s3.Options) { o.BaseEndpoint = aws.String(c.Endpoint); o.UsePathStyle = c.PathStyle })
	return &Store{client: client, http: hc, bucket: c.Bucket, scope: scope, now: time.Now}, nil
}

func (c Config) validate(scope string) error {
	origin, err := url.Parse(c.Endpoint)
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil {
		return ErrArchive
	}
	if origin.Path != "" && origin.Path != "/" || origin.RawQuery != "" || origin.ForceQuery || origin.Fragment != "" {
		return ErrArchive
	}
	if !scopePattern.MatchString(scope) || !bucketPattern.MatchString(c.Bucket) || strings.Contains(c.Bucket, "..") {
		return ErrArchive
	}
	if strings.TrimSpace(c.Region) == "" || c.AccessKey == "" || c.SecretKey == "" || strings.ContainsAny(c.AccessKey+c.SecretKey+c.Region, "\r\n\x00") {
		return ErrArchive
	}
	return nil
}

func (s *Store) Close() { s.http.CloseIdleConnections() }

func (s *Store) Save(ctx context.Context, payload []byte) (string, error) {
	if len(payload) > journey.ArchiveLimit || !json.Valid(payload) {
		return "", ErrArchive
	}
	raw, err := json.Marshal(envelope{1, s.scope, payload})
	if err != nil || len(raw) > limit {
		return "", ErrArchive
	}
	hash := sha256.Sum256(raw)
	// Time plus content identity prevents a later snapshot from replacing one
	// already used as evidence. The runtime IAM role needs PutObject only;
	// deletion must belong to a separate operator role.
	key := fmt.Sprintf("journey-annual/%s/%d-%x.json", s.scope, s.now().UTC().UnixNano(), hash)
	_, err = s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(raw),
		ContentType: aws.String("application/json"),
		IfNoneMatch: aws.String("*"),
		Metadata:    map[string]string{"sha256": hex.EncodeToString(hash[:])},
	})
	if err != nil {
		return "", ErrArchive
	}
	return key, nil
}

func (s *Store) Restore(ctx context.Context, key, destination string) error {
	prefix := "journey-annual/" + s.scope + "/"
	tail, ok := strings.CutPrefix(key, prefix)
	if !ok || strings.Contains(tail, "/") || len(tail) > 128 {
		return ErrArchive
	}
	_, digest, ok := strings.Cut(tail, "-")
	digest, extension := strings.CutSuffix(digest, ".json")
	if !ok || !extension || !scopePattern.MatchString(digest) {
		return ErrArchive
	}
	response, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil {
		return ErrArchive
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil || len(raw) > limit {
		return ErrArchive
	}
	hash := sha256.Sum256(raw)
	if hex.EncodeToString(hash[:]) != digest {
		return ErrArchive
	}
	var value envelope
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&value) != nil || d.Decode(new(any)) != io.EOF || value.Version != 1 || value.Scope != s.scope {
		return ErrArchive
	}
	return journey.Restore(destination, value.Payload)
}
