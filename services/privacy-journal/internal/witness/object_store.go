package witness

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awscredentials "github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

var ErrUnavailable = errors.New("independent witness unavailable")
var ErrMissing = errors.New("independent witness object missing")
var ErrPrecondition = errors.New("independent witness precondition changed")
var ErrConflict = errors.New("independent witness immutable conflict")
var ErrCorrupt = errors.New("independent witness integrity failure")
var ErrFenced = errors.New("independent witness epoch is closed or replaced")

const requestBudget = 150 * time.Millisecond
const recoveryRequestBudget = 5 * time.Second
const recoveryParallelism = 32

type objects struct {
	client       *s3.Client
	recovery     *s3.Client
	recoveryHTTP *http.Client
	http         *http.Client
	bucket       string
	prefix       string
}

func newObjects(config Config) (*objects, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}
	var keys credentials
	if err := privateJSON(config.CredentialsFile, &keys); err != nil {
		return nil, err
	}
	if keys.AccessKey == "" || keys.SecretKey == "" || strings.ContainsAny(keys.AccessKey+keys.SecretKey, "\r\n\x00") {
		return nil, errors.New("invalid witness credentials")
	}
	security := &tls.Config{MinVersion: tls.VersionTLS13}
	if config.CAFile != "" {
		raw, err := os.ReadFile(config.CAFile)
		if err != nil {
			return nil, errors.New("witness trust bundle unavailable")
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(raw) {
			return nil, errors.New("invalid witness trust bundle")
		}
		security.RootCAs = roots
	}
	client, httpClient := objectClient(config, keys, security, requestBudget, 1)
	recovery, recoveryHTTP := objectClient(config, keys, security, recoveryRequestBudget, 3)
	return &objects{
		client: client, http: httpClient, recovery: recovery, recoveryHTTP: recoveryHTTP,
		bucket: config.Bucket, prefix: "privacy-witness/" + config.LedgerID + "/",
	}, nil
}

// Recovery has a separate connection pool and larger body deadline. A bulk
// checkpoint transfer cannot occupy every connection reserved for live ACKs.
func objectClient(config Config, keys credentials, security *tls.Config, budget time.Duration, attempts int) (*s3.Client, *http.Client) {
	transport := &http.Transport{
		TLSClientConfig: security,
		DialContext:     (&net.Dialer{Timeout: budget, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:    32, MaxIdleConnsPerHost: 32, MaxConnsPerHost: 32,
		IdleConnTimeout: 60 * time.Second, TLSHandshakeTimeout: budget, ResponseHeaderTimeout: budget,
	}
	httpClient := &http.Client{
		Transport: transport, Timeout: budget,
		CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("witness redirect denied") },
	}
	sdk := aws.Config{
		Region: config.Region, Credentials: awscredentials.NewStaticCredentialsProvider(keys.AccessKey, keys.SecretKey, ""),
		HTTPClient: httpClient,
		Retryer: func() aws.Retryer {
			return retry.NewStandard(func(options *retry.StandardOptions) {
				options.MaxAttempts = attempts
				options.MaxBackoff = 2 * time.Second
			})
		},
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}
	client := s3.NewFromConfig(sdk, func(options *s3.Options) {
		options.BaseEndpoint = aws.String(config.Endpoint)
		options.UsePathStyle = config.PathStyle
	})
	return client, httpClient
}

func translate(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var response *smithyhttp.ResponseError
	if errors.As(err, &response) {
		switch response.HTTPStatusCode() {
		case http.StatusNotFound:
			return ErrMissing
		case http.StatusPreconditionFailed, http.StatusConflict:
			return ErrPrecondition
		}
	}
	return ErrUnavailable
}

func (s *objects) get(ctx context.Context, key string, limit int64) ([]byte, string, error) {
	return s.readObject(ctx, s.client, key, limit)
}

func (s *objects) bulkGet(ctx context.Context, key string, limit int64) ([]byte, string, error) {
	return s.readObject(ctx, s.recovery, key, limit)
}

func (s *objects) readObject(ctx context.Context, client *s3.Client, key string, limit int64) ([]byte, string, error) {
	if client == s.recovery {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
	}
	output, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key)})
	if err != nil {
		return nil, "", translate(ctx, err)
	}
	defer output.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(output.Body, limit+1))
	if err != nil {
		return nil, "", translate(ctx, err)
	}
	etag := aws.ToString(output.ETag)
	if int64(len(raw)) > limit || etag == "" || strings.ContainsAny(etag, "\r\n\x00") {
		return nil, "", ErrCorrupt
	}
	return raw, etag, nil
}

func (s *objects) put(ctx context.Context, key string, raw []byte, match string, create bool) (string, error) {
	return s.writeObject(ctx, s.client, key, raw, match, create, "application/json")
}

func (s *objects) writeObject(ctx context.Context, client *s3.Client, key string, raw []byte, match string, create bool, contentType string) (string, error) {
	if client == s.recovery {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
	}
	input := &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(s.prefix + key),
		Body:          bytes.NewReader(raw),
		ContentLength: aws.Int64(int64(len(raw))),
		ContentType:   aws.String(contentType),
	}
	if create {
		input.IfNoneMatch = aws.String("*")
	} else {
		if match == "" || strings.ContainsAny(match, "\r\n\x00") {
			return "", ErrCorrupt
		}
		input.IfMatch = aws.String(match)
	}
	output, err := client.PutObject(ctx, input)
	if err != nil {
		return "", translate(ctx, err)
	}
	tag := aws.ToString(output.ETag)
	if tag == "" {
		return "", ErrCorrupt
	}
	return tag, nil
}

func (s *objects) immutable(ctx context.Context, key string, raw []byte) error {
	_, err := s.put(ctx, key, raw, "", true)
	if !errors.Is(err, ErrPrecondition) {
		return err
	}
	existing, _, err := s.get(ctx, key, 2<<20)
	if err != nil {
		return err
	}
	if !bytes.Equal(existing, raw) {
		return ErrConflict
	}
	return nil
}

func (s *objects) bulkImmutable(ctx context.Context, key string, raw []byte, contentType string) error {
	_, err := s.writeObject(ctx, s.recovery, key, raw, "", true, contentType)
	if !errors.Is(err, ErrPrecondition) {
		return err
	}
	existing, _, err := s.bulkGet(ctx, key, int64(len(raw)))
	if err != nil {
		return err
	}
	if !bytes.Equal(existing, raw) {
		return ErrConflict
	}
	return nil
}

func (s *objects) Close() {
	s.http.CloseIdleConnections()
	s.recoveryHTTP.CloseIdleConnections()
}
