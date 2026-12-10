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

type objects struct {
	client *s3.Client
	http   *http.Client
	bucket string
	prefix string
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
	transport := &http.Transport{TLSClientConfig: security, DialContext: (&net.Dialer{Timeout: requestBudget, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns: 32, MaxIdleConnsPerHost: 32, MaxConnsPerHost: 32, IdleConnTimeout: 60 * time.Second,
		TLSHandshakeTimeout: requestBudget, ResponseHeaderTimeout: requestBudget}
	httpClient := &http.Client{
		Transport: transport,
		Timeout:   requestBudget,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("witness redirect denied")
		},
	}
	sdk := aws.Config{Region: config.Region, Credentials: awscredentials.NewStaticCredentialsProvider(keys.AccessKey, keys.SecretKey, ""), HTTPClient: httpClient,
		RetryMaxAttempts: 1, RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired, ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired}
	client := s3.NewFromConfig(sdk, func(options *s3.Options) {
		options.BaseEndpoint = aws.String(config.Endpoint)
		options.UsePathStyle = config.PathStyle
	})
	return &objects{client: client, http: httpClient, bucket: config.Bucket, prefix: "privacy-witness/" + config.LedgerID + "/"}, nil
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
	output, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key)})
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
	input := &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(s.prefix + key),
		Body:          bytes.NewReader(raw),
		ContentLength: aws.Int64(int64(len(raw))),
		ContentType:   aws.String("application/json"),
	}
	if create {
		input.IfNoneMatch = aws.String("*")
	} else {
		if match == "" || strings.ContainsAny(match, "\r\n\x00") {
			return "", ErrCorrupt
		}
		input.IfMatch = aws.String(match)
	}
	output, err := s.client.PutObject(ctx, input)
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

func (s *objects) Close() { s.http.CloseIdleConnections() }
