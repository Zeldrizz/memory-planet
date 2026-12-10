// Command witness_setup creates only a disposable loopback S3 fixture bucket.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func prepareWitness(ctx context.Context) error {
	raw, err := os.ReadFile(os.Getenv("MP_TEST_WITNESS_STORE"))
	if err != nil {
		return errors.New("isolated S3 metadata unavailable")
	}
	var fixture struct {
		Endpoint, Region, Bucket string
		CAFile                   string `json:"ca_file"`
		AccessKey                string `json:"access_key"`
		SecretKey                string `json:"secret_key"`
	}
	if len(raw) > 16384 || json.Unmarshal(raw, &fixture) != nil {
		return errors.New("invalid isolated S3 metadata")
	}
	origin, err := url.Parse(fixture.Endpoint)
	if err != nil || (origin.Scheme != "http" && origin.Scheme != "https") || origin.User != nil || origin.RawQuery != "" || origin.Fragment != "" || origin.Path != "" {
		return errors.New("S3 fixture requires an explicit loopback origin")
	}
	address := net.ParseIP(origin.Hostname())
	if address == nil || !address.IsLoopback() {
		return errors.New("S3 fixture requires an explicit loopback origin")
	}
	httpClient := &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("S3 fixture redirect denied") }}
	if origin.Scheme == "https" {
		raw, err := os.ReadFile(fixture.CAFile)
		roots := x509.NewCertPool()
		if err != nil || !roots.AppendCertsFromPEM(raw) {
			return errors.New("S3 fixture trust bundle unavailable")
		}
		httpClient.Transport = &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}}
	}
	client := s3.NewFromConfig(aws.Config{Region: fixture.Region, Credentials: credentials.NewStaticCredentialsProvider(fixture.AccessKey, fixture.SecretKey, ""), HTTPClient: httpClient, RetryMaxAttempts: 1}, func(o *s3.Options) { o.BaseEndpoint = aws.String(fixture.Endpoint); o.UsePathStyle = true })
	_, err = client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(fixture.Bucket)})
	if err != nil {
		return errors.New("isolated S3 bucket creation failed")
	}
	return nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := prepareWitness(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("Isolated conditional S3 bucket ready")
}
