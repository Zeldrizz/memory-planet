package s3store

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/media/internal/blob"
	"memoryplanet/platform/fault"
)

type Config struct {
	S3Region, S3AccessKey, S3SecretKey, S3Endpoint, S3PublicEndpoint, S3Bucket string
	S3BucketSlots                                                              int
}

type Store struct {
	client *s3.Client
	signer *s3.PresignClient
	bucket string
	slots  int
}

func (s *Store) Multiparts(ctx context.Context, prefix string) ([]blob.Multipart, error) {
	items := []blob.Multipart{}
	for slot := range max(1, s.slots) {
		bucket := bucketAt(s.bucket, slot)
		pager := s3.NewListMultipartUploadsPaginator(s.client, &s3.ListMultipartUploadsInput{Bucket: &bucket, Prefix: &prefix})
		for pager.HasMorePages() {
			page, err := pager.NextPage(ctx)
			if err != nil {
				return nil, translate(err)
			}
			for _, upload := range page.Uploads {
				items = append(items, blob.Multipart{Key: aws.ToString(upload.Key), ID: aws.ToString(upload.UploadId), Initiated: aws.ToTime(upload.Initiated)})
			}
		}
	}
	return items, nil
}

func New(c Config) *Store {
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		MaxConnsPerHost:       64,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
	}
	cfg := aws.Config{
		Region: c.S3Region,
		Credentials: credentials.NewStaticCredentialsProvider(
			c.S3AccessKey,
			c.S3SecretKey,
			"",
		),
		HTTPClient:                 &http.Client{Transport: transport},
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
		RetryMaxAttempts:           3,
	}
	client := s3.NewFromConfig(
		cfg,
		func(o *s3.Options) { o.BaseEndpoint = aws.String(c.S3Endpoint); o.UsePathStyle = true },
	)
	public := s3.NewFromConfig(
		cfg,
		func(o *s3.Options) { o.BaseEndpoint = aws.String(c.S3PublicEndpoint); o.UsePathStyle = true },
	)
	return &Store{client: client, signer: s3.NewPresignClient(public), bucket: c.S3Bucket, slots: c.S3BucketSlots}
}

func translate(err error) error {
	if err == nil {
		return nil
	}
	var api smithy.APIError
	if errors.As(err, &api) {
		switch api.ErrorCode() {
		case "NoSuchKey", "NoSuchVersion", "NotFound", "NoSuchUpload":
			return fault.Wrap("resource_not_found", err)
		case "BadDigest", "InvalidPart", "InvalidPartOrder", "EntityTooSmall":
			return fault.Wrap("state_conflict", err)
		}
	}
	return fault.Wrap("dependency_unavailable", err)
}

func (s *Store) ConfigureCORS(ctx context.Context, origin string) error {
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "http" && u.Scheme != "https") {
		return fault.New("invalid_request")
	}

	for slot := range max(1, s.slots) {
		bucket := bucketAt(s.bucket, slot)
		_, e := s.client.PutBucketCors(
			ctx,
			&s3.PutBucketCorsInput{
				Bucket: &bucket,
				CORSConfiguration: &types.CORSConfiguration{
					CORSRules: []types.CORSRule{
						{
							AllowedOrigins: []string{origin},
							AllowedMethods: []string{"PUT"},
							AllowedHeaders: []string{
								"content-type",
								"x-amz-checksum-sha256",
								"x-amz-content-sha256",
							},
							ExposeHeaders: []string{"ETag", "x-amz-checksum-sha256"},
							MaxAgeSeconds: aws.Int32(300),
						},
					},
				},
			},
		)
		if e != nil {
			return translate(e)
		}
	}
	return nil
}

func (s *Store) CreateMultipart(ctx context.Context, key, mime string) (string, error) {
	v, e := s.client.CreateMultipartUpload(
		ctx,
		&s3.CreateMultipartUploadInput{Bucket: s.bucketFor(key), Key: &key, ContentType: &mime},
	)
	if e != nil {
		return "", translate(e)
	}
	return aws.ToString(v.UploadId), nil
}

const maximumPartURLLifetime = 5 * time.Minute
const signatureDateLayout = "20060102T150405Z"

func (s *Store) PresignPart(ctx context.Context, key, id string, p blob.Part, uploadDeadline time.Time) (blob.SignedPart, error) {
	hash, e := hex.DecodeString(p.SHA256)
	if e != nil || len(hash) != 32 {
		return blob.SignedPart{}, fault.New("invalid_request")
	}
	// SigV4 represents the lifetime in whole seconds. A shorter remaining
	// interval cannot produce a usable link without extending the session.
	lifetime := min(maximumPartURLLifetime, time.Until(uploadDeadline)).Truncate(time.Second)
	if lifetime < time.Second {
		return blob.SignedPart{}, fault.New("operation_expired")
	}
	sum := base64.StdEncoding.EncodeToString(hash)
	v, e := s.signer.PresignUploadPart(
		ctx,
		&s3.UploadPartInput{
			Bucket:         s.bucketFor(key),
			Key:            &key,
			UploadId:       &id,
			PartNumber:     &p.Number,
			ContentLength:  &p.Bytes,
			ChecksumSHA256: &sum,
		},
		func(o *s3.PresignOptions) { o.Expires = lifetime },
	)
	if e != nil {
		return blob.SignedPart{}, translate(e)
	}
	// The signer may have crossed a second boundary after the lifetime was
	// computed. Return the signed expiry only if it still fits the session.
	link, err := url.Parse(v.URL)
	if err != nil {
		return blob.SignedPart{}, fault.New("dependency_unavailable")
	}
	signedAt, err := time.Parse(signatureDateLayout, link.Query().Get("X-Amz-Date"))
	if err != nil {
		return blob.SignedPart{}, fault.New("dependency_unavailable")
	}
	expiresAt := signedAt.Add(lifetime)
	if expiresAt.After(uploadDeadline) || !expiresAt.After(time.Now()) {
		return blob.SignedPart{}, fault.New("operation_expired")
	}
	headers := map[string]string{}
	for name, values := range v.SignedHeader {
		if strings.EqualFold(name, "host") || strings.EqualFold(name, "content-length") {
			continue
		}
		headers[name] = strings.Join(values, ",")
	}
	return blob.SignedPart{
		Number:    p.Number,
		URL:       v.URL,
		Headers:   headers,
		ExpiresAt: expiresAt,
	}, nil
}

func (s *Store) ListParts(ctx context.Context, key, id string) ([]blob.Part, error) {
	out := []blob.Part{}
	pager := s3.NewListPartsPaginator(
		s.client,
		&s3.ListPartsInput{Bucket: s.bucketFor(key), Key: &key, UploadId: &id},
	)
	for pager.HasMorePages() {
		page, e := pager.NextPage(ctx)
		if e != nil {
			return nil, translate(e)
		}
		for _, p := range page.Parts {
			out = append(
				out,
				blob.Part{
					Number: aws.ToInt32(p.PartNumber),
					Bytes:  aws.ToInt64(p.Size),
					ETag:   aws.ToString(p.ETag),
				},
			)
		}
	}
	return out, nil
}

func (s *Store) Complete(ctx context.Context, key, id string, parts []blob.Part) error {
	p := make([]types.CompletedPart, len(parts))
	for i := range parts {
		p[i] = types.CompletedPart{ETag: &parts[i].ETag, PartNumber: &parts[i].Number}
	}
	_, e := s.client.CompleteMultipartUpload(
		ctx,
		&s3.CompleteMultipartUploadInput{
			Bucket:          s.bucketFor(key),
			Key:             &key,
			UploadId:        &id,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: p},
		},
	)
	return translate(e)
}

func (s *Store) Abort(ctx context.Context, key, id string) error {
	_, e := s.client.AbortMultipartUpload(
		ctx,
		&s3.AbortMultipartUploadInput{Bucket: s.bucketFor(key), Key: &key, UploadId: &id},
	)
	if fault.Code(translate(e)) == "resource_not_found" {
		return nil
	}
	return translate(e)
}

func (s *Store) Head(ctx context.Context, key string) (blob.Info, error) {
	key, version, err := objectAddress(key)
	if err != nil {
		return blob.Info{}, err
	}
	v, e := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: s.bucketFor(key), Key: &key, VersionId: version})
	if e != nil {
		return blob.Info{}, translate(e)
	}
	if version != nil && aws.ToString(v.VersionId) != *version {
		return blob.Info{}, fault.New("dependency_unavailable")
	}
	return blob.Info{
		Bytes: aws.ToInt64(v.ContentLength),
		ETag:  aws.ToString(v.ETag),
		Mime:  aws.ToString(v.ContentType),
	}, nil
}

func (s *Store) Read(ctx context.Context, key, rng string) (io.ReadCloser, blob.Info, error) {
	key, version, err := objectAddress(key)
	if err != nil {
		return nil, blob.Info{}, err
	}
	in := &s3.GetObjectInput{Bucket: s.bucketFor(key), Key: &key, VersionId: version}
	if rng != "" {
		in.Range = &rng
	}
	v, e := s.client.GetObject(ctx, in)
	if e != nil {
		return nil, blob.Info{}, translate(e)
	}
	if version != nil && aws.ToString(v.VersionId) != *version {
		_ = v.Body.Close()
		return nil, blob.Info{}, fault.New("dependency_unavailable")
	}
	return v.Body, blob.Info{
		Bytes: aws.ToInt64(v.ContentLength),
		ETag:  aws.ToString(v.ETag),
		Mime:  aws.ToString(v.ContentType),
	}, nil
}

func (s *Store) Put(ctx context.Context, key, mime string, r io.ReadSeeker, size int64) error {
	if size < 1 || size > 2<<30 {
		return fault.New("invalid_request")
	}
	if _, err := r.Seek(0, io.SeekStart); err != nil {
		return err
	}
	digest := sha256.New()
	count, err := io.Copy(digest, io.LimitReader(r, size+1))
	if err != nil {
		return err
	}
	if count != size {
		return fault.New("state_conflict")
	}
	if _, err = r.Seek(0, io.SeekStart); err != nil {
		return err
	}
	checksum := base64.StdEncoding.EncodeToString(digest.Sum(nil))
	_, e := s.client.PutObject(
		ctx,
		&s3.PutObjectInput{
			Bucket:         s.bucketFor(key),
			Key:            &key,
			Body:           r,
			ContentLength:  &size,
			ContentType:    &mime,
			ChecksumSHA256: &checksum,
		},
	)
	return translate(e)
}

func (s *Store) Delete(ctx context.Context, key string) error {
	key, version, err := objectAddress(key)
	if err != nil {
		return err
	}
	_, e := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: s.bucketFor(key), Key: &key, VersionId: version})
	return translate(e)
}

func objectAddress(locator string) (string, *string, error) {
	key, version, pinned, valid := wire.SplitReplicaKey(locator)
	if !valid {
		return "", nil, fault.New("invalid_request")
	}
	if pinned {
		return key, &version, nil
	}
	return key, nil, nil
}
