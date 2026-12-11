package s3store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"memoryplanet/media/internal/replication"
)

const replicaPartBytes = 8 << 20

type ReplicationCopier struct {
	source, target             *s3.Client
	sourceBucket, targetBucket string
	sourceSlots, targetSlots   int
	transport                  *http.Transport
}

func NewReplicationCopier(source, target Config) *ReplicationCopier {
	transport := &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS13},
		TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: 10 * time.Second,
		MaxConnsPerHost: 32, MaxIdleConnsPerHost: 16, MaxIdleConns: 32, IdleConnTimeout: 60 * time.Second,
	}
	httpClient := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("replication redirect denied") }}
	client := func(c Config) *s3.Client {
		config := aws.Config{Region: c.S3Region, Credentials: credentials.NewStaticCredentialsProvider(c.S3AccessKey, c.S3SecretKey, ""), HTTPClient: httpClient,
			RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired, ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired, RetryMaxAttempts: 1}
		return s3.NewFromConfig(config, func(o *s3.Options) { o.BaseEndpoint = aws.String(c.S3Endpoint); o.UsePathStyle = true })
	}
	return &ReplicationCopier{source: client(source), target: client(target), sourceBucket: source.S3Bucket, targetBucket: target.S3Bucket, sourceSlots: source.S3BucketSlots, targetSlots: target.S3BucketSlots, transport: transport}
}
func (c *ReplicationCopier) Close() { c.transport.CloseIdleConnections() }

func missingReplica(err error) bool {
	var api smithy.APIError
	return errors.As(err, &api) && (api.ErrorCode() == "NoSuchKey" || api.ErrorCode() == "NotFound")
}

// verify reads the stored destination version, rather than trusting a PUT ACK,
// HEAD, an ETag or user-supplied checksum metadata. It allocates a fixed buffer.
func (c *ReplicationCopier) verify(ctx context.Context, job replication.Candidate) (replication.Receipt, error) {
	key := job.Target.Key(job.BlobID)
	object, err := c.target.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucketFor(c.targetBucket, c.targetSlots, key)), Key: &key})
	if err != nil {
		return replication.Receipt{}, err
	}
	defer object.Body.Close()
	if aws.ToInt64(object.ContentLength) != job.Bytes || aws.ToString(object.VersionId) == "" || aws.ToString(object.VersionId) == "null" {
		return replication.Receipt{}, replication.ErrIntegrity
	}
	digest := sha256.New()
	count, err := io.CopyBuffer(digest, io.LimitReader(object.Body, job.Bytes+1), make([]byte, 64<<10))
	if err != nil {
		return replication.Receipt{}, err
	}
	if count != job.Bytes || hex.EncodeToString(digest.Sum(nil)) != job.SHA256 {
		return replication.Receipt{}, replication.ErrIntegrity
	}
	return replication.Receipt{VersionID: aws.ToString(object.VersionId), Bytes: count, SHA256: job.SHA256}, nil
}

func (c *ReplicationCopier) Copy(ctx context.Context, job replication.Candidate) (replication.Receipt, error) {
	if !job.Valid() || job.Target.SourceBucket != c.sourceBucket || job.Target.Bucket != c.targetBucket {
		return replication.Receipt{}, replication.ErrChanged
	}
	// A retry after lost HTTP/SQL ACK verifies the same immutable object. It never
	// creates a replacement version or repeats a quota/domain operation.
	if receipt, err := c.verify(ctx, job); err == nil {
		return receipt, nil
	} else if !missingReplica(err) {
		return replication.Receipt{}, err
	}
	sourceKey, sourceVersion, err := objectAddress(job.Key)
	if err != nil {
		return replication.Receipt{}, err
	}
	source, err := c.source.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucketFor(c.sourceBucket, c.sourceSlots, sourceKey)), Key: &sourceKey, VersionId: sourceVersion,
	})
	if err != nil {
		return replication.Receipt{}, err
	}
	defer source.Body.Close()
	if aws.ToInt64(source.ContentLength) != job.Bytes ||
		sourceVersion != nil && aws.ToString(source.VersionId) != *sourceVersion {
		return replication.Receipt{}, replication.ErrIntegrity
	}
	key := job.Target.Key(job.BlobID)
	buffer := make([]byte, replicaPartBytes)
	if job.Bytes <= replicaPartBytes {
		raw := buffer[:int(job.Bytes)]
		if _, err = io.ReadFull(source.Body, raw); err != nil {
			return replication.Receipt{}, err
		}
		digest := sha256.Sum256(raw)
		if hex.EncodeToString(digest[:]) != job.SHA256 {
			return replication.Receipt{}, replication.ErrIntegrity
		}
		_, err = c.target.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucketFor(c.targetBucket, c.targetSlots, key)), Key: &key, Body: bytes.NewReader(raw), ContentLength: &job.Bytes,
			ContentType: &job.MIME, ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(digest[:])), IfNoneMatch: aws.String("*")})
	} else {
		err = c.multipart(ctx, job, key, source.Body, buffer)
	}
	if err != nil {
		// Complete/Put may have committed even if the response was lost. Read-back
		// is the only success path; the durable lease is not completed on ambiguity.
		if receipt, readErr := c.verify(ctx, job); readErr == nil {
			return receipt, nil
		}
		return replication.Receipt{}, err
	}
	return c.verify(ctx, job)
}

func (c *ReplicationCopier) multipart(ctx context.Context, job replication.Candidate, key string, source io.Reader, buffer []byte) error {
	// The public upload protocol has the same 8MiB/10000-part bound. No complete
	// file or video is materialized in memory or on ephemeral disk here.
	if (job.Bytes+replicaPartBytes-1)/replicaPartBytes > 10000 {
		return replication.ErrIntegrity
	}
	started, err := c.target.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucketFor(c.targetBucket, c.targetSlots, key)), Key: &key, ContentType: &job.MIME, ChecksumAlgorithm: types.ChecksumAlgorithmSha256})
	if err != nil {
		return err
	}
	id := aws.ToString(started.UploadId)
	if id == "" {
		return replication.ErrIntegrity
	}
	complete := false
	defer func() {
		if !complete {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			_, _ = c.target.AbortMultipartUpload(cleanup, &s3.AbortMultipartUploadInput{Bucket: aws.String(bucketFor(c.targetBucket, c.targetSlots, key)), Key: &key, UploadId: &id})
		}
	}()
	digest := sha256.New()
	parts := make([]types.CompletedPart, 0, (job.Bytes+replicaPartBytes-1)/replicaPartBytes)
	remaining := job.Bytes
	for number := int32(1); remaining > 0; number++ {
		size := min(int64(len(buffer)), remaining)
		raw := buffer[:int(size)]
		if _, err = io.ReadFull(source, raw); err != nil {
			return err
		}
		_, _ = digest.Write(raw)
		partDigest := sha256.Sum256(raw)
		checksum := base64.StdEncoding.EncodeToString(partDigest[:])
		uploaded, err := c.target.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(bucketFor(c.targetBucket, c.targetSlots, key)), Key: &key, UploadId: &id, PartNumber: &number,
			Body: bytes.NewReader(raw), ContentLength: &size, ChecksumSHA256: &checksum})
		if err != nil {
			return err
		}
		if aws.ToString(uploaded.ETag) == "" {
			return replication.ErrIntegrity
		}
		parts = append(parts, types.CompletedPart{PartNumber: aws.Int32(number), ETag: uploaded.ETag, ChecksumSHA256: &checksum})
		remaining -= size
	}
	if hex.EncodeToString(digest.Sum(nil)) != job.SHA256 {
		return replication.ErrIntegrity
	}
	_, err = c.target.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(bucketFor(c.targetBucket, c.targetSlots, key)), Key: &key, UploadId: &id,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}, IfNoneMatch: aws.String("*")})
	complete = err == nil
	return err
}
