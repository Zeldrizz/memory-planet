package s3store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"memoryplanet/platform/fault"
)

// PutArchive uses one bounded part buffer. The caller durably admits this
// single write before invocation; it must never retry PUT under the same key.
func (s *Store) PutArchive(
	ctx context.Context,
	key string,
	source io.Reader,
	size int64,
	expected string,
) error {
	return s.putChecksummed(ctx, key, source, size, expected, "application/zip")
}

// PutImport uses the same bounded, checksummed transfer for ordinary originals.
func (s *Store) PutImport(
	ctx context.Context,
	key string,
	source io.Reader,
	size int64,
	expected string,
) error {
	return s.putChecksummed(ctx, key, source, size, expected, "application/octet-stream")
}

func (s *Store) putChecksummed(
	ctx context.Context,
	key string,
	source io.Reader,
	size int64,
	expected, mime string,
) error {
	if size < 1 || size > 32<<30 {
		return fault.New("payload_too_large")
	}
	id, err := s.CreateMultipart(ctx, key, mime)
	if err != nil {
		return err
	}
	complete := false
	defer func() {
		if !complete {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			_ = s.Abort(cleanup, key, id)
		}
	}()
	hash := sha256.New()
	reader := io.TeeReader(io.LimitReader(source, size+1), hash)
	buffer := make([]byte, 8<<20)
	parts := make([]types.CompletedPart, 0, int(size/int64(len(buffer)))+1)
	for remaining := size; remaining > 0; {
		n := min(int64(len(buffer)), remaining)
		if _, err = io.ReadFull(reader, buffer[:n]); err != nil {
			return err
		}
		partNumber := int32(len(parts) + 1)
		sum := sha256.Sum256(buffer[:n])
		checksum := base64.StdEncoding.EncodeToString(sum[:])
		result, err := s.client.UploadPart(
			ctx,
			&s3.UploadPartInput{
				Bucket:         s.bucketFor(key),
				Key:            &key,
				UploadId:       &id,
				PartNumber:     &partNumber,
				ContentLength:  &n,
				Body:           bytes.NewReader(buffer[:n]),
				ChecksumSHA256: &checksum,
			},
		)
		if err != nil {
			return translate(err)
		}
		parts = append(parts, types.CompletedPart{PartNumber: &partNumber, ETag: result.ETag})
		remaining -= n
	}
	var extra [1]byte
	n, err := reader.Read(extra[:])
	if n != 0 || err != io.EOF || hex.EncodeToString(hash.Sum(nil)) != expected {
		return fault.New("storage_integrity_error")
	}
	_, err = s.client.CompleteMultipartUpload(
		ctx,
		&s3.CompleteMultipartUploadInput{Bucket: s.bucketFor(key), Key: &key, UploadId: &id,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}},
	)
	if err != nil {
		return translate(err)
	}
	complete = true
	return nil
}
