package s3store

import (
	"context"
	"encoding/base64"
	"encoding/json"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
)

func (s *Store) Objects(ctx context.Context, cursor string) (blob.ObjectPage, error) {
	in := &s3.ListObjectsV2Input{Bucket: &s.bucket, MaxKeys: aws.Int32(storage.InventoryObjectLimit)}
	if cursor != "" {
		in.ContinuationToken = &cursor
	}
	page, e := s.client.ListObjectsV2(ctx, in)
	if e != nil {
		return blob.ObjectPage{}, translate(e)
	}
	out := blob.ObjectPage{Items: []blob.ListedObject{}, Next: aws.ToString(page.NextContinuationToken)}
	for _, o := range page.Contents {
		out.Items = append(
			out.Items,
			blob.ListedObject{
				Key:        aws.ToString(o.Key),
				Bytes:      aws.ToInt64(o.Size),
				ModifiedAt: aws.ToTime(o.LastModified),
			},
		)
	}
	return out, nil
}

func (s *Store) MultipartPage(ctx context.Context, cursor string) (blob.MultipartPage, error) {
	in := &s3.ListMultipartUploadsInput{Bucket: &s.bucket, MaxUploads: aws.Int32(storage.InventoryMultipartLimit)}
	if cursor != "" {
		var markers [2]string
		raw, err := base64.RawURLEncoding.DecodeString(cursor)
		if err != nil || json.Unmarshal(raw, &markers) != nil || markers[0] == "" {
			return blob.MultipartPage{}, fault.New("invalid_request")
		}
		in.KeyMarker, in.UploadIdMarker = &markers[0], &markers[1]
	}
	page, err := s.client.ListMultipartUploads(ctx, in)
	if err != nil {
		return blob.MultipartPage{}, translate(err)
	}
	out := blob.MultipartPage{Items: []blob.Multipart{}}
	for _, item := range page.Uploads {
		out.Items = append(
			out.Items,
			blob.Multipart{
				Key:       aws.ToString(item.Key),
				ID:        aws.ToString(item.UploadId),
				Initiated: aws.ToTime(item.Initiated),
			},
		)
	}
	if aws.ToBool(page.IsTruncated) {
		raw, _ := json.Marshal(
			[2]string{aws.ToString(page.NextKeyMarker), aws.ToString(page.NextUploadIdMarker)},
		)
		out.Next = base64.RawURLEncoding.EncodeToString(raw)
	}
	return out, nil
}
