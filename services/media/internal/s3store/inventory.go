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

type inventoryCursor struct {
	Slot  int
	Token string
}

func (s *Store) readCursor(raw string) (inventoryCursor, error) {
	if s.slots <= 1 || raw == "" {
		return inventoryCursor{Token: raw}, nil
	}
	var result inventoryCursor
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil || json.Unmarshal(data, &result) != nil || result.Slot < 0 || result.Slot >= s.slots || (result.Slot == 0 && result.Token == "") {
		return inventoryCursor{}, fault.New("invalid_request")
	}
	return result, nil
}

func (s *Store) nextCursor(slot int, token string) string {
	if s.slots <= 1 {
		return token
	}
	if token == "" {
		slot++
	}
	if slot >= s.slots {
		return ""
	}
	raw, _ := json.Marshal(inventoryCursor{Slot: slot, Token: token})
	return base64.RawURLEncoding.EncodeToString(raw)
}

func (s *Store) Objects(ctx context.Context, raw string) (blob.ObjectPage, error) {
	cursor, err := s.readCursor(raw)
	if err != nil {
		return blob.ObjectPage{}, err
	}
	bucket := bucketAt(s.bucket, cursor.Slot)
	in := &s3.ListObjectsV2Input{Bucket: &bucket, MaxKeys: aws.Int32(storage.InventoryObjectLimit)}
	if cursor.Token != "" {
		in.ContinuationToken = &cursor.Token
	}
	page, e := s.client.ListObjectsV2(ctx, in)
	if e != nil {
		return blob.ObjectPage{}, translate(e)
	}
	out := blob.ObjectPage{Items: []blob.ListedObject{}, Next: s.nextCursor(cursor.Slot, aws.ToString(page.NextContinuationToken))}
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

func (s *Store) MultipartPage(ctx context.Context, raw string) (blob.MultipartPage, error) {
	cursor, err := s.readCursor(raw)
	if err != nil {
		return blob.MultipartPage{}, err
	}
	bucket := bucketAt(s.bucket, cursor.Slot)
	in := &s3.ListMultipartUploadsInput{Bucket: &bucket, MaxUploads: aws.Int32(storage.InventoryMultipartLimit)}
	if cursor.Token != "" {
		var markers [2]string
		raw, err := base64.RawURLEncoding.DecodeString(cursor.Token)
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
		out.Next = s.nextCursor(cursor.Slot, base64.RawURLEncoding.EncodeToString(raw))
	} else {
		out.Next = s.nextCursor(cursor.Slot, "")
	}
	return out, nil
}

// A repair pass examines one bounded page for an exact object key. Successful
// aborts remove entries, so a later pass reaches further uploads without an
// in-memory accumulation of all historical multipart attempts.
func (s *Store) ExactMultiparts(ctx context.Context, key string) ([]blob.Multipart, error) {
	page, err := s.client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{
		Bucket: s.bucketFor(key), Prefix: &key, MaxUploads: aws.Int32(storage.InventoryMultipartLimit),
	})
	if err != nil {
		return nil, translate(err)
	}
	if len(page.Uploads) > storage.InventoryMultipartLimit {
		return nil, fault.New("dependency_unavailable")
	}
	items := []blob.Multipart{}
	for _, item := range page.Uploads {
		if aws.ToString(item.Key) == key {
			items = append(items, blob.Multipart{Key: key, ID: aws.ToString(item.UploadId), Initiated: aws.ToTime(item.Initiated)})
		}
	}
	return items, nil
}
