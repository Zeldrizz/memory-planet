package economy_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"strings"
	"testing"

	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/economy"
	"memoryplanet/platform/fault"
)

type copyStore struct {
	blob.Store
	data  map[string]string
	reads int
}

func (s *copyStore) Read(_ context.Context, key, _ string) (io.ReadCloser, blob.Info, error) {
	s.reads++
	data, ok := s.data[key]
	if !ok {
		return nil, blob.Info{}, fault.New("resource_not_found")
	}
	return io.NopCloser(strings.NewReader(data)), blob.Info{Bytes: int64(len(data))}, nil
}
func TestVerifyEveryCopyOnEveryAttempt(t *testing.T) {
	ctx := context.Background()
	hash := sha256.Sum256([]byte("retained"))
	copies := []economy.Copy{
		{Key: "display", Bytes: 8, SHA256: hex.EncodeToString(hash[:])},
		{Key: "thumb", Bytes: 8, SHA256: hex.EncodeToString(hash[:])},
	}
	blobs := &copyStore{data: map[string]string{"display": "retained", "thumb": "retained"}}
	for range 2 {
		ok, err := economy.VerifyCopies(ctx, blobs, copies)
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	if blobs.reads != 4 {
		t.Fatal("copy verification cached across DELETE retries")
	}
	blobs.data["thumb"] = "corrupt!"
	if ok, err := economy.VerifyCopies(ctx, blobs, copies); err != nil || ok {
		t.Fatal("same-length corrupt bytes accepted", ok, err)
	}
	delete(blobs.data, "thumb")
	if ok, err := economy.VerifyCopies(ctx, blobs, copies); err != nil || ok {
		t.Fatal("missing rendition accepted", ok, err)
	}
	if ok, err := economy.VerifyCopies(ctx, blobs, nil); err != nil || ok {
		t.Fatal("empty copies accepted", ok, err)
	}
}
