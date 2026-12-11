package s3store

import (
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"memoryplanet/media/internal/blob"
	"memoryplanet/platform/fault"
)

func TestPartURLExpiresWithinUploadSession(t *testing.T) {
	store := New(Config{
		S3Region: "fixture", S3AccessKey: "fixture-key", S3SecretKey: "fixture-secret",
		S3Endpoint: "https://objects.example.test", S3PublicEndpoint: "https://uploads.example.test",
		S3Bucket: "fixture",
	})
	part := blob.Part{Number: 1, Bytes: 5 << 20, SHA256: strings.Repeat("a", 64)}
	t.Run("a short session caps the S3 signature", func(t *testing.T) {
		deadline := time.Now().Add(40 * time.Second)
		signed, err := store.PresignPart(t.Context(), "originals/test", "multipart", part, deadline)
		if err != nil {
			t.Fatal(err)
		}
		lifetime, expiry := signatureWindow(t, signed.URL)
		if lifetime > 40*time.Second || lifetime < time.Second || expiry.After(deadline) || !signed.ExpiresAt.Equal(expiry) {
			t.Fatalf("signature lifetime %s or expiry %s exceeds session deadline %s", lifetime, expiry, deadline)
		}
	})
	t.Run("a long session still uses the contract limit", func(t *testing.T) {
		signed, err := store.PresignPart(t.Context(), "originals/test", "multipart", part, time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		lifetime, expiry := signatureWindow(t, signed.URL)
		if lifetime != 5*time.Minute || !signed.ExpiresAt.Equal(expiry) {
			t.Fatal("returned expiry does not match the five-minute signature limit")
		}
	})
	t.Run("expired or less than a whole second left", func(t *testing.T) {
		for _, remaining := range []time.Duration{-time.Second, 500 * time.Millisecond} {
			signed, err := store.PresignPart(t.Context(), "originals/test", "multipart", part, time.Now().Add(remaining))
			if fault.Code(err) != "operation_expired" || signed.URL != "" {
				t.Fatal("signature returned without a usable session", err)
			}
		}
	})
}

func signatureWindow(t *testing.T, rawURL string) (time.Duration, time.Time) {
	t.Helper()
	link, err := url.Parse(rawURL)
	if err != nil || link.Hostname() != "uploads.example.test" {
		t.Fatal("unexpected signed URL origin")
	}
	query := link.Query()
	signedAt, err := time.Parse("20060102T150405Z", query.Get("X-Amz-Date"))
	if err != nil || query.Get("X-Amz-Signature") == "" {
		t.Fatal("an S3 signature is required")
	}
	seconds, err := strconv.Atoi(query.Get("X-Amz-Expires"))
	if err != nil {
		t.Fatal("missing signature lifetime")
	}
	lifetime := time.Duration(seconds) * time.Second
	return lifetime, signedAt.Add(lifetime)
}

func TestSignedPartUsesTheKeyBucket(t *testing.T) {
	store := New(Config{
		S3Region: "fixture", S3AccessKey: "fixture-key", S3SecretKey: "fixture-secret",
		S3Endpoint: "https://objects.example.test", S3PublicEndpoint: "https://uploads.example.test",
		S3Bucket: "fixture", S3BucketSlots: 8,
	})
	part := blob.Part{Number: 1, Bytes: 5 << 20, SHA256: strings.Repeat("a", 64)}
	seen := map[string]bool{}
	for i := range 128 {
		key := "originals/owner/" + strconv.Itoa(i)
		link, err := store.PresignPart(t.Context(), key, "multipart", part, time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		target, err := url.Parse(link.URL)
		if err != nil {
			t.Fatal(err)
		}
		bucket := *store.bucketFor(key)
		if target.Path != "/"+bucket+"/"+key || target.Query().Get("uploadId") != "multipart" {
			t.Fatalf("signed path does not address the stable bucket for %s", key)
		}
		seen[bucket] = true
	}
	if len(seen) != 8 {
		t.Fatalf("only %d planned buckets received a key", len(seen))
	}
}
