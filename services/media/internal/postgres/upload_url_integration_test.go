//go:build integration

package postgres_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/media/internal/blob"
)

func TestPartURLDeadlineAppliedByObjectStore(t *testing.T) {
	ctx := t.Context()
	objects := inventoryObjectStore(t)
	key := "originals/deadline/" + uuid.NewString()
	multipart, err := objects.CreateMultipart(ctx, key, "application/octet-stream")
	if err != nil {
		t.Fatal("cannot create disposable multipart upload", err)
	}

	payload := []byte("controlled multipart expiry")
	sum := sha256.Sum256(payload)
	part := blob.Part{Number: 1, Bytes: int64(len(payload)), SHA256: hex.EncodeToString(sum[:])}
	deadline := time.Now().Add(5 * time.Second)
	signed, err := objects.PresignPart(ctx, key, multipart, part, deadline)
	if err != nil || signed.ExpiresAt.After(deadline) {
		t.Fatal("issued URL must fit within the chosen upload session", err)
	}
	send := func() (int, string) {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodPut, signed.URL, bytes.NewReader(payload))
		if err != nil {
			t.Fatal("cannot create signed upload request")
		}
		for name, value := range signed.Headers {
			request.Header.Set(name, value)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal("local object storage is unavailable")
		}
		defer response.Body.Close()
		body, err := io.ReadAll(io.LimitReader(response.Body, 4096))
		if err != nil {
			t.Fatal("cannot read the local S3 response")
		}
		return response.StatusCode, string(body)
	}
	if status, _ := send(); status != http.StatusOK {
		t.Fatalf("valid signed upload: expected 200, got %d", status)
	}
	// The provider evaluates signatures at whole-second precision.
	timer := time.NewTimer(time.Until(deadline.Add(time.Second)))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		t.Fatal("test cancelled before upload expiry")
	case <-timer.C:
	}
	if status, body := send(); status != http.StatusBadRequest || !strings.Contains(body, "Date is too old") {
		t.Fatalf("Garage did not reject the request for an expired signature (HTTP %d)", status)
	}
	if err = objects.Abort(ctx, key, multipart); err != nil {
		t.Fatal("cannot clean disposable multipart upload", err)
	}
	t.Log("local Garage accepted the signed PUT before the cutoff and rejected it after the upload deadline")
}
