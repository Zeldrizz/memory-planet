package publicapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"image"
	"image/png"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
)

// This suite is invoked only by tools/integration/system.py --journeys against
// the actual independent service executables, transaction poolers and S3. No
// test delegation, SQL state write or simulated HTTP handler is used here.
func TestNativePublicHTTPClient(t *testing.T) {
	path := os.Getenv("MP_JOURNEY_HTTP_INTEGRATION")
	if path == "" {
		t.Skip("requires the disposable full-process fixture")
	}
	var input struct {
		Origin      string      `json:"origin"`
		Objects     []string    `json:"object_origins"`
		Credentials Credentials `json:"credentials"`
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal("cannot read native client fixture")
	}
	defer file.Close()
	if info, err := file.Stat(); err != nil || info.Size() > 16<<10 || info.Mode().Perm()&0077 != 0 {
		t.Fatal("unsafe native client fixture")
	}
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil {
		t.Fatal("invalid native client fixture")
	}
	client, err := New(Options{Origin: input.Origin, ObjectOrigins: input.Objects, Credentials: input.Credentials})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	if err = client.Authenticate(ctx); err != nil {
		t.Fatal(err)
	}
	var categories struct {
		Items []struct {
			ID      string `json:"id"`
			Private bool   `json:"is_private_system"`
		} `json:"items"`
	}
	if _, err = client.JSON(ctx, "GET", "/api/v1/access-categories", nil, &categories, Call{}); err != nil {
		t.Fatal(err)
	}
	category := ""
	for _, row := range categories.Items {
		if row.Private {
			category = row.ID
			break
		}
	}
	if !validID(category) {
		t.Fatal("native account has no private category")
	}
	var memory struct {
		ID    string `json:"id"`
		Owner string `json:"owner_id"`
		Title string `json:"title"`
		State string `json:"state"`
	}
	_, err = client.JSON(ctx, "POST", "/api/v1/memories", map[string]any{
		"title": "Synthetic HTTP client fixture", "body_markdown": "A private probe record.", "category_id": category,
		"tag_ids": []string{}, "collection_ids": []string{}, "location": map[string]any{"lon": 69.21627, "lat": 41.26465, "source": "MANUAL"}, "capture_time": nil}, &memory, Call{Key: uuid.NewString(), Want: []int{201}})
	if err != nil || !validID(memory.ID) || memory.Owner != client.UserID() {
		t.Fatal("actual public memory creation failed", err)
	}
	memoryPath := "/api/v1/memories/" + memory.ID + "?owner_id=" + client.UserID()
	var read struct {
		ID    string `json:"id"`
		Owner string `json:"owner_id"`
		Title string `json:"title"`
	}
	if _, err = client.JSON(ctx, "GET", memoryPath, nil, &read, Call{}); err != nil || read.ID != memory.ID || read.Owner != client.UserID() || read.Title != memory.Title {
		t.Fatal("actual public read did not return its saved record", err)
	}

	payload := fixtureImage(t)
	digest := sha256.Sum256(payload)
	checksum := hex.EncodeToString(digest[:])
	var admitted json.RawMessage
	_, err = client.JSON(ctx, "POST", "/api/v1/memories/"+memory.ID+"/uploads?owner_id="+client.UserID(), map[string]any{
		"filename": "probe.png", "expected_bytes": len(payload), "declared_mime": "image/png", "expected_sha256": checksum}, &admitted, Call{Key: uuid.NewString(), Want: []int{201}})
	if err != nil {
		t.Fatal("actual initial-digest upload admission failed", err)
	}
	var upload struct {
		ID        string `json:"upload_id"`
		State     string `json:"state"`
		PartSize  int    `json:"part_size"`
		PartCount int    `json:"part_count"`
		Bytes     int    `json:"expected_bytes"`
	}
	var envelope struct {
		Upload json.RawMessage `json:"upload"`
	}
	if json.Unmarshal(admitted, &envelope) != nil {
		t.Fatal("invalid upload admission")
	}
	if len(envelope.Upload) > 0 {
		admitted = envelope.Upload
	}
	if json.Unmarshal(admitted, &upload) != nil || !validID(upload.ID) {
		t.Fatal("missing actual upload identity")
	}
	uploadPath := "/api/v1/uploads/" + upload.ID + "?owner_id=" + client.UserID()
	nativeEventually(t, ctx, func() bool {
		if _, err = client.JSON(ctx, "GET", uploadPath, nil, &upload, Call{}); err != nil {
			t.Fatal(err)
		}
		return upload.State == "UPLOADING"
	})
	if upload.PartCount != 1 || upload.PartSize < len(payload) || upload.Bytes != len(payload) {
		t.Fatal("actual single-part policy did not fit the fixture")
	}
	part := map[string]any{"part_number": 1, "bytes": len(payload), "sha256": checksum}
	var targets struct {
		Parts []struct {
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"parts"`
	}
	if _, err = client.JSON(ctx, "POST", "/api/v1/uploads/"+upload.ID+"/part-urls?owner_id="+client.UserID(), map[string]any{"parts": []any{part}}, &targets, Call{}); err != nil || len(targets.Parts) != 1 {
		t.Fatal("actual signing did not produce one part", err)
	}
	etag, err := client.PutPart(ctx, targets.Parts[0].URL, targets.Parts[0].Headers, payload)
	if err != nil {
		t.Fatal("actual isolated S3 upload failed", err)
	}
	part["etag"] = etag
	if _, err = client.JSON(ctx, "POST", "/api/v1/uploads/"+upload.ID+"/complete?owner_id="+client.UserID(), map[string]any{"parts": []any{part}, "expected_sha256": checksum}, nil, Call{Key: uuid.NewString(), Want: []int{200, 202, 204}}); err != nil {
		t.Fatal("actual upload completion failed", err)
	}
	nativeEventually(t, ctx, func() bool {
		if _, err = client.JSON(ctx, "GET", uploadPath, nil, &upload, Call{}); err != nil {
			t.Fatal(err)
		}
		if upload.State == "FAILED" || upload.State == "CANCELLED" || upload.State == "EXPIRED" {
			t.Fatal("actual upload did not reach STORED")
		}
		return upload.State == "STORED"
	})
	// Cleanup itself follows the public version/idempotency and privacy protocol.
	meta, err := client.JSON(ctx, "GET", memoryPath, nil, &memory, Call{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.JSON(ctx, "DELETE", memoryPath, nil, nil, Call{Key: uuid.NewString(), ETag: meta.ETag, Want: []int{200, 202}}); err != nil {
		t.Fatal("native memory cleanup failed", err)
	}
	// A trashed record is deliberately hidden from the normal card endpoint.
	// The browser obtains its current version from the owner's trash list.
	if _, err = client.JSON(ctx, "GET", memoryPath, nil, nil, Call{Want: []int{404}}); err != nil {
		t.Fatal("trashed control record remained readable as a regular card", err)
	}
	var trash struct {
		Items []struct {
			ID      string `json:"id"`
			Owner   string `json:"owner_id"`
			State   string `json:"state"`
			Version int64  `json:"version"`
		} `json:"items"`
	}
	if _, err = client.JSON(ctx, "GET", "/api/v1/memories?owner=me&state=trashed&limit=50", nil, &trash, Call{}); err != nil {
		t.Fatal("native cleanup cannot read the trash list", err)
	}
	purgeETag := ""
	for _, row := range trash.Items {
		if row.ID == memory.ID && row.Owner == client.UserID() && row.State == "TRASHED" && row.Version > 0 {
			purgeETag = fmt.Sprintf(`"memory:%s:%d"`, row.ID, row.Version)
		}
	}
	if purgeETag == "" {
		t.Fatal("control record missing from its owner's trash list")
	}
	if _, err = client.JSON(ctx, "POST", "/api/v1/memories/"+memory.ID+"/purge?owner_id="+client.UserID(), map[string]bool{"confirm": true}, nil, Call{Key: uuid.NewString(), ETag: purgeETag, Want: []int{200, 202}}); err != nil {
		t.Fatal("native purge failed", err)
	}
	cleanupUnavailable, cleanupReads := 0, 0
	var lastCommitted, lastReserved, lastPending int64
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("cleanup observation: reads=%d unavailable=%d committed=%d reserved=%d pending=%d", cleanupReads, cleanupUnavailable, lastCommitted, lastReserved, lastPending)
		}
	})
	nativeEventually(t, ctx, func() bool {
		var usage struct {
			Committed int64 `json:"committed_bytes"`
			Reserved  int64 `json:"reserved_bytes"`
			Pending   int64 `json:"pending_cleanup_bytes"`
		}
		if _, err = client.JSON(ctx, "GET", "/api/v1/me/storage", nil, &usage, Call{}); err != nil {
			// This is an idempotent background cleanup check, after STORED.
			// A failed coherent-snapshot read is not a zero or a successful action.
			var failure *Error
			if errors.As(err, &failure) && failure.Kind == Status && failure.Status == 503 {
				cleanupUnavailable++
				return false
			}
			t.Fatal(err)
		}
		cleanupReads++
		lastCommitted, lastReserved, lastPending = usage.Committed, usage.Reserved, usage.Pending
		return usage.Committed == 0 && usage.Reserved == 0 && usage.Pending == 0
	})
	if _, err = client.JSON(ctx, "GET", memoryPath, nil, nil, Call{Want: []int{404}}); err != nil {
		t.Fatal("purged control record remains visible", err)
	}
	encoded, _ := json.Marshal(map[string]any{"native_upload_bytes": len(payload), "private_read": true, "upload_stored": true, "cleanup_complete": true, "cleanup_unavailable_reads": cleanupUnavailable})
	os.Stdout.Write(append(encoded, '\n'))
}

func nativeEventually(t *testing.T, ctx context.Context, check func() bool) {
	t.Helper()
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if check() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("native client scenario deadline")
		case <-deadline.C:
			t.Fatal("native client asynchronous state did not settle")
		case <-ticker.C:
		}
	}
}

func fixtureImage(t *testing.T) []byte {
	t.Helper()
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, image.NewRGBA(image.Rect(0, 0, 16, 16))); err != nil {
		t.Fatal(err)
	}
	base := encoded.Bytes()
	const size = 5 << 20
	padding := make([]byte, size-len(base)-12)
	var chunk bytes.Buffer
	binary.Write(&chunk, binary.BigEndian, uint32(len(padding)))
	chunk.WriteString("mpAD")
	chunk.Write(padding)
	binary.Write(&chunk, binary.BigEndian, crc32.ChecksumIEEE(chunk.Bytes()[4:]))
	out := make([]byte, 0, size)
	out = append(out, base[:len(base)-12]...)
	out = append(out, chunk.Bytes()...)
	out = append(out, base[len(base)-12:]...)
	return out
}

func TestProbeFileIsAValidFiveMiBImage(t *testing.T) {
	body := fixtureImage(t)
	if len(body) != 5<<20 {
		t.Fatal("wrong physical upload size")
	}
	if image, err := png.Decode(bytes.NewReader(body)); err != nil || image.Bounds().Dx() != 16 {
		t.Fatal("probe image is invalid", err)
	}
}
