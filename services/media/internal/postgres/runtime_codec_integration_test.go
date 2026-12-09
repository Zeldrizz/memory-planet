//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/postgres"
)

// The codec is the actual Media executable, not a fake Decoder. Its launcher
// supplies immutable image libraries; the production inner sandbox stays on.
// Identity and result reception here remain controlled mTLS peers.
func verifyMediaCodecOutcome(
	t *testing.T,
	repository *postgres.RoutedRepository,
	objects blob.Store,
	admin *pgx.Conn,
	fence wire.Fence,
	kind string,
	originalBytes int,
	readyResults *atomic.Int64,
	logs ...*mediaProcessLog,
) {
	t.Helper()
	ctx := t.Context()
	var result wire.Result
	mediaProcessEventually(t, func() bool {
		var err error
		result, err = repository.PhysicalResult(ctx, fence.OwnerID, fence.AssetID)
		return err == nil && result.State == "READY"
	}, logs...)
	if result.Fence != fence || result.Descriptor.ManifestID == "" || !result.Descriptor.OriginalAvailable || len(result.Descriptor.Variants) != 2 {
		t.Fatal("codec did not publish the exact physical lineage")
	}
	roles := map[string]bool{}
	expectedBytes := int64(originalBytes)
	for _, variant := range result.Descriptor.Variants {
		if roles[variant.Role] || !variant.MetadataSanitized || variant.Bytes < 1 || variant.Bytes > 2<<20 {
			t.Fatal("invalid or unsanitized codec derivative", variant.Role)
		}
		if kind == "IMAGE" && strings.HasPrefix(variant.MIME, "image/") && (variant.Width == nil || variant.Height == nil || *variant.Width < 1 || *variant.Height < 1) {
			t.Fatal("image derivative dimensions missing", variant.Role)
		}
		roles[variant.Role] = true
		content, err := repository.Content(ctx, wire.Permission{Fence: fence, ManifestID: result.Descriptor.ManifestID, Variant: &variant, Owner: true})
		if err != nil {
			t.Fatal("published derivative is not readable", err)
		}
		body, info, err := objects.Read(ctx, content.Key, "")
		if err != nil {
			t.Fatal("physical derivative is missing", err)
		}
		actual, readErr := io.ReadAll(io.LimitReader(body, variant.Bytes+1))
		body.Close()
		digest := sha256.Sum256(actual)
		if readErr != nil || int64(len(actual)) != variant.Bytes || info.Bytes != variant.Bytes || hex.EncodeToString(digest[:]) != variant.SHA256 || content.SHA256 != variant.SHA256 {
			t.Fatal("stored derivative bytes differ from the committed manifest", variant.Role, readErr)
		}
		expectedBytes += variant.Bytes
	}
	mainRole := "DISPLAY"
	if kind == "VIDEO" {
		mainRole = "PLAYBACK"
	}
	previewRole := "THUMBNAIL"
	if kind == "VIDEO" {
		previewRole = "POSTER"
	}
	if !roles[mainRole] || !roles[previewRole] {
		t.Fatal("required derivative roles missing", kind, roles)
	}
	mediaProcessEventually(t, func() bool {
		var completed, published int
		err := admin.QueryRow(ctx, `SELECT
            (SELECT count(*) FROM app.jobs WHERE owner_id=$1 AND aggregate_id=$2 AND kind=$3 AND state='SUCCEEDED'),
            (SELECT count(*) FROM runtime.outbox WHERE owner_id=$1 AND dispatched_at IS NOT NULL
                AND convert_from(envelope,'UTF8')::jsonb->>'aggregate_id'=$2::text
                AND convert_from(envelope,'UTF8')::jsonb->>'type'='media.asset.ready.v1')`,
			fence.OwnerID, fence.AssetID, "MEDIA_"+kind).Scan(&completed, &published)
		return err == nil && completed == 1 && published == 1 && readyResults.Load() > 0
	}, logs...)
	if kind == "VIDEO" {
		var width, height, duration int
		err := admin.QueryRow(ctx, `SELECT (metadata->>'width')::integer,(metadata->>'height')::integer,
            (metadata->>'duration_ms')::integer FROM app.physical_assets WHERE owner_id=$1 AND id=$2`, fence.OwnerID, fence.AssetID).Scan(&width, &height, &duration)
		if err != nil || width != 128 || height != 72 || duration != 1000 {
			t.Fatal("video metadata differs from the decoded source", width, height, duration, err)
		}
	}
	var reserved, committed int64
	if err := admin.QueryRow(ctx, `SELECT reserved_bytes,committed_bytes FROM app.storage_accounts WHERE owner_id=$1`, fence.OwnerID).Scan(&reserved, &committed); err != nil || reserved != 0 || committed != expectedBytes {
		t.Fatal("codec quota differs from confirmed original and derivative bytes", reserved, committed, expectedBytes, err)
	}
	t.Log("Actual Media codec processed", kind, "from signed S3 multipart through sandboxed parsing, stored derivatives, settled quota, JetStream publication and controlled mTLS result acknowledgement")
}

func mediaRuntimePayload(t *testing.T, kind string) []byte {
	t.Helper()
	switch kind {
	case "":
		return bytes.Repeat([]byte{19}, 128)
	case "IMAGE":
		return mediaRuntimePNG(t)
	case "VIDEO":
		path := filepath.Join(t.TempDir(), "source.mp4")
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		command := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-loglevel", "error",
			"-f", "lavfi", "-i", "color=c=red:s=128x72:r=5", "-t", "1", "-an",
			"-threads", "1", "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p", path)
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatal("trusted video fixture generation failed", err, string(output))
		}
		payload, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return payload
	default:
		t.Fatal("unknown native codec case", kind)
		return nil
	}
}

func mediaRuntimePNG(t *testing.T) []byte {
	t.Helper()
	canvas := image.NewNRGBA(image.Rect(0, 0, 24, 16))
	for y := 0; y < 16; y++ {
		for x := 0; x < 24; x++ {
			canvas.SetNRGBA(x, y, color.NRGBA{R: uint8(x * 10), G: uint8(y * 10), B: 100, A: 255})
		}
	}
	var output bytes.Buffer
	if err := png.Encode(&output, canvas); err != nil {
		t.Fatal(err)
	}
	return output.Bytes()
}

// bwrap is a supervisor. Signal its reported child, so the real worker receives
// SIGTERM and closes its leases before the supervisor reports a clean exit.
func codecProcessIdentity(t *testing.T, command *exec.Cmd) func() *os.Process {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reader.Close(); writer.Close() })
	command.ExtraFiles = []*os.File{writer}
	return func() *os.Process {
		writer.Close()
		type identity struct {
			ChildPID int `json:"child-pid"`
		}
		type response struct {
			identity identity
			err      error
		}
		ready := make(chan response, 1)
		go func() {
			var value identity
			err := json.NewDecoder(io.LimitReader(reader, 4096)).Decode(&value)
			ready <- response{identity: value, err: err}
		}()
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		defer reader.Close()
		select {
		case value := <-ready:
			if value.err != nil || value.identity.ChildPID <= 1 || value.identity.ChildPID == command.Process.Pid {
				t.Fatal("invalid native codec supervisor identity", value.err)
			}
			process, err := os.FindProcess(value.identity.ChildPID)
			if err != nil {
				t.Fatal("native codec process unavailable", err)
			}
			return process
		case <-timer.C:
			t.Fatal("native codec supervisor did not report its worker")
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
		return nil
	}
}
