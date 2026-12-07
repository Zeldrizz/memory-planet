package processing

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"

	"github.com/google/uuid"

	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/storagewrite"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

// ProcessingResult avoids coupling the media orchestration to a codec binary.
type ProcessingResult struct {
	Variants []Variant
	Metadata map[string]any
	Mime     string
}

type Decoder interface {
	Convert(context.Context, string, string, string) (ProcessingResult, error)
	Recipe() string
}

type WorkerRepository interface {
	storagewrite.Repository
	MediaWork(context.Context, jobs.Job) (Asset, error)
	MediaVerified(context.Context, jobs.Job, string, map[string]any) error
	ReserveVariants(context.Context, jobs.Job, []Variant) error
	PublishMedia(context.Context, jobs.Job, string, []Variant, map[string]any) error
	FailMedia(context.Context, jobs.Job, string, bool) error
}

type Worker struct {
	Repo     WorkerRepository
	Identity OwnerAuthority
	Blobs    blob.Store
	Decoder  Decoder
	Scratch  string
}

func (w Worker) Handlers() map[string]jobs.Handler {
	return map[string]jobs.Handler{
		"MEDIA_IMAGE":      w.process,
		"MEDIA_VIDEO":      w.process,
		"MEDIA_AUDIO":      w.process,
		"MEDIA_ATTACHMENT": w.process,
		"MEDIA_PROCESS":    w.process,
	}
}

func (w Worker) process(ctx context.Context, j jobs.Job) error {
	asset, e := w.Repo.MediaWork(ctx, j)
	if e != nil {
		return e
	}
	if e = w.checkOwner(ctx, asset); e != nil {
		return e
	}
	if asset.State == "READY" {
		return nil
	}
	if asset.State != "VERIFYING" && asset.State != "PROCESSING" {
		return jobs.PermanentError{Code: "asset_not_processable"}
	}
	if e = os.MkdirAll(w.Scratch, 0700); e != nil {
		return e
	}
	dir, e := os.MkdirTemp(w.Scratch, "media-"+j.ID+"-")
	if e != nil {
		return e
	}
	defer os.RemoveAll(dir)
	original := filepath.Join(dir, "input")
	file, e := os.OpenFile(original, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	source, _, e := w.Blobs.Read(ctx, asset.Key, "")
	if e != nil {
		file.Close()
		return e
	}
	hash := sha256.New()
	n, e := io.CopyBuffer(
		io.MultiWriter(file, hash),
		io.LimitReader(source, asset.Bytes+1),
		make([]byte, 128<<10),
	)
	source.Close()
	closeErr := file.Close()
	if e != nil {
		return e
	}
	if closeErr != nil {
		return closeErr
	}
	if n != asset.Bytes || hex.EncodeToString(hash.Sum(nil)) != asset.SHA256 {
		return w.Repo.FailMedia(ctx, j, "original_integrity_mismatch", false)
	}
	sniff, e := os.Open(original)
	if e != nil {
		return e
	}
	header := make([]byte, 512)
	nread, _ := sniff.Read(header)
	sniff.Close()
	mime := http.DetectContentType(header[:nread])
	if e = w.Repo.MediaVerified(ctx, j, mime, map[string]any{}); e != nil {
		return e
	}
	output := filepath.Join(dir, "output")
	if e = os.Mkdir(output, 0700); e != nil {
		return e
	}
	result, e := w.Decoder.Convert(ctx, original, output, asset.Kind)
	if e != nil {
		var permanent jobs.PermanentError
		if errors.As(e, &permanent) {
			if fail := w.Repo.FailMedia(ctx, j, permanent.Code, true); fail != nil {
				return fail
			}
		}
		return e
	}
	if asset.Kind == "ATTACHMENT" {
		result.Variants = []Variant{
			{
				ID:        uuid.NewString(),
				BlobID:    asset.BlobID,
				Key:       asset.Key,
				Role:      "DOWNLOAD",
				Mime:      "application/octet-stream",
				Bytes:     asset.Bytes,
				SHA256:    asset.SHA256,
				Sanitized: false,
			},
		}
	} else {
		for i := range result.Variants {
			v := &result.Variants[i]
			v.ID = uuid.NewString()
			v.BlobID = uuid.NewString()
			v.Key = "variants/" + asset.OwnerID + "/" + asset.ID + "/" + j.LeaseToken + "/" + v.BlobID
			f, err := os.Open(v.Path)
			if err != nil {
				return err
			}
			hash := sha256.New()
			v.Bytes, err = io.CopyBuffer(hash, f, make([]byte, 128<<10))
			f.Close()
			if err != nil {
				return err
			}
			v.SHA256 = hex.EncodeToString(hash.Sum(nil))
		}
		if e = w.checkOwner(ctx, asset); e != nil {
			return e
		}
		if e = w.Repo.ReserveVariants(ctx, j, result.Variants); e != nil {
			if fault.Code(e) == "quota_exceeded" {
				return w.Repo.FailMedia(ctx, j, "quota_exceeded", true)
			}
			return e
		}
		for _, v := range result.Variants {
			f, err := os.Open(v.Path)
			if err != nil {
				return err
			}
			err = (storagewrite.Writer{Repository: w.Repo}).Do(
				ctx,
				j,
				v.Key,
				func(writeContext context.Context) error { return w.Blobs.Put(writeContext, v.Key, v.Mime, f, v.Bytes) },
			)
			f.Close()
			if err != nil {
				return err
			}
			info, err := w.Blobs.Head(ctx, v.Key)
			if err != nil {
				return err
			}
			if info.Bytes != v.Bytes {
				return fmt.Errorf("derivative size mismatch")
			}
		}
	}
	if e = w.checkOwner(ctx, asset); e != nil {
		return e
	}
	return w.Repo.PublishMedia(ctx, j, w.Decoder.Recipe(), result.Variants, result.Metadata)
}

func (w Worker) checkOwner(ctx context.Context, asset Asset) error {
	status, err := w.Identity.Status(ctx, asset.OwnerID)
	if err != nil {
		return err
	}
	if status.ID != asset.OwnerID || status.State != "ACTIVE" || !status.Provisioned ||
		status.Generation != asset.OwnerGeneration {
		return jobs.PermanentError{Code: "owner_unavailable"}
	}
	// An administrative login block does not delete already shared content.
	return nil
}
