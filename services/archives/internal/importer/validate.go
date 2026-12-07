package importer

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/scratch"
	"memoryplanet/archives/internal/workflow"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
)

func (s Service) validate(parent context.Context, j workflow.Lease) error {
	return workflow.WithLease(parent, j, s.Repository, func(ctx context.Context) error {
		if s.Scratch == "" || s.Inspector == nil {
			return fault.New("dependency_unavailable")
		}
		work, err := scratch.Open(ctx, s.Scratch, j, j.ReservationBytes+format.MaxManifestBytes+(16<<20))
		if err != nil {
			return err
		}
		defer work.Close()
		dir := work.Path
		input, err := s.download(ctx, j, dir)
		if err != nil {
			return err
		}
		output := filepath.Join(dir, "validated")
		if err = os.Mkdir(output, 0700); err != nil {
			return err
		}
		report, err := s.Inspector.Inspect(ctx, input, output, false)
		if err != nil {
			return err
		}
		if err = s.stage(ctx, j, filepath.Join(output, "memories.ndjson")); err != nil {
			return err
		}
		libraryFile, err := os.Open(filepath.Join(output, "library.json"))
		if err != nil {
			return err
		}
		raw, readErr := io.ReadAll(io.LimitReader(libraryFile, (16<<20)+1))
		closeErr := libraryFile.Close()
		if readErr != nil {
			return readErr
		}
		if closeErr != nil {
			return closeErr
		}
		var library format.Library
		if len(raw) > 16<<20 || json.Unmarshal(raw, &library) != nil || library.Validate() != nil {
			return fault.New("invalid_archive")
		}
		status, err := s.Identity.Status(ctx, j.OwnerID)
		if err != nil {
			return err
		}
		return s.Repository.ImportValidated(ctx, j, report, library, status)
	})
}
func (s Service) download(ctx context.Context, j workflow.Lease, dir string) (string, error) {
	var upload uploads.Public
	if err := s.Media.Call(
		ctx,
		"POST",
		"/internal/v1/archive-storage/"+j.ID+"/import-upload",
		"",
		j.Workflow,
		&upload,
	); err != nil {
		return "", err
	}
	if upload.Purpose != "IMPORT" || upload.ImportID != j.ID || upload.State != "STORED" ||
		upload.Bytes != j.ReservationBytes ||
		len(upload.SHA256) != 64 {
		return "", fault.New("state_conflict")
	}
	raw, err := json.Marshal(j.Workflow)
	if err != nil {
		return "", err
	}
	request, err := http.NewRequestWithContext(
		ctx,
		"POST",
		s.Media.Endpoint+"/internal/v1/archive-storage/"+j.ID+"/import-content",
		bytes.NewReader(raw),
	)
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Request-ID", correlation.From(ctx))
	response, err := s.Stream.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 || response.ContentLength != upload.Bytes ||
		response.Header.Get("X-Content-SHA256") != upload.SHA256 {
		return "", fault.New("archive_source_unavailable")
	}
	path := filepath.Join(dir, "source.zip")
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", err
	}
	sum := sha256.New()
	n, copyErr := io.CopyBuffer(
		io.MultiWriter(file, sum),
		io.LimitReader(response.Body, upload.Bytes+1),
		make([]byte, 64<<10),
	)
	closeErr := file.Close()
	if copyErr != nil {
		return "", copyErr
	}
	if closeErr != nil {
		return "", closeErr
	}
	if n != upload.Bytes || hex.EncodeToString(sum.Sum(nil)) != upload.SHA256 {
		return "", fault.New("archive_original_integrity")
	}
	return path, nil
}
func (s Service) stage(ctx context.Context, j workflow.Lease, path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64<<10), format.MaxLineBytes)
	page := make([]format.Item, 0, 25)
	var after int64
	size := 0
	flush := func() error {
		if len(page) == 0 {
			return nil
		}
		if err := s.Repository.StageImportPage(ctx, j, page, after); err != nil {
			return err
		}
		after += int64(len(page))
		page = page[:0]
		size = 0
		return nil
	}
	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		raw := scanner.Bytes()
		if len(page) > 0 && (len(page) == 25 || size+len(raw) > 2<<20) {
			if err = flush(); err != nil {
				return err
			}
		}
		var item format.Item
		if json.Unmarshal(raw, &item) != nil {
			return fault.New("invalid_archive")
		}
		page = append(page, item)
		size += len(raw)
		if after+int64(len(page)) > format.MaxMemories {
			return fault.New("invalid_archive")
		}
	}
	if err = scanner.Err(); err != nil {
		return err
	}
	return flush()
}
