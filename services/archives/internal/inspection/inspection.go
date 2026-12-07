// Package inspection validates untrusted archives in the shared OS isolation
// policy. The service process never opens ZIP entries itself.
package inspection

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"memoryplanet/archives/internal/format"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/parsersandbox"
)

const timeout = 10 * time.Minute

type Inspector struct{ Binary string }

func (s Inspector) Inspect(ctx context.Context, input, output string, extract bool) (format.Report, error) {
	var report format.Report
	if s.Binary == "" {
		return report, errors.New("archive inspector executable required")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	runner := parsersandbox.Runner{
		MaxDuration: timeout,
		ReadOnly:    []parsersandbox.Bind{{Source: s.Binary, Target: "/archive-parser"}},
		Environment: map[string]string{"GOMEMLIMIT": "512MiB", "GOMAXPROCS": "2"},
	}
	args := []string{"/input", "/work"}
	if extract {
		args = append(args, "extract")
	}
	_, err := runner.Run(ctx, input, output, "/archive-parser", args...)
	if err != nil {
		var process parsersandbox.ProcessError
		if errors.As(err, &process) && process.Code == 65 {
			return report, fault.New("invalid_archive")
		}
		return report, err
	}
	f, err := os.Open(filepath.Join(output, "report.json"))
	if err != nil {
		return report, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return report, err
	}
	if !info.Mode().IsRegular() || info.Size() > 16<<20 {
		return report, fault.New("invalid_archive")
	}
	decoder := json.NewDecoder(io.LimitReader(f, (16<<20)+1))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&report); err != nil {
		return report, fault.New("invalid_archive")
	}
	if decoder.Decode(new(any)) != io.EOF || report.Header.Validate() != nil ||
		report.Memories < 0 || report.Memories > format.MaxMemories ||
		report.Files < 0 || report.Files > format.MaxFiles ||
		report.Bytes < 0 || report.Bytes > format.MaxExpandedBytes || report.ReservationBytes < 0 {
		return format.Report{}, fault.New("invalid_archive")
	}
	return report, nil
}
