package inspection

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"memoryplanet/platform/fault"
)

// Check exercises the installed parser and its OS isolation before accepting
// work. A deliberately invalid local input must be rejected by the parser,
// not by a missing executable, namespace policy or writable filesystem.
func (s Inspector) Check(ctx context.Context, scratch string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp(scratch, "inspector-preflight-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	input := filepath.Join(dir, "invalid.zip")
	output := filepath.Join(dir, "output")
	if err = os.WriteFile(input, []byte("not a ZIP file"), 0600); err != nil {
		return err
	}
	if err = os.Mkdir(output, 0700); err != nil {
		return err
	}
	if _, err = s.Inspect(ctx, input, output, false); fault.Code(err) != "invalid_archive" {
		return errors.New("archive parser isolation preflight failed")
	}
	return nil
}
