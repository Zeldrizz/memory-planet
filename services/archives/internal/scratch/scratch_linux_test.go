//go:build linux

package scratch

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/platform/fault"
)

func TestScratchDiskSerializesWorkersAndReapsOnlyOwnedOrphans(t *testing.T) {
	root := t.TempDir()
	j := workflow.Lease{Token: uuid.NewString()}
	j.ID = uuid.NewString()
	old := "archive-work-" + uuid.NewString() + "-" + uuid.NewString() + "-12345"
	orphan := filepath.Join(root, old)
	unrelated := filepath.Join(root, "manual-backup")
	external := t.TempDir()
	if err := os.WriteFile(filepath.Join(external, "keep"), []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{orphan, unrelated} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(external, filepath.Join(orphan, "escape")); err != nil {
		t.Fatal(err)
	}
	before := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(orphan, before, before); err != nil {
		t.Fatal(err)
	}
	first, err := Open(context.Background(), root, j, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, err = os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatal("old workspace kept", err)
	}
	for _, path := range []string{unrelated, filepath.Join(external, "keep")} {
		if _, err = os.Stat(path); err != nil {
			t.Fatal("unrelated data removed", err)
		}
	}
	if _, err = Open(context.Background(), root, j, 0); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("two producers on one disk", err)
	}
	path := first.Path
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("scratch leaked", err)
	}
	second, err := Open(context.Background(), root, j, 0)
	if err != nil {
		t.Fatal("lock leaked", err)
	}
	defer second.Close()
}
func TestScratchRefusesSymlinkLock(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(t.TempDir(), "do-not-touch")
	if err := os.WriteFile(target, []byte("safe"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(root, ".archive-scratch.lock")); err != nil {
		t.Fatal(err)
	}
	j := workflow.Lease{Token: uuid.NewString()}
	j.ID = uuid.NewString()
	if _, err := Open(context.Background(), root, j, 0); err == nil {
		t.Fatal("followed lock symlink")
	}
	data, err := os.ReadFile(target)
	if err != nil || string(data) != "safe" {
		t.Fatal("lock target changed", err)
	}
}
