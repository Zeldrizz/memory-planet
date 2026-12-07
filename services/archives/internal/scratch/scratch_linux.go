//go:build linux

// Package scratch owns short-lived archive workspaces. A shared disk admits one
// producer at a time; independent worker volumes can scale independently.
package scratch

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"golang.org/x/sys/unix"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/platform/fault"
)

const headroom int64 = 1 << 30

var ownedName = regexp.MustCompile(`^archive-work-[0-9a-f-]{36}-[0-9a-f-]{36}-[0-9]+$`)

type Workspace struct {
	Path string
	lock *os.File
}

func Open(ctx context.Context, root string, j workflow.Lease, required int64) (*Workspace, error) {
	if root == "" || !workflow.ValidID(j.ID) || !workflow.ValidID(j.Token) || required < 0 ||
		required > 65<<30 {
		return nil, fault.New("invalid_request")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(
		filepath.Join(root, ".archive-scratch.lock"),
		os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW,
		0600,
	)
	if err != nil {
		return nil, err
	}
	if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		lock.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, fault.New("dependency_unavailable")
		}
		return nil, err
	}
	out := &Workspace{lock: lock}
	fail := func(err error) (*Workspace, error) { out.Close(); return nil, err }
	if err = reap(ctx, root, time.Now().Add(-time.Hour)); err != nil {
		return fail(err)
	}
	var stat unix.Statfs_t
	if err = unix.Statfs(root, &stat); err != nil {
		return fail(err)
	}
	if stat.Bsize <= 0 || stat.Bavail < uint64((required+headroom+stat.Bsize-1)/stat.Bsize) {
		return fail(fault.New("dependency_unavailable"))
	}
	out.Path, err = os.MkdirTemp(root, "archive-work-"+j.ID+"-"+j.Token+"-")
	if err != nil {
		return fail(err)
	}
	return out, nil
}
func (w *Workspace) Close() error {
	var err error
	if w.Path != "" {
		err = os.RemoveAll(w.Path)
	}
	if w.lock != nil {
		err = errors.Join(err, w.lock.Close())
		w.lock = nil
	}
	return err
}

// Only our UUID-scoped directories are eligible. The exclusive lock means no
// cooperating worker uses this disk; the age also exceeds parser/stream limits.
// Root confines traversal even if a decoder created a symlink in its output.
func reap(ctx context.Context, path string, before time.Time) error {
	root, err := os.OpenRoot(path)
	if err != nil {
		return err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	removed := 0
	for scanned := 0; scanned < 4096 && removed < 8; {
		entries, err := dir.ReadDir(64)
		scanned += len(entries)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		for _, entry := range entries {
			if err = ctx.Err(); err != nil {
				return err
			}
			if !entry.IsDir() || !ownedName.MatchString(entry.Name()) {
				continue
			}
			info, e := entry.Info()
			if e != nil {
				return e
			}
			if !info.ModTime().Before(before) {
				continue
			}
			if e = root.RemoveAll(entry.Name()); e != nil {
				return e
			}
			removed++
			if removed == 8 {
				return nil
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
	}
	return nil
}
