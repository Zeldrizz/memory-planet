package recoveryset

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
)

// Evidence is the finite set of immutable metadata files covered by a manifest.
// A billion-row object inventory is streamed as a file, not decoded into RAM.
func (m Manifest) Evidence() ([]Object, error) {
	values := []Object{m.Fence.Infrastructure, m.Fence.WitnessCut, m.Objects.Inventory, m.Keys.Archive, m.Journal.Cut, m.Journal.Manifest}
	for _, database := range m.Databases {
		values = append(values, database.BackupInfo)
	}
	unique := map[string]Object{}
	result := make([]Object, 0, len(values))
	prefix := "recovery/" + m.ID + "/"
	for _, value := range values {
		if !value.valid(prefix) {
			return nil, ErrManifest
		}
		previous, exists := unique[value.Key]
		if exists {
			if previous != value {
				return nil, ErrManifest
			}
			continue
		}
		unique[value.Key] = value
		result = append(result, value)
	}
	return result, nil
}

// VerifyEvidence checks the actual private files before signing and again before
// operator use. OpenRoot contains path resolution; symlink leaves and changed
// inodes are refused. No SQL, cloud, bytes-store or application claim is made.
func VerifyEvidence(ctx context.Context, m Manifest, directory string) (int, error) {
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return 0, errors.New("private evidence directory required")
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return 0, err
	}
	defer root.Close()
	values, err := m.Evidence()
	if err != nil {
		return 0, err
	}
	for _, value := range values {
		if err = ctx.Err(); err != nil {
			return 0, err
		}
		if err = verifyObject(ctx, root, value); err != nil {
			return 0, err
		}
	}
	return len(values), nil
}

func verifyObject(ctx context.Context, root *os.Root, object Object) error {
	info, err := root.Lstat(object.Key)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() < 0 || uint64(info.Size()) != object.Bytes {
		return errors.New("recovery evidence missing or size differs")
	}
	file, err := root.Open(object.Key)
	if err != nil {
		return err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return ErrManifest
	}
	digest := sha256.New()
	buffer := make([]byte, 64<<10)
	var count uint64
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		n, readErr := file.Read(buffer)
		if n > 0 {
			count += uint64(n)
			if count > object.Bytes {
				return ErrManifest
			}
			_, _ = digest.Write(buffer[:n])
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	if count != object.Bytes || hex.EncodeToString(digest.Sum(nil)) != object.SHA256 {
		return errors.New("recovery evidence checksum differs")
	}
	return nil
}
