package recoveryset

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"os"
	"time"

	"memoryplanet/contracts/privacy"
)

// Evidence is the finite set of immutable metadata files covered by a manifest.
// A billion-row object inventory is streamed as a file, not decoded into RAM.
func (m Manifest) Evidence() ([]Object, error) {
	values := []Object{m.Fence.Infrastructure, m.Fence.WitnessCut, m.Keys.Archive, m.Journal.Cut, m.Journal.Manifest}
	if len(m.Objects.Sections) == 0 {
		values = append(values, m.Objects.Inventory)
	}
	for _, section := range m.Objects.Sections {
		values = append(values, section.File)
	}
	for _, database := range m.Databases {
		values = append(values, database.BackupInfo)
		if database.CutProof != nil {
			values = append(values, *database.CutProof)
		}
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
	root, err := openEvidenceRoot(directory)
	if err != nil {
		return 0, err
	}
	defer root.Close()
	values, err := m.Evidence()
	if err != nil {
		return 0, err
	}
	cuts := make(map[string]Database)
	for _, database := range m.Databases {
		if database.CutProof != nil {
			cuts[database.CutProof.Key] = database
		}
	}
	var oldest time.Time
	for _, value := range values {
		if err = ctx.Err(); err != nil {
			return 0, err
		}
		var verify func(io.Reader) error
		if value == m.Objects.Inventory {
			verify = func(input io.Reader) error { return m.VerifyMediaInventory(ctx, input) }
		}
		for _, section := range m.Objects.Sections {
			if value == section.File {
				verify = func(input io.Reader) error {
					return m.walkInventory(ctx, input, []Shard{section.Shard}, section.Total, nil)
				}
				break
			}
		}
		if database, ok := cuts[value.Key]; ok {
			verify = func(input io.Reader) error {
				point, err := m.verifyDatabasePoint(input, database)
				if err != nil {
					return err
				}
				if oldest.IsZero() || point.FrozenAt.Before(oldest) {
					oldest = point.FrozenAt
				}
				return nil
			}
		}
		if m.Version == VerifiedPointVersion && value == m.Journal.Manifest {
			verify = func(input io.Reader) error {
				summary, err := privacy.ReadManifestStream(ctx, input)
				if err != nil {
					return err
				}
				if summary.Count != m.Journal.Count || summary.Digest != m.Journal.ReplayDigest {
					return errors.New("journal stream differs from the signed replay count or digest")
				}
				return nil
			}
		}
		if err = verifyObject(ctx, root, value, verify); err != nil {
			return 0, err
		}
	}
	if m.Version == VerifiedPointVersion && (len(cuts) != len(m.Databases) || !oldest.Equal(m.CutAt)) {
		return 0, errors.New("manifest cut time differs from first frozen primary")
	}
	return len(values), nil
}

func openEvidenceRoot(directory string) (*os.Root, error) {
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("private evidence directory required")
	}
	return os.OpenRoot(directory)
}

func verifyObject(ctx context.Context, root *os.Root, object Object, verify func(io.Reader) error) error {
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
	source := io.LimitReader(file, info.Size()+1)
	counter := &evidenceHash{Hash: digest}
	if verify != nil {
		if err := verify(io.TeeReader(source, counter)); err != nil {
			return err
		}
	} else {
		if _, err := io.CopyBuffer(counter, contextReader{ctx, source}, make([]byte, 64<<10)); err != nil {
			return err
		}
	}
	if counter.bytes != object.Bytes || hex.EncodeToString(digest.Sum(nil)) != object.SHA256 {
		return errors.New("recovery evidence checksum differs")
	}
	return nil
}

type evidenceHash struct {
	hash.Hash
	bytes uint64
}

func (h *evidenceHash) Write(data []byte) (int, error) {
	n, err := h.Hash.Write(data)
	h.bytes += uint64(n)
	return n, err
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextReader) Read(buffer []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(buffer)
}
