package journal

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"
	wire "memoryplanet/contracts/privacy"
)

const cursorPayloadBytes = 49 // version, snapshot UUID, sequence, offset, store UUID
const cursorBytes = cursorPayloadBytes + sha256.Size

type manifestPosition struct {
	SnapshotID string
	StoreID    string
	Sequence   uint64
	Offset     uint64
}

func signManifestCursor(position manifestPosition, key []byte) string {
	var raw [cursorBytes]byte
	raw[0] = 1
	id := uuid.MustParse(position.SnapshotID)
	store := uuid.MustParse(position.StoreID)
	copy(raw[1:17], id[:])
	binary.BigEndian.PutUint64(raw[17:25], position.Sequence)
	binary.BigEndian.PutUint64(raw[25:33], position.Offset)
	copy(raw[33:49], store[:])
	mac := hmac.New(sha256.New, key)
	mac.Write(raw[:cursorPayloadBytes])
	copy(raw[cursorPayloadBytes:], mac.Sum(nil))
	return base64.RawURLEncoding.EncodeToString(raw[:])
}

func verifyManifestCursor(token string, key []byte) (manifestPosition, error) {
	var position manifestPosition
	if len(token) != base64.RawURLEncoding.EncodedLen(cursorBytes) {
		return position, ErrCursor
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(raw) != cursorBytes || raw[0] != 1 {
		return position, ErrCursor
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(raw[:cursorPayloadBytes])
	if !hmac.Equal(mac.Sum(nil), raw[cursorPayloadBytes:]) {
		return position, ErrCursor
	}
	id, err := uuid.FromBytes(raw[1:17])
	store, storeErr := uuid.FromBytes(raw[33:49])
	if err != nil || storeErr != nil || id == uuid.Nil || store == uuid.Nil {
		return position, ErrCursor
	}
	position = manifestPosition{SnapshotID: id.String(), StoreID: store.String(), Sequence: binary.BigEndian.Uint64(raw[17:25]), Offset: binary.BigEndian.Uint64(raw[25:33])}
	if position.Offset == 0 || position.Offset >= position.Sequence {
		return manifestPosition{}, ErrCursor
	}
	return position, nil
}

// ManifestPage reads at most 1024 fixed-size records. Only the first page must
// match the current append watermark; subsequent pages stay on the signed cut.
// Publication must be explicit, so an unindexed tail is never reported complete.
func (s *Store) ManifestPage(ctx context.Context, cursor string, limit int) (wire.ManifestPage, error) {
	var page wire.ManifestPage
	if limit < 1 || limit > wire.MaxManifestPage {
		return page, ErrCursor
	}
	if err := ctx.Err(); err != nil {
		return page, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.index == nil || s.lock == nil {
		return page, errors.New("journal closed")
	}
	var storeID string
	var key []byte
	var sequence uint64
	err := s.index.View(func(tx *bolt.Tx) error {
		metadata := tx.Bucket(metadataBucket)
		receipts := tx.Bucket(receiptBucket)
		if metadata == nil || receipts == nil {
			return ErrCorrupt
		}
		key = append(key, metadata.Get([]byte("cursor_key"))...)
		storeID = string(metadata.Get([]byte("store_id")))
		sequence = receipts.Sequence()
		return nil
	})
	if err != nil {
		return page, err
	}
	if len(key) != sha256.Size {
		return page, ErrSnapshotStale
	}
	var m snapshotMetadata
	var position manifestPosition
	if cursor == "" {
		m, err = readSnapshotMetadata(filepath.Join(s.dir, "manifest.current"))
		if errors.Is(err, os.ErrNotExist) {
			return page, ErrSnapshotStale
		}
		if err != nil {
			return page, err
		}
		if m.Sequence != sequence {
			return page, ErrSnapshotStale
		}
		saved, readErr := readSnapshotMetadata(snapshotFilename(s.dir, m.ID, "json"))
		if readErr != nil || saved != m {
			return page, ErrCorrupt
		}
		position = manifestPosition{SnapshotID: m.ID, StoreID: m.StoreID, Sequence: m.Sequence}
	} else {
		position, err = verifyManifestCursor(cursor, key)
		if err != nil || position.StoreID != storeID {
			return page, ErrCursor
		}
		m, err = readSnapshotMetadata(snapshotFilename(s.dir, position.SnapshotID, "json"))
		if err != nil {
			return page, err
		}
	}
	if m.StoreID != storeID || m.ID != position.SnapshotID || m.Sequence != position.Sequence || m.Sequence > sequence {
		return page, ErrCorrupt
	}
	file, err := openSnapshotFile(snapshotFilename(s.dir, m.ID, "bin"), m)
	if err != nil {
		return page, err
	}
	defer file.Close()
	count := min(uint64(limit), m.Count-position.Offset)
	raw := make([]byte, int(count)*snapshotRecordBytes)
	if len(raw) != 0 {
		if _, err = file.ReadAt(raw, int64(position.Offset)*snapshotRecordBytes); err != nil && err != io.EOF {
			return page, err
		}
		// ReadAt must fill the page, including its final record.
		if err == io.EOF {
			return page, ErrCorrupt
		}
	}
	page = wire.ManifestPage{SnapshotID: m.ID, Items: make([]wire.ManifestReceipt, 0, int(count)), Count: m.Count, Digest: m.Digest}
	var previous uuid.UUID
	for offset := 0; offset < len(raw); offset += snapshotRecordBytes {
		id, err := uuid.FromBytes(raw[offset : offset+16])
		if err != nil || id == uuid.Nil || (previous != uuid.Nil && bytes.Compare(previous[:], id[:]) >= 0) {
			return wire.ManifestPage{}, ErrCorrupt
		}
		digest := hex.EncodeToString(raw[offset+16 : offset+snapshotRecordBytes])
		page.Items = append(page.Items, wire.ManifestReceipt{Receipt: wire.Receipt{ID: id.String(), Reference: digest}, Digest: digest})
		previous = id
	}
	position.Offset += count
	if position.Offset < m.Count {
		token := signManifestCursor(position, key)
		page.NextCursor = &token
	}
	if err := ctx.Err(); err != nil {
		return wire.ManifestPage{}, err
	}
	return page, nil
}
