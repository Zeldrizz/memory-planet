package s3store

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
)

// The original name anchors slot zero. Slot count is fixed for the lifetime
// of an object catalogue; changing the count requires migrating its objects.
func bucketAt(base string, index int) string {
	if index == 0 {
		return base
	}
	return fmt.Sprintf("%s-%02d", base, index)
}

func bucketFor(base string, slots int, key string) string {
	if slots <= 1 {
		return base
	}
	hash := sha256.Sum256([]byte(key))
	index := binary.BigEndian.Uint64(hash[:8]) % uint64(slots)
	return bucketAt(base, int(index))
}

func (s *Store) bucketFor(key string) *string {
	bucket := bucketFor(s.bucket, s.slots, key)
	return &bucket
}
