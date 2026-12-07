package codec

import (
	"encoding/binary"
	"io"
	"os"
)

// A PNG decoder may read only the default image of an APNG without reporting
// n-pages. Inspect the container before declaring a single-frame replacement
// safe. Chunk payloads are skipped, never decoded or allocated here.
func staticPNG(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return false
	}
	var header [8]byte
	if _, err = io.ReadFull(f, header[:]); err != nil || string(header[:]) != "\x89PNG\r\n\x1a\n" {
		return false
	}
	offset := int64(8)
	for chunks := 0; chunks < 100000; chunks++ {
		if _, err = io.ReadFull(f, header[:]); err != nil {
			return false
		}
		size := int64(binary.BigEndian.Uint32(header[:4]))
		kind := string(header[4:])
		offset += 12 + size
		if offset > info.Size() || kind == "acTL" || kind == "fcTL" || kind == "fdAT" {
			return false
		}
		if kind == "IEND" {
			return size == 0 && offset == info.Size()
		}
		if _, err = f.Seek(size+4, io.SeekCurrent); err != nil {
			return false
		}
	}
	return false
}
