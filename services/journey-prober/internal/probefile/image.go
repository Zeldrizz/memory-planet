// Package probefile prepares the fixed valid 5 MiB file used by scenario S4.
// This size defines the measured journey, not an upload limit for users.
package probefile

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"image"
	"image/png"
)

const Bytes = 5 << 20

func PNG() ([]byte, error) {
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, image.NewRGBA(image.Rect(0, 0, 16, 16))); err != nil {
		return nil, err
	}
	original := encoded.Bytes()
	chunk := make([]byte, Bytes-len(original))
	binary.BigEndian.PutUint32(chunk, uint32(len(chunk)-12))
	copy(chunk[4:8], "mpAD")
	binary.BigEndian.PutUint32(chunk[len(chunk)-4:], crc32.ChecksumIEEE(chunk[4:len(chunk)-4]))
	result := make([]byte, 0, Bytes)
	result = append(result, original[:len(original)-12]...)
	result = append(result, chunk...)
	return append(result, original[len(original)-12:]...), nil
}
