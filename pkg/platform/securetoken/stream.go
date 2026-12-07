package securetoken

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
)

const streamChunk = 1 << 20

// EncryptStream authenticates each bounded chunk, its ordinal and a final empty
// chunk. Truncation, reordering and substitution across backup paths fail closed.
func EncryptStream(dst io.Writer, src io.Reader, key []byte, purpose string) error {
	block, e := aes.NewCipher(key)
	if e != nil {
		return e
	}
	gcm, e := cipher.NewGCM(block)
	if e != nil {
		return e
	}
	if _, e = io.WriteString(dst, "MPENC001"); e != nil {
		return e
	}
	buf := make([]byte, streamChunk)
	var ordinal uint64
	for {
		n, readErr := io.ReadFull(src, buf)
		if readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF {
			return readErr
		}
		if n > 0 {
			if e = writeChunk(dst, gcm, buf[:n], purpose, ordinal); e != nil {
				return e
			}
			ordinal++
		}
		if readErr != nil {
			return writeChunk(dst, gcm, nil, purpose, ordinal)
		}
	}
}

func writeChunk(dst io.Writer, gcm cipher.AEAD, b []byte, purpose string, ordinal uint64) error {
	nonce := make([]byte, gcm.NonceSize())
	if _, e := rand.Read(nonce); e != nil {
		return e
	}
	sealed := gcm.Seal(nil, nonce, b, streamAAD(purpose, ordinal))
	var length [4]byte
	binary.BigEndian.PutUint32(length[:], uint32(len(b)))
	for _, part := range [][]byte{length[:], nonce, sealed} {
		if _, e := dst.Write(part); e != nil {
			return e
		}
	}
	return nil
}

func streamAAD(purpose string, ordinal uint64) []byte {
	b := make([]byte, len(purpose)+9)
	copy(b, purpose)
	binary.BigEndian.PutUint64(b[len(purpose)+1:], ordinal)
	return b
}

func DecryptStream(dst io.Writer, src io.Reader, key []byte, purpose string, maxBytes int64) error {
	var header [8]byte
	if _, e := io.ReadFull(src, header[:]); e != nil || string(header[:]) != "MPENC001" {
		return fmt.Errorf("invalid encrypted stream")
	}
	block, e := aes.NewCipher(key)
	if e != nil {
		return e
	}
	gcm, e := cipher.NewGCM(block)
	if e != nil {
		return e
	}
	var total int64
	for ordinal := uint64(0); ; ordinal++ {
		var length [4]byte
		if _, e = io.ReadFull(src, length[:]); e != nil {
			return fmt.Errorf("truncated encrypted stream")
		}
		n := binary.BigEndian.Uint32(length[:])
		if n > streamChunk || int64(n) > maxBytes-total {
			return fmt.Errorf("encrypted stream exceeds limit")
		}
		nonce := make([]byte, gcm.NonceSize())
		if _, e = io.ReadFull(src, nonce); e != nil {
			return e
		}
		sealed := make([]byte, int(n)+gcm.Overhead())
		if _, e = io.ReadFull(src, sealed); e != nil {
			return e
		}
		plain, e := gcm.Open(nil, nonce, sealed, streamAAD(purpose, ordinal))
		if e != nil {
			return fmt.Errorf("encrypted stream authentication failed")
		}
		if n == 0 {
			var extra [1]byte
			n, e := src.Read(extra[:])
			if n != 0 || e != io.EOF {
				return fmt.Errorf("trailing encrypted stream data")
			}
			return nil
		}
		if _, e = dst.Write(plain); e != nil {
			return e
		}
		total += int64(n)
	}
}
