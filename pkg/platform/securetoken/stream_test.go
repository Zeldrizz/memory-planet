package securetoken

import (
	"bytes"
	"testing"
)

func TestEncryptedStreamIntegrity(t *testing.T) {
	key := make([]byte, 32)
	original := bytes.Repeat([]byte("memory"), 500000)
	var encrypted bytes.Buffer
	if e := EncryptStream(&encrypted, bytes.NewReader(original), key, "backup/file"); e != nil {
		t.Fatal(e)
	}
	var restored bytes.Buffer
	if e := DecryptStream(
		&restored,
		bytes.NewReader(encrypted.Bytes()),
		key,
		"backup/file",
		int64(len(original)),
	); e != nil ||
		!bytes.Equal(restored.Bytes(), original) {
		t.Fatal("roundtrip", e)
	}
	for _, tc := range []struct {
		name, purpose string
		data          []byte
		limit         int64
	}{
		{"truncated", "backup/file", encrypted.Bytes()[:encrypted.Len()-1], int64(len(original))},
		{"wrong path", "backup/other", encrypted.Bytes(), int64(len(original))},
		{"too large", "backup/file", encrypted.Bytes(), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if e := DecryptStream(
				&bytes.Buffer{},
				bytes.NewReader(tc.data),
				key,
				tc.purpose,
				tc.limit,
			); e == nil {
				t.Fatal("invalid stream accepted")
			}
		})
	}
	tampered := bytes.Clone(encrypted.Bytes())
	tampered[30] ^= 1
	if e := DecryptStream(
		&bytes.Buffer{},
		bytes.NewReader(tampered),
		key,
		"backup/file",
		int64(len(original)),
	); e == nil {
		t.Fatal("tamper accepted")
	}
}
