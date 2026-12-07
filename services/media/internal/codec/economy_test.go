package codec

import (
	"bytes"
	"encoding/binary"
	"image"
	"image/png"
	"os"
	"path/filepath"
	"testing"
)

func TestEconomyDoesNotDiscardAPNGFrames(t *testing.T) {
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal(err)
	}
	still := encoded.Bytes()
	path := filepath.Join(t.TempDir(), "image.png")
	if err := os.WriteFile(path, still, 0600); err != nil {
		t.Fatal(err)
	}
	if !staticPNG(path) {
		t.Fatal("static PNG rejected")
	}
	chunk := make([]byte, 20)
	binary.BigEndian.PutUint32(chunk, 8)
	copy(chunk[4:], "acTL")
	for name, data := range map[string][]byte{
		"animated":  append(append(append([]byte{}, still[:33]...), chunk...), still[33:]...),
		"truncated": still[:len(still)-2],
		"not-png":   []byte("image"),
		"trailing":  append(append([]byte{}, still...), 0),
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			if staticPNG(path) {
				t.Fatal("unsafe source marked replaceable")
			}
		})
	}
}
