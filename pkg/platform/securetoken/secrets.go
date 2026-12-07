// Package security provides narrowly scoped cryptographic formats for opaque tokens.
package securetoken

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

func Token() (string, []byte, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", nil, err
	}
	t := base64.RawURLEncoding.EncodeToString(b)
	return t, Hash(t), nil
}

func Hash(value string) []byte    { sum := sha256.Sum256([]byte(value)); return sum[:] }
func HexHash(value []byte) string { sum := sha256.Sum256(value); return hex.EncodeToString(sum[:]) }

type Keyring struct {
	Current string
	Keys    map[string][]byte
}

func (k Keyring) Key(id string) ([]byte, error) {
	key, ok := k.Keys[id]
	if !ok || len(key) != 32 {
		return nil, fmt.Errorf("unavailable encryption key")
	}
	return key, nil
}

func (k Keyring) Seal(plaintext []byte, purpose string) ([]byte, error) {
	key, err := k.Key(k.Current)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err = rand.Read(nonce); err != nil {
		return nil, err
	}
	return gcm.Seal(nonce, nonce, plaintext, []byte(purpose)), nil
}

func (k Keyring) Open(id string, sealed []byte, purpose string) ([]byte, error) {
	key, err := k.Key(id)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if len(sealed) < gcm.NonceSize() {
		return nil, fmt.Errorf("invalid ciphertext")
	}
	return gcm.Open(nil, sealed[:gcm.NonceSize()], sealed[gcm.NonceSize():], []byte(purpose))
}

func (k Keyring) MAC(id, domain, value string) (string, error) {
	key, err := k.Key(id)
	if err != nil {
		return "", err
	}
	m := hmac.New(sha256.New, key)
	m.Write([]byte(domain))
	m.Write([]byte{0})
	m.Write([]byte(value))
	return base64.RawURLEncoding.EncodeToString(m.Sum(nil)), nil
}

func Equal(a, b string) bool { return hmac.Equal([]byte(a), []byte(b)) }

type Cursor struct {
	Actor     string    `json:"actor"`
	Filter    string    `json:"filter"`
	CreatedAt time.Time `json:"created_at"`
	ID        string    `json:"id"`
	Cutoff    time.Time `json:"cutoff"`
	ExpiresAt time.Time `json:"expires_at"`
}

func (k Keyring) EncodeCursor(c Cursor) (string, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	encoded := base64.RawURLEncoding.EncodeToString(b)
	mac, err := k.MAC(k.Current, "memory-planet/cursor/v1", encoded)
	if err != nil {
		return "", err
	}
	token := k.Current + "." + encoded + "." + mac
	if len(token) > 8192 {
		return "", fmt.Errorf("cursor payload exceeds limit")
	}
	return token, nil
}

func (k Keyring) decodeCursor(value, actor string, now time.Time, maxBytes int) (Cursor, error) {
	var c Cursor
	if len(value) > maxBytes {
		return c, fmt.Errorf("invalid cursor")
	}
	parts := strings.Split(value, ".")
	if len(parts) != 3 {
		return c, fmt.Errorf("invalid cursor")
	}
	mac, err := k.MAC(parts[0], "memory-planet/cursor/v1", parts[1])
	if err != nil || !Equal(mac, parts[2]) {
		return c, fmt.Errorf("invalid cursor")
	}
	b, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return c, fmt.Errorf("invalid cursor")
	}
	if err = json.Unmarshal(b, &c); err != nil || c.Actor != actor || !now.Before(c.ExpiresAt) {
		return Cursor{}, fmt.Errorf("invalid cursor")
	}
	return c, nil
}

func (k Keyring) DecodeCursor(value, actor, filter string, now time.Time) (Cursor, error) {
	c, e := k.decodeCursor(value, actor, now, 2048)
	if e != nil || c.Filter != filter {
		return Cursor{}, fmt.Errorf("invalid cursor")
	}
	return c, nil
}

func (k Keyring) DecodeScopedCursor(value, actor, prefix string, now time.Time) (Cursor, error) {
	c, e := k.decodeCursor(value, actor, now, 8192)
	if e != nil || prefix == "" || !strings.HasPrefix(c.Filter, prefix) {
		return Cursor{}, fmt.Errorf("invalid cursor")
	}
	return c, nil
}
