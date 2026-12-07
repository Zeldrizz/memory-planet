// Package identity contains identity policy, without transport or database dependencies.
package identity

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/crypto/argon2"
	"memoryplanet/platform/fault"
)

const (
	passwordMemory     uint32 = 64 * 1024
	passwordIterations uint32 = 3
	passwordThreads    uint8  = 1
)

func ValidatePassword(password string) error {
	if !utf8.ValidString(password) || len(password) > 1024 || utf8.RuneCountInString(password) < 15 ||
		utf8.RuneCountInString(password) > 128 {
		return fault.Invalid("password", "Use 15–128 characters (at most 1024 UTF-8 bytes).")
	}
	return nil
}

func HashPassword(password string) (string, error) {
	if err := ValidatePassword(password); err != nil {
		return "", err
	}
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("password salt: %w", err)
	}
	hash := argon2.IDKey([]byte(password), salt, passwordIterations, passwordMemory, passwordThreads, 32)
	return fmt.Sprintf(
		"$argon2id$v=19$m=%d,t=%d,p=%d$%s$%s",
		passwordMemory,
		passwordIterations,
		passwordThreads,
		base64.RawStdEncoding.EncodeToString(salt),
		base64.RawStdEncoding.EncodeToString(hash),
	), nil
}

func CheckPassword(password, phc string) bool {
	// Bound both untrusted input and stored parameters before allocating KDF memory.
	if !utf8.ValidString(password) || len(password) > 1024 {
		return false
	}
	parts := strings.Split(phc, "$")
	if len(parts) != 6 || parts[1] != "argon2id" || parts[2] != "v=19" {
		return false
	}
	params := strings.Split(parts[3], ",")
	if len(params) != 3 {
		return false
	}
	read := func(value, prefix string) (uint64, error) {
		if !strings.HasPrefix(value, prefix) {
			return 0, fmt.Errorf("parameter")
		}
		return strconv.ParseUint(strings.TrimPrefix(value, prefix), 10, 32)
	}
	m, err := read(params[0], "m=")
	if err != nil || m < 19456 || m > 262144 {
		return false
	}
	t, err := read(params[1], "t=")
	if err != nil || t < 2 || t > 10 {
		return false
	}
	p, err := read(params[2], "p=")
	if err != nil || p < 1 || p > 8 {
		return false
	}
	salt, err := base64.RawStdEncoding.DecodeString(parts[4])
	if err != nil || len(salt) < 16 || len(salt) > 64 {
		return false
	}
	expected, err := base64.RawStdEncoding.DecodeString(parts[5])
	if err != nil || len(expected) != 32 {
		return false
	}
	actual := argon2.IDKey([]byte(password), salt, uint32(t), uint32(m), uint8(p), 32)
	return subtle.ConstantTimeCompare(actual, expected) == 1
}
