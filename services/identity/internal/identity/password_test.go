package identity

import (
	"strings"
	"testing"
)

func TestPasswordRoundTripAndWrongSecret(t *testing.T) {
	p := "мой длинный пароль 2026 🪐"
	h, err := HashPassword(p)
	if err != nil {
		t.Fatal(err)
	}
	if !CheckPassword(p, h) || CheckPassword(p+"x", h) {
		t.Fatal("password verification contract")
	}
	if CheckPassword(p, strings.Replace(h, "m=65536", "m=4294967295", 1)) {
		t.Fatal("unbounded KDF parameters accepted")
	}
}

func TestPasswordDoesNotTruncate(t *testing.T) {
	if ValidatePassword(strings.Repeat("界", 128)) != nil {
		t.Fatal("valid Unicode password rejected")
	}
	if ValidatePassword(strings.Repeat("界", 129)) == nil {
		t.Fatal("overlong password accepted")
	}
	if ValidatePassword("short") == nil {
		t.Fatal("short password accepted")
	}
}

func TestEmailNormalizationDoesNotRewriteProviderAliases(t *testing.T) {
	got, err := NormalizeEmail("  A.B+travel@Example.com  ")
	if err != nil || got != "a.b+travel@example.com" {
		t.Fatalf("normalization: %q %v", got, err)
	}
	if _, err := NormalizeEmail("Name <a@example.com>"); err == nil {
		t.Fatal("display name accepted as login")
	}
}
