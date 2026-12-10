package witness

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPrivateJSONSupportsReadOnlySecretProjection(t *testing.T) {
	directory := t.TempDir()
	target := filepath.Join(directory, "versioned.json")
	if err := os.WriteFile(target, []byte(`{"access_key":"fixture","secret_key":"fixture"}`), 0440); err != nil {
		t.Fatal(err)
	}
	projection := filepath.Join(directory, "credentials.json")
	if err := os.Symlink(target, projection); err != nil {
		t.Fatal(err)
	}
	var keys credentials
	if err := privateJSON(projection, &keys); err != nil || keys.AccessKey != "fixture" {
		t.Fatal("read-only Secret projection rejected", err)
	}
	if err := os.Chmod(target, 0644); err != nil {
		t.Fatal(err)
	}
	if err := privateJSON(projection, &keys); err == nil {
		t.Fatal("world-readable credentials accepted")
	}
	if err := os.Chmod(target, 0660); err != nil {
		t.Fatal(err)
	}
	if err := privateJSON(projection, &keys); err == nil {
		t.Fatal("group-writable credentials accepted")
	}
}
