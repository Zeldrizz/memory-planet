package memory

import (
	"crypto/sha256"
	"encoding/json"
	"strings"
	"testing"
)

func TestPublicRequestFrameBindsCanonicalBodyAndVersion(t *testing.T) {
	for _, test := range []struct {
		name, frame string
		valid       bool
	}{
		{"canonical", `{"body":{"accept_location":true},"version":"old-etag"}`, true},
		{"null-body", `{"body":null,"version":""}`, true},
		{"absent-body", `{"version":""}`, false},
		{"absent-version", `{"body":{}}`, false},
		{"null-version", `{"body":{},"version":null}`, false},
		{"unknown-field", `{"body":{},"version":"","policy":10}`, false},
		{"duplicate", `{"body":{},"body":{},"version":""}`, false},
		{"trailing", `{"body":{},"version":""} {}`, false},
		{"noncanonical", `{ "body":{},"version":""}`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			digest := sha256.Sum256([]byte(test.frame))
			c := Command{PublicRequest: []byte(test.frame), Hash: digest[:]}
			if c.ValidPublicRequest() != test.valid {
				t.Fatal("incorrect public frame validation")
			}
			if test.valid {
				c.Hash = make([]byte, 32)
				if c.ValidPublicRequest() {
					t.Fatal("different request hash accepted")
				}
			}
		})
	}
}

func TestPublicRequestPrivateTextIsNotSerializedWithCommand(t *testing.T) {
	c := Command{PublicRequest: []byte(`{"body":{"caption":"private-fixture-caption"},"version":""}`)}
	raw, err := json.Marshal(c)
	if err != nil || strings.Contains(string(raw), "private-fixture-caption") {
		t.Fatal("public payload escaped into command JSON", err)
	}
}
