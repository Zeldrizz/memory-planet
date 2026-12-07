package privacy

import (
	"bytes"
	"encoding/json"
	"errors"
	"regexp"
	"strings"

	"github.com/google/uuid"
)

func validID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}
func validHash(value string) bool {
	return len(value) == 64 && strings.Trim(value, "0123456789abcdef") == ""
}

// Validate checks transport integrity, not the meaning of an owner's actions.
func (m Manifest) Validate() error {
	if m.Items == nil || m.Count != len(m.Items) || !validHash(m.Digest) {
		return errors.New("invalid journal manifest")
	}
	seen := map[string]bool{}
	for _, item := range m.Items {
		if !validID(item.ID) || !validHash(item.Reference) || seen[item.ID] {
			return errors.New("invalid journal receipt")
		}
		seen[item.ID] = true
	}
	encoded, err := json.Marshal(m.Items)
	if err != nil || HexHash(encoded) != m.Digest {
		return errors.New("journal manifest digest mismatch")
	}
	return nil
}

var actionName = regexp.MustCompile(`^[A-Z][A-Z_]{0,63}$`)

func (i Intent) Validate(schema int) error {
	if !validID(i.ID) || !validID(i.OwnerID) || i.CreatedAt.IsZero() || !actionName.MatchString(i.Action) {
		return errors.New("invalid privacy intent identity")
	}
	target := bytes.TrimSpace(i.Targets)
	if len(target) == 0 || target[0] != '{' || !json.Valid(target) {
		return errors.New("privacy targets must be an object")
	}
	if schema == 2 && (!ProducerAllowed(i.Producer) || i.Generation < 1) {
		return errors.New("invalid privacy producer or generation")
	}
	if schema == 0 && (i.Producer != "" || i.Generation != 0) {
		return errors.New("invalid legacy privacy intent")
	}
	if schema != 0 && schema != 2 {
		return errors.New("unsupported privacy schema")
	}
	return nil
}
