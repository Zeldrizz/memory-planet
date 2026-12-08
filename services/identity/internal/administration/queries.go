package administration

import (
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"memoryplanet/platform/fault"
)

const PageLimit = 50

type AccountQuery struct {
	Text, Status, After string
	Cutoff              time.Time
}

func (q AccountQuery) Validate() error {
	if !utf8.ValidString(q.Text) || utf8.RuneCountInString(q.Text) > 200 || strings.TrimSpace(q.Text) != q.Text ||
		strings.IndexFunc(q.Text, unicode.IsControl) >= 0 || q.Cutoff.IsZero() {
		return fault.New("invalid_request")
	}
	switch q.Status {
	case "", "active", "blocked", "pending", "deleted":
	default:
		return fault.New("invalid_request")
	}
	if q.After != "" && !canonicalUUID(q.After) {
		return fault.New("invalid_cursor")
	}
	return nil
}

type AuditQuery struct {
	Cutoff time.Time
	Before time.Time
	ID     string
}

func (q AuditQuery) Validate() error {
	if q.Cutoff.IsZero() {
		return fault.New("invalid_request")
	}
	if q.Before.IsZero() {
		if q.ID != "" {
			return fault.New("invalid_cursor")
		}
	} else if q.Before.After(q.Cutoff) || !canonicalUUID(q.ID) {
		return fault.New("invalid_cursor")
	}
	return nil
}

// The immutable UUID is stored in the audit row and retained on relocation.
func (a Audit) SeekKey() string {
	return a.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + a.ID
}

func AuditSeek(cutoff time.Time, key string) (AuditQuery, error) {
	q := AuditQuery{Cutoff: cutoff}
	if key != "" {
		parts := strings.Split(key, "|")
		if len(parts) != 2 {
			return AuditQuery{}, fault.New("invalid_cursor")
		}
		var err error
		q.Before, err = time.Parse(time.RFC3339Nano, parts[0])
		if err != nil {
			return AuditQuery{}, fault.New("invalid_cursor")
		}
		q.ID = parts[1]
	}
	return q, q.Validate()
}

func canonicalUUID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}
