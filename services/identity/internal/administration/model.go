// Package administration defines account metadata only. It deliberately has no
// memory, album, attachment, storage key, or impersonation capabilities.
package administration

import (
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"memoryplanet/platform/fault"
)

const MaxQuota int64 = 1 << 50
const PolicyID = "00000000-0000-0000-0000-000000000001"

type Change struct {
	Reason     string `json:"reason"`
	Blocked    bool   `json:"blocked"`
	UseDefault bool   `json:"use_default"`
	LimitBytes int64  `json:"limit_bytes"`
	ApplyToAll bool   `json:"apply_to_all"`
}

func (c Change) Validate() error {
	reason := strings.TrimSpace(c.Reason)
	if reason == "" || !utf8.ValidString(reason) || utf8.RuneCountInString(reason) > 200 ||
		strings.IndexFunc(reason, unicode.IsControl) >= 0 {
		return fault.Invalid("reason", "Укажите причину: от 1 до 200 символов.")
	}
	if c.LimitBytes < 0 || c.LimitBytes > MaxQuota {
		return fault.Invalid("limit_bytes", "Недопустимый размер хранилища.")
	}
	return nil
}

type Audit struct {
	ID                 int64     `json:"id"`
	ActorID            string    `json:"actor_id"`
	TargetID           string    `json:"target_id"`
	Action             string    `json:"action"`
	Reason             string    `json:"reason"`
	PreviousLimitBytes *int64    `json:"previous_limit_bytes"`
	LimitBytes         *int64    `json:"limit_bytes"`
	CreatedAt          time.Time `json:"created_at"`
}

type AuditPage struct {
	Items      []Audit `json:"items"`
	NextCursor int64   `json:"next_cursor,omitempty"`
}
