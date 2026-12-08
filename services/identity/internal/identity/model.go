package identity

import (
	"net/mail"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"memoryplanet/platform/fault"
)

var handlePattern = regexp.MustCompile(`^[a-z0-9_]{3,32}$`)

type MapPreferences struct {
	Simplified   bool   `json:"simplified"`
	Labels       string `json:"labels"`
	RememberView bool   `json:"remember_view"`
}

type User struct {
	IsAdmin        bool           `json:"is_admin"`
	Blocked        bool           `json:"-"`
	Avatar         string         `json:"avatar"`
	MapPreferences MapPreferences `json:"map_preferences"`

	ID          string    `json:"id"`
	Email       string    `json:"email,omitempty"`
	Handle      string    `json:"handle"`
	DisplayName string    `json:"display_name"`
	Locale      string    `json:"locale"`
	Timezone    string    `json:"display_timezone"`
	State       string    `json:"state,omitempty"`
	Version     int64     `json:"version"`
	AuthVersion int64     `json:"-"`
	CreatedAt   time.Time `json:"created_at"`
}

type Registration struct {
	// ID is assigned by the service before creating its owner-bound mail token.
	ID          string `json:"-"`
	Locale      string `json:"locale"`
	Email       string `json:"email"`
	Handle      string `json:"handle"`
	DisplayName string `json:"display_name"`
	Password    string `json:"password"`
}

func (r *Registration) Normalize() error {
	if r.Locale == "" {
		r.Locale = "ru"
	}
	if r.Locale != "ru" && r.Locale != "en" {
		return fault.Invalid("locale", "Supported locales: ru, en.")
	}
	email, err := NormalizeEmail(r.Email)
	if err != nil {
		return err
	}
	r.Email = email
	r.Handle = strings.ToLower(strings.TrimSpace(r.Handle))
	if !handlePattern.MatchString(r.Handle) {
		return fault.Invalid("handle", "Use 3–32 lowercase letters, digits or underscores.")
	}
	r.DisplayName = strings.TrimSpace(r.DisplayName)
	if !utf8.ValidString(r.DisplayName) || utf8.RuneCountInString(r.DisplayName) < 1 ||
		utf8.RuneCountInString(r.DisplayName) > 100 {
		return fault.Invalid("display_name", "Use 1–100 characters.")
	}
	return ValidatePassword(r.Password)
}

func NormalizeEmail(input string) (string, error) {
	value := strings.ToLower(strings.TrimSpace(input))
	if len(value) > 254 || strings.ContainsAny(value, "\r\n") {
		return "", fault.Invalid("email", "Enter a valid email address.")
	}
	address, err := mail.ParseAddress(value)
	if err != nil || address.Address != value || !strings.Contains(value, "@") {
		return "", fault.Invalid("email", "Enter a valid email address.")
	}
	return value, nil
}

func ValidHandle(value string) bool { return handlePattern.MatchString(value) }

type Session struct {
	ID                string
	User              User
	CSRFKeyID         string
	IdleExpiresAt     time.Time
	AbsoluteExpiresAt time.Time
}
