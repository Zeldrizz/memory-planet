package identity

import (
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"memoryplanet/platform/fault"
)

var avatarPattern = regexp.MustCompile(`^(planet|star|moon|comet)-(sage|lavender|sand|ocean)$`)

type ProfileChange struct {
	Name           *string         `json:"display_name"`
	Locale         *string         `json:"locale"`
	Zone           *string         `json:"display_timezone"`
	Avatar         *string         `json:"avatar"`
	MapPreferences *MapPreferences `json:"map_preferences"`
}

// Apply validates the complete resulting profile after merging a partial edit.
func (p ProfileChange) Apply(user User) (User, error) {
	if p.Name != nil {
		user.DisplayName = strings.TrimSpace(*p.Name)
	}
	if p.Locale != nil {
		user.Locale = *p.Locale
	}
	if p.Zone != nil {
		user.Timezone = *p.Zone
	}
	if p.Avatar != nil {
		user.Avatar = *p.Avatar
	}
	if p.MapPreferences != nil {
		user.MapPreferences = *p.MapPreferences
	}
	if !avatarPattern.MatchString(user.Avatar) {
		return user, fault.Invalid("avatar", "Выберите знак профиля.")
	}
	if user.MapPreferences.Labels != "local" && user.MapPreferences.Labels != "ru" &&
		user.MapPreferences.Labels != "en" {
		return user, fault.Invalid("map_preferences.labels", "Выберите язык названий на карте.")
	}
	if !utf8.ValidString(user.DisplayName) || utf8.RuneCountInString(user.DisplayName) < 1 ||
		utf8.RuneCountInString(user.DisplayName) > 100 {
		return user, fault.Invalid("display_name", "Имя: 1–100 символов.")
	}
	if user.Locale != "ru" && user.Locale != "en" {
		return user, fault.Invalid("locale", "Поддерживаются ru и en.")
	}
	if _, err := time.LoadLocation(
		user.Timezone,
	); err != nil || user.Timezone == "Local" ||
		user.Timezone == "" {
		return user, fault.Invalid("display_timezone", "Укажите IANA timezone.")
	}
	return user, nil
}
