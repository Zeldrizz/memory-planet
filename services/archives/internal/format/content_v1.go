package format

// Version-one portable metadata validation is frozen with the format. The
// receiving Memories service independently validates every creation command.
import (
	"math"
	"time"
	"unicode/utf8"

	"memoryplanet/platform/fault"
)

type Location struct {
	Lon      float64 `json:"lon"`
	Lat      float64 `json:"lat"`
	Accuracy *int    `json:"accuracy_m,omitempty"`
	Source   string  `json:"source"`
	Label    string  `json:"place_label,omitempty"`
}

type CaptureTime struct {
	Local     string `json:"local,omitempty"`
	UTC       string `json:"utc,omitempty"`
	Timezone  string `json:"timezone,omitempty"`
	Status    string `json:"timezone_status"`
	Offset    *int   `json:"offset_minutes,omitempty"`
	Precision string `json:"precision"`
	Source    string `json:"source,omitempty"`
}

type memoryFields struct {
	Title, Body string
	Location    *Location
	Capture     *CaptureTime
}

func (in *memoryFields) Validate() error {
	if !utf8.ValidString(in.Title) || utf8.RuneCountInString(in.Title) > 200 {
		return fault.Invalid("title", "Заголовок: до 200 символов.")
	}
	if !utf8.ValidString(in.Body) || utf8.RuneCountInString(in.Body) > 100000 {
		return fault.Invalid("body_markdown", "Текст: до 100 000 символов.")
	}
	if l := in.Location; l != nil {
		if math.IsNaN(l.Lon) || math.IsNaN(l.Lat) || math.IsInf(l.Lon, 0) || math.IsInf(l.Lat, 0) ||
			l.Lon < -180 ||
			l.Lon > 180 ||
			l.Lat < -90 ||
			l.Lat > 90 {
			return fault.Invalid("location", "Координаты вне диапазона.")
		}
		switch l.Source {
		case "MANUAL", "EXIF_ACCEPTED", "SEARCH_ACCEPTED", "DEVICE_ACCEPTED":
		default:
			return fault.Invalid("location.source", "Укажите источник выбранной точки.")
		}
		if l.Accuracy != nil && (*l.Accuracy < 0 || *l.Accuracy > 20000000) {
			return fault.Invalid("accuracy_m", "Некорректная точность.")
		}
		if utf8.RuneCountInString(l.Label) > 500 {
			return fault.Invalid("place_label", "Название места: до 500 символов.")
		}
	}
	if c := in.Capture; c != nil {
		return c.Validate()
	}
	return nil
}

func (c *CaptureTime) Validate() error {
	if c.Source == "" {
		c.Source = "MANUAL"
	}
	if c.Source != "MANUAL" && c.Source != "EXIF_ACCEPTED" && c.Source != "IMPORT" {
		return fault.New("invalid_request")
	}
	switch c.Precision {
	case "INSTANT", "DAY", "MONTH", "YEAR", "UNKNOWN":
	default:
		return fault.Invalid("capture_time.precision", "Неизвестная точность даты.")
	}
	if c.Local == "" {
		return fault.Invalid("capture_time.local", "Укажите локальную дату.")
	}
	// A wall-clock timestamp is parsed without silently assigning the server timezone.
	t, e := time.Parse("2006-01-02T15:04:05", c.Local)
	if e != nil {
		return fault.Invalid("capture_time.local", "Ожидается YYYY-MM-DDTHH:MM:SS.")
	}
	switch c.Status {
	case "UNKNOWN":
		c.UTC = ""
		c.Timezone = ""
		c.Offset = nil
	case "KNOWN_ZONE":
		zone, e := time.LoadLocation(c.Timezone)
		if e != nil || c.Timezone == "Local" {
			return fault.Invalid("capture_time.timezone", "Неизвестная IANA timezone.")
		}
		wall, e := time.ParseInLocation("2006-01-02T15:04:05", c.Local, zone)
		if e != nil || wall.Format("2006-01-02T15:04:05") != c.Local {
			return fault.Invalid("capture_time.local", "Это время отсутствует в выбранной зоне.")
		}
		// Ambiguous autumn clock changes require an explicit offset rather than guessing.
		for _, d := range []time.Duration{-2 * time.Hour, -time.Hour, -30 * time.Minute, 30 * time.Minute, time.Hour, 2 * time.Hour} {
			if wall.Add(d).Format("2006-01-02T15:04:05") == c.Local {
				return fault.Invalid(
					"capture_time.timezone",
					"Неоднозначное время: укажите явное UTC-смещение.",
				)
			}
		}
		c.UTC = wall.UTC().Format(time.RFC3339)
		_, off := wall.Zone()
		offset := off / 60
		c.Offset = &offset
	case "KNOWN_OFFSET":
		if c.Offset == nil || *c.Offset < -840 || *c.Offset > 840 {
			return fault.Invalid("capture_time.offset_minutes", "Укажите UTC-смещение от −840 до 840 минут.")
		}
		c.UTC = t.Add(-time.Duration(*c.Offset) * time.Minute).Format(time.RFC3339)
		c.Timezone = ""
	default:
		return fault.Invalid("capture_time.timezone_status", "Укажите известную зону, смещение или UNKNOWN.")
	}
	return nil
}
