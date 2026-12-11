// Package memory owns the memory lifecycle and its validated commands.
package memory

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"memoryplanet/platform/fault"
)

// Optional distinguishes omitted PATCH fields from an explicit JSON null.
type Optional[T any] struct {
	Set   bool
	Value *T
}

func (o *Optional[T]) UnmarshalJSON(b []byte) error {
	o.Set = true
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.DisallowUnknownFields()
	return decoder.Decode(&o.Value)
}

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

type Input struct {
	Title         string       `json:"title"`
	Body          string       `json:"body_markdown"`
	CategoryID    string       `json:"category_id"`
	Location      *Location    `json:"location"`
	Capture       *CaptureTime `json:"capture_time"`
	TagIDs        []string     `json:"tag_ids"`
	CollectionIDs []string     `json:"collection_ids"`
}

type Patch struct {
	Title         Optional[string]      `json:"title"`
	Body          Optional[string]      `json:"body_markdown"`
	CategoryID    Optional[string]      `json:"category_id"`
	Location      Optional[Location]    `json:"location"`
	Capture       Optional[CaptureTime] `json:"capture_time"`
	TagIDs        Optional[[]string]    `json:"tag_ids"`
	CollectionIDs Optional[[]string]    `json:"collection_ids"`
}

type Record struct {
	CanEdit       bool    `json:"can_edit"`
	PreviousState string  `json:"-"`
	ID            string  `json:"id"`
	OwnerID       string  `json:"owner_id"`
	OwnerName     string  `json:"owner_name"`
	CreatedBy     *string `json:"created_by"`
	CreatorName   string  `json:"creator_name"`
	Input
	State      string            `json:"state"`
	Version    int64             `json:"version"`
	Generation int64             `json:"-"`
	CreatedAt  time.Time         `json:"created_at"`
	UpdatedAt  time.Time         `json:"updated_at"`
	PurgeAfter *time.Time        `json:"purge_after,omitempty"`
	Media      []json.RawMessage `json:"media"`
}

func (p Patch) Apply(in *Input) error {
	if p.CategoryID.Set && (p.CategoryID.Value == nil || *p.CategoryID.Value == "") {
		return fault.Invalid("category_id", "Выберите категорию доступа.")
	}
	for _, field := range []struct {
		o    Optional[string]
		to   *string
		name string
	}{
		{p.Title, &in.Title, "title"},
		{p.Body, &in.Body, "body_markdown"},
		{p.CategoryID, &in.CategoryID, "category_id"},
	} {
		if field.o.Set {
			if field.o.Value == nil {
				return fault.Invalid(field.name, "Поле не может быть null.")
			}
			*field.to = *field.o.Value
		}
	}
	if p.Location.Set {
		in.Location = p.Location.Value
	}
	if p.Capture.Set {
		in.Capture = p.Capture.Value
	}
	if p.TagIDs.Set {
		in.TagIDs = nil
		if p.TagIDs.Value != nil {
			in.TagIDs = *p.TagIDs.Value
		}
	}
	if p.CollectionIDs.Set {
		in.CollectionIDs = nil
		if p.CollectionIDs.Value != nil {
			in.CollectionIDs = *p.CollectionIDs.Value
		}
	}
	return in.Validate()
}

func (in *Input) Validate() error {
	if !utf8.ValidString(in.Title) || utf8.RuneCountInString(in.Title) > 200 {
		return fault.Invalid("title", "Заголовок: до 200 символов.")
	}
	if !utf8.ValidString(in.Body) || utf8.RuneCountInString(in.Body) > 100000 {
		return fault.Invalid("body_markdown", "Текст: до 100 000 символов.")
	}
	if in.CategoryID != "" {
		if _, e := uuid.Parse(in.CategoryID); e != nil {
			return fault.Invalid("category_id", "Некорректная категория.")
		}
	}
	for _, ids := range [][]string{in.TagIDs, in.CollectionIDs} {
		if len(ids) > 100 {
			return fault.Invalid("tags", "Слишком много связей.")
		}
		seen := map[string]bool{}
		for _, id := range ids {
			if _, e := uuid.Parse(id); e != nil || seen[id] {
				return fault.New("invalid_request")
			}
			seen[id] = true
		}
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

func (r Record) HasText() bool {
	return strings.TrimSpace(r.Title) != "" || strings.TrimSpace(r.Body) != ""
}

type Mutation struct {
	// Replayed is process-local metadata and never enters the stored/public result.
	Replayed    bool   `json:"-"`
	Pending     bool   `json:"-"`
	ID          string `json:"id"`
	OperationID string `json:"operation_id,omitempty"`
	Status      int    `json:"-"`
}

type Command struct {
	Actor, Scope, Key string
	Hash              []byte
	// PublicRequest carries the canonical HTTP body/version frame that produced
	// Hash. It is transient and never serialized into receipts or event payloads.
	PublicRequest []byte `json:"-"`
	LockUsers     []string
	// LockParticipants serializes collaboration changes without requiring every
	// related album creator to remain active when an author withdraws a record.
	LockParticipants []string
}

type Filter struct {
	ClusterCell   *GridCell `json:"cluster_cell,omitempty"`
	MediaKind     string    `json:"media_kind"`
	Bounds        *Bounds   `json:"bounds,omitempty"`
	PublishedOnly bool      `json:"published_only,omitempty"`

	Owner           string `json:"owner"`
	AuthorID        string `json:"author_id"`
	CategoryID      string `json:"category_id"`
	TagID           string `json:"tag_id"`
	CollectionID    string `json:"collection_id"`
	State           string `json:"state"`
	Query           string `json:"q"`
	From            string `json:"date_from"`
	To              string `json:"date_to"`
	WithoutLocation bool   `json:"without_location"`
	WithLocation    bool   `json:"with_location,omitempty"`
}

type Page struct {
	Items      []Summary `json:"items"`
	NextCursor string    `json:"next_cursor,omitempty"`
}

type Bounds struct {
	West  float64 `json:"west"`
	South float64 `json:"south"`
	East  float64 `json:"east"`
	North float64 `json:"north"`
}

type MapPreview struct {
	OwnerID   string `json:"owner_id"`
	AssetID   string `json:"asset_id"`
	VariantID string `json:"variant_id"`
}

type MapItem struct {
	OwnerID  string       `json:"owner_id,omitempty"`
	Grid     *GridCell    `json:"-"`
	Previews []MapPreview `json:"previews,omitempty"`
	Preview  *MapPreview  `json:"preview,omitempty"`
	Type     string       `json:"type"`
	ID       string       `json:"id,omitempty"`
	Title    string       `json:"title,omitempty"`
	Lon      float64      `json:"lon"`
	Lat      float64      `json:"lat"`
	Count    int          `json:"count"`
	Bounds   Bounds       `json:"bounds"`
	Token    string       `json:"cluster_token,omitempty"`
}
