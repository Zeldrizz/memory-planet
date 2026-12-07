// Package library defines the owner's reusable organization and audience objects.
package library

import (
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"memoryplanet/platform/fault"
)

type Kind string

const (
	Category   Kind = "category"
	Group      Kind = "group"
	Tag        Kind = "tag"
	Collection Kind = "collection"
)

// Member grants only album access; account and billing ownership never move.
type Member struct {
	UserID string `json:"user_id"`
	Role   string `json:"role"`
}

type Input struct {
	Members          []Member `json:"members"`
	Collaborative    bool     `json:"collaborative"`
	ShareWithFriends bool     `json:"share_with_friends"`
	CategoryID       string   `json:"category_id"`
	Name             string   `json:"name"`
	Title            string   `json:"title"`
	Description      string   `json:"description"`
}

func (in *Input) Validate(kind Kind) error {
	if len(in.Members) > 0 && (kind != Collection || in.ShareWithFriends || in.CategoryID != "") {
		return fault.New("invalid_request")
	}
	seen := map[string]bool{}
	for i := range in.Members {
		member := &in.Members[i]
		id, err := uuid.Parse(member.UserID)
		if err != nil || id == uuid.Nil || id.String() != member.UserID || seen[member.UserID] {
			return fault.New("invalid_request")
		}
		seen[member.UserID] = true
		if member.Role == "" {
			member.Role = "viewer"
		}
		if member.Role != "viewer" && member.Role != "editor" {
			return fault.New("invalid_request")
		}
	}
	slices.SortFunc(in.Members, func(a, b Member) int { return strings.Compare(a.UserID, b.UserID) })
	if kind != Collection && in.Collaborative {
		return fault.New("invalid_request")
	}
	if kind == Collection && !in.ShareWithFriends && in.CategoryID == "" {
		in.Collaborative = false
	}
	if in.CategoryID != "" {
		if _, err := uuid.Parse(in.CategoryID); err != nil {
			return fault.Invalid("category_id", "Выберите категорию доступа.")
		}
	}
	if (in.ShareWithFriends && in.CategoryID != "") || (kind != Collection && (in.ShareWithFriends || in.CategoryID != "")) {
		return fault.New("invalid_request")
	}
	if kind == Collection {
		in.Name = in.Title
	}
	in.Name = strings.TrimSpace(in.Name)
	limit := 100
	if kind == Collection {
		limit = 200
	}
	if !utf8.ValidString(in.Name) || utf8.RuneCountInString(in.Name) < 1 ||
		utf8.RuneCountInString(in.Name) > limit {
		return fault.Invalid("name", "Укажите название допустимой длины.")
	}
	if !utf8.ValidString(in.Description) || utf8.RuneCountInString(in.Description) > 2000 {
		return fault.Invalid("description", "Описание: до 2000 символов.")
	}
	return nil
}

type Node struct {
	Members          []Member `json:"members,omitempty"`
	Collaborative    bool     `json:"collaborative,omitempty"`
	CanEdit          bool     `json:"can_edit,omitempty"`
	OwnerID          string   `json:"owner_id,omitempty"`
	OwnerName        string   `json:"owner_name,omitempty"`
	ShareWithFriends bool     `json:"share_with_friends,omitempty"`
	CategoryID       string   `json:"category_id,omitempty"`
	ID               string   `json:"id"`
	Name             string   `json:"name"`
	Title            string   `json:"title,omitempty"`
	Description      string   `json:"description"`
	Version          int64    `json:"version"`
	Private          bool     `json:"is_private_system"`
	GroupIDs         []string `json:"group_ids"`
	Count            int64    `json:"memory_count"`
}

func ValidateIDs(ids []string) error {
	if len(ids) > 100 {
		return fault.New("invalid_request")
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if _, e := uuid.Parse(id); e != nil || seen[id] {
			return fault.New("invalid_request")
		}
		seen[id] = true
	}
	return nil
}
