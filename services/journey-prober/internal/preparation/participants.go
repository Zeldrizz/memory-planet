package preparation

import (
	"context"
	"encoding/json"
	"net/url"

	"memoryplanet/journey-prober/internal/publicapi"
)

// All discovery is bounded and fails if a cursor repeats or the selected
// ordinary control accounts have an unexpectedly large unrelated dataset.
func pages(ctx context.Context, client *publicapi.Client, path string, visit func(json.RawMessage) error) error {
	query := url.Values{"limit": {"100"}}
	seen := map[string]bool{}
	for count := 0; count < 20; count++ {
		var page struct {
			Items []json.RawMessage `json:"items"`
			Next  string            `json:"next_cursor"`
		}
		if _, err := client.JSON(ctx, "GET", path+"?"+query.Encode(), nil, &page, publicapi.Call{}); err != nil {
			return err
		}
		if page.Items == nil || len(page.Items) > 100 {
			return ErrFixture
		}
		for _, row := range page.Items {
			if err := visit(row); err != nil {
				return err
			}
		}
		if page.Next == "" {
			return nil
		}
		if seen[page.Next] {
			return ErrFixture
		}
		seen[page.Next] = true
		query.Set("cursor", page.Next)
	}
	return ErrFixture
}

func friends(ctx context.Context, client *publicapi.Client, user string) (bool, error) {
	found := false
	err := pages(ctx, client, "/api/v1/friends", func(raw json.RawMessage) error {
		var row struct {
			ID string `json:"user_id"`
		}
		if json.Unmarshal(raw, &row) != nil || !validID(row.ID) {
			return ErrFixture
		}
		if row.ID == user {
			found = true
		}
		return nil
	})
	return found, err
}

func (b builder) befriend(ctx context.Context) error {
	a, err := friends(ctx, b.owner, b.reader.UserID())
	if err != nil {
		return err
	}
	other, err := friends(ctx, b.reader, b.owner.UserID())
	if err != nil {
		return err
	}
	if a || other {
		if a && other {
			return nil
		}
		return ErrFixture
	}
	handle := b.reader.CurrentUser().Handle
	if handle == "" {
		return ErrFixture
	}
	var request struct {
		ID    string `json:"id"`
		State string `json:"state"`
		User  string `json:"user_id"`
	}
	if err = b.journal.do(ctx, b.owner, "friend-request", "POST", "/api/v1/friend-requests", map[string]string{"target_handle": handle}, "", 201, &request); err != nil {
		return err
	}
	if !validID(request.ID) {
		return ErrFixture
	}
	path := "/api/v1/friend-requests/" + request.ID
	meta, err := b.reader.JSON(ctx, "GET", path, nil, &request, publicapi.Call{})
	if err != nil {
		return err
	}
	if request.State != "ACCEPTED" {
		if request.State != "PENDING" || meta.ETag == "" {
			return ErrFixture
		}
		if err = b.journal.do(ctx, b.reader, "friend-accept", "POST", path+"/accept", nil, meta.ETag, 200, &request); err != nil {
			return err
		}
	}
	a, err = friends(ctx, b.owner, b.reader.UserID())
	if err != nil {
		return err
	}
	other, err = friends(ctx, b.reader, b.owner.UserID())
	if err != nil {
		return err
	}
	if !a || !other {
		return ErrFixture
	}
	return nil
}

func (b builder) groupMember(ctx context.Context, id string) error {
	path := "/api/v1/audience-groups/" + id
	found := false
	err := pages(ctx, b.owner, path+"/members", func(raw json.RawMessage) error {
		var row struct {
			ID string `json:"user_id"`
		}
		if json.Unmarshal(raw, &row) != nil || !validID(row.ID) {
			return ErrFixture
		}
		if row.ID != b.reader.UserID() {
			return ErrFixture
		}
		found = true
		return nil
	})
	if err != nil {
		return err
	}
	if found {
		return nil
	}
	var n node
	meta, err := b.owner.JSON(ctx, "GET", path, nil, &n, publicapi.Call{})
	if err != nil {
		return err
	}
	if n.ID != id || meta.ETag == "" {
		return ErrFixture
	}
	if err = b.journal.do(ctx, b.owner, "reader-member", "PUT", path+"/members/"+b.reader.UserID(), nil, meta.ETag, 200, &n); err != nil {
		return err
	}
	if n.ID != id {
		return ErrFixture
	}
	return nil
}
