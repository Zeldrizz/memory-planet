package scenario

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"time"

	"memoryplanet/journey-prober/internal/pending"
	"memoryplanet/journey-prober/internal/publicapi"
	"memoryplanet/platform/journey"
)

// Reconcile only closes old work. It never reruns a failed measured action.
// A closed plan stays durable until its outcome has been consumed and Release
// is called, so a crash between cleanup and calendar accounting loses no intent.
func (m *Mutations) Reconcile(ctx context.Context, which journey.Scenario) (*pending.Plan, error) {
	lock := m.locks[which]
	if lock == nil {
		return nil, ErrScenario
	}
	if !lock.TryLock() {
		return nil, pending.ErrPending
	}
	defer lock.Unlock()
	p, err := m.state.Load(which)
	if err != nil || p == nil {
		return p, err
	}
	if p.Closed {
		return p, nil
	}
	if err = m.owner.Authenticate(ctx); err != nil {
		return p, err
	}
	if which == journey.Access {
		err = m.closeAccess(ctx, p)
	} else {
		err = m.closeMemory(ctx, p)
	}
	if err != nil {
		return p, err
	}
	if p.Outcome == nil {
		p.Outcome = &pending.Outcome{Finished: m.now().UTC()}
	}
	p.Closed = true
	if err = m.state.Save(p); err != nil {
		return p, err
	}
	return p, nil
}

func (m *Mutations) cleanupCommand(p *pending.Plan, kind, etag string) error {
	if p.Cleanup.Kind == kind && p.Cleanup.ETag == etag && m.now().Before(p.Cleanup.Issued.Add(24*time.Hour)) {
		return nil
	}
	p.Cleanup = pending.Cleanup{Kind: kind, ETag: etag, Ordinal: p.Cleanup.Ordinal + 1, Issued: m.now().UTC()}
	if p.Cleanup.Ordinal == 0 {
		return pending.ErrState
	}
	return m.state.Save(p)
}
func cleanupKey(p pending.Plan) string {
	return p.Key(fmt.Sprintf("cleanup:%s:%d", p.Cleanup.Kind, p.Cleanup.Ordinal))
}

func (m *Mutations) closeAccess(ctx context.Context, p *pending.Plan) error {
	if err := m.reader.Authenticate(ctx); err != nil {
		return err
	}
	if err := m.accessRecord(ctx, m.owner); err != nil {
		return err
	}
	if p.Cleanup.OperationID == "" {
		_, etag, err := m.category(ctx)
		if err != nil {
			return err
		}
		if err = m.cleanupCommand(p, "revoke", etag); err != nil {
			return err
		}
		// Even an already-empty grant replacement advances the category version.
		// A delayed old grant has a stale If-Match and cannot reopen it afterwards.
		op, err := m.setGrants(ctx, []string{}, cleanupKey(*p), p.Cleanup.ETag)
		if err != nil {
			return err
		}
		p.Cleanup.OperationID = op.ID
		if err = m.state.Save(p); err != nil {
			return err
		}
	}
	if err := m.savedOperation(ctx, p.Cleanup.OperationID); err != nil {
		return err
	}
	c, _, err := m.category(ctx)
	if err != nil {
		return err
	}
	if len(c.Groups) != 0 {
		return ErrResponse
	}
	_, err = m.reader.JSON(ctx, "GET", m.memoryPath(m.fixture.AccessRecord.ID), nil, nil, publicapi.Call{Want: []int{404}})
	return err
}
func (m *Mutations) savedOperation(ctx context.Context, id string) error {
	var op operation
	if _, err := m.owner.JSON(ctx, "GET", "/api/v1/operations/"+id+"?owner=memories", nil, &op, publicapi.Call{}); err != nil {
		return err
	}
	if op.ID != id {
		return ErrResponse
	}
	var polls uint32
	return m.waitOperation(ctx, op, &polls)
}

func (m *Mutations) closeMemory(ctx context.Context, p *pending.Plan) error {
	if _, err := m.draft(*p); err != nil {
		return err
	}
	if p.MemoryID == "" {
		if m.now().Before(p.Created.Add(24 * time.Hour)) {
			// The exact frozen admission resolves an unknown response while the server
			// still retains its receipt. A failure remains a failed interval.
			if err := m.create(ctx, p); err != nil {
				return err
			}
		} else {
			// An expired key must not create another record. Find only this nonce,
			// account and reserved tag; ambiguous or incomplete searches fail closed.
			found, err := m.find(ctx, *p, []string{"", "draft", "trashed"})
			if err != nil {
				return err
			}
			if found != nil {
				p.MemoryID = found.ID
				if err = m.state.Save(p); err != nil {
					return err
				}
			} else {
				return m.quotaRestored(ctx, *p)
			}
		}
	}
	if p.Cleanup.OperationID != "" {
		if err := m.savedOperation(ctx, p.Cleanup.OperationID); err != nil {
			return err
		}
	}
	var card memoryCard
	meta, err := m.owner.JSON(ctx, "GET", m.memoryPath(p.MemoryID), nil, &card, publicapi.Call{})
	// A normal-card404 is an expected lifecycle state, not a memory JSON body.
	// Let the client classify the problem response before attempting to decode
	// it as a card (the server uses application/problem+json for errors).
	var failure *publicapi.Error
	if err != nil && !(errors.As(err, &failure) && failure.Kind == publicapi.Status && failure.Status == 404) {
		return err
	}
	if meta.Status == 200 {
		if !m.validCard(card, *p) || card.State != "DRAFT" && card.State != "PUBLISHED" || meta.ETag == "" {
			return ErrResponse
		}
		if err = m.cleanupCommand(p, "trash", meta.ETag); err != nil {
			return err
		}
		if _, err = m.owner.JSON(ctx, "DELETE", m.memoryPath(p.MemoryID), nil, nil, publicapi.Call{Key: cleanupKey(*p), ETag: p.Cleanup.ETag, Want: []int{200, 202}}); err != nil {
			return err
		}
	}
	trash, err := m.find(ctx, *p, []string{"trashed"})
	if err != nil {
		return err
	}
	if trash != nil {
		if trash.ID != p.MemoryID || trash.State != "TRASHED" || trash.Version < 1 {
			return ErrResponse
		}
		etag := fmt.Sprintf(`"memory:%s:%d"`, trash.ID, trash.Version)
		if err = m.cleanupCommand(p, "purge", etag); err != nil {
			return err
		}
		var op operation
		if _, err = m.owner.JSON(ctx, "POST", "/api/v1/memories/"+p.MemoryID+"/purge?owner_id="+m.fixture.OwnerID, map[string]bool{"confirm": true}, &op, publicapi.Call{Key: cleanupKey(*p), ETag: p.Cleanup.ETag, Want: []int{202}}); err != nil {
			return err
		}
		if !op.valid() {
			return ErrResponse
		}
		p.Cleanup.OperationID = op.ID
		if err = m.state.Save(p); err != nil {
			return err
		}
		if err = m.savedOperation(ctx, op.ID); err != nil {
			return err
		}
		// Check again on the next background pass; a receipt alone does not prove
		// the containing record or its physical files have actually disappeared.
		return pending.ErrPending
	}
	if _, err = m.owner.JSON(ctx, "GET", m.memoryPath(p.MemoryID), nil, nil, publicapi.Call{Want: []int{404}}); err != nil {
		return err
	}
	return m.quotaRestored(ctx, *p)
}
func (m *Mutations) quotaRestored(ctx context.Context, p pending.Plan) error {
	if p.Quota == nil {
		return nil
	}
	quota, err := m.quota(ctx)
	if err != nil {
		return err
	}
	if quota != *p.Quota {
		return pending.ErrPending
	}
	return nil
}

func (m *Mutations) find(ctx context.Context, p pending.Plan, states []string) (*summary, error) {
	matches := map[string]summary{}
	for _, state := range states {
		query := url.Values{"owner": {"me"}, "author_id": {m.fixture.OwnerID}, "tag_id": {m.fixture.TagID}, "q": {p.Nonce}, "limit": {"100"}}
		if state != "" {
			query.Set("state", state)
		}
		seen := map[string]bool{}
		for pages := 0; pages < 20; pages++ {
			var page struct {
				Items []summary `json:"items"`
				Next  string    `json:"next_cursor"`
			}
			if _, err := m.owner.JSON(ctx, "GET", "/api/v1/memories?"+query.Encode(), nil, &page, publicapi.Call{}); err != nil {
				return nil, err
			}
			if page.Items == nil || len(page.Items) > 100 {
				return nil, ErrResponse
			}
			for _, row := range page.Items {
				if row.Title != m.title(p) {
					continue
				}
				if row.Owner != m.fixture.OwnerID || !validID(row.ID) || row.Version < 1 || p.MemoryID != "" && p.MemoryID != row.ID {
					return nil, ErrResponse
				}
				matches[row.ID] = row
				if len(matches) > 1 {
					return nil, ErrResponse
				}
			}
			if page.Next == "" {
				break
			}
			if seen[page.Next] || pages == 19 {
				return nil, ErrResponse
			}
			seen[page.Next] = true
			query.Set("cursor", page.Next)
		}
	}
	for _, row := range matches {
		return &row, nil
	}
	return nil, nil
}
