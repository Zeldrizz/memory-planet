package scenario

import (
	"context"
	"time"

	"memoryplanet/journey-prober/internal/pending"
	"memoryplanet/journey-prober/internal/publicapi"
)

type operation struct {
	ID        string `json:"operation_id"`
	Owner     string `json:"owner"`
	State     string `json:"privacy_state"`
	Effective *bool  `json:"effective"`
}

func (o operation) valid() bool {
	return validID(o.ID) && o.Owner == "memories" && o.Effective != nil && *o.Effective && (o.State == "DURABLE" || o.State == "APPLIED_PENDING_JOURNAL")
}

func (m *Mutations) waitOperation(ctx context.Context, op operation, polls *uint32) error {
	if !op.valid() {
		return ErrResponse
	}
	id := op.ID
	return poll(ctx, func() (bool, error) {
		if op.State == "DURABLE" {
			return true, nil
		}
		*polls++
		if _, err := m.owner.JSON(ctx, "GET", "/api/v1/operations/"+id+"?owner=memories", nil, &op, publicapi.Call{}); err != nil {
			return false, err
		}
		if !op.valid() || op.ID != id {
			return false, ErrResponse
		}
		return op.State == "DURABLE", nil
	})
}

type category struct {
	ID      string   `json:"id"`
	Version int64    `json:"version"`
	Private bool     `json:"is_private_system"`
	Groups  []string `json:"group_ids"`
}

func (m *Mutations) category(ctx context.Context) (category, string, error) {
	var c category
	meta, err := m.owner.JSON(ctx, "GET", "/api/v1/access-categories/"+m.fixture.AccessCategoryID, nil, &c, publicapi.Call{})
	if err != nil {
		return c, "", err
	}
	if c.ID != m.fixture.AccessCategoryID || c.Version < 1 || c.Private || c.Groups == nil || meta.ETag == "" {
		return c, "", ErrResponse
	}
	for _, id := range c.Groups {
		if id != m.fixture.GroupID {
			return c, "", ErrFixture
		}
	}
	if len(c.Groups) > 1 {
		return c, "", ErrFixture
	}
	return c, meta.ETag, nil
}
func (m *Mutations) setGrants(ctx context.Context, groups []string, key, etag string) (operation, error) {
	var op operation
	_, err := m.owner.JSON(ctx, "PUT", "/api/v1/access-categories/"+m.fixture.AccessCategoryID+"/grants", map[string]any{"group_ids": groups}, &op, publicapi.Call{Key: key, ETag: etag, Want: []int{202}})
	if err == nil && !op.valid() {
		err = ErrResponse
	}
	return op, err
}
func (m *Mutations) accessRecord(ctx context.Context, client *publicapi.Client) error {
	var card memoryCard
	_, err := client.JSON(ctx, "GET", m.memoryPath(m.fixture.AccessRecord.ID), nil, &card, publicapi.Call{})
	expected := m.fixture.AccessRecord
	if err != nil {
		return err
	}
	if card.ID != expected.ID || card.OwnerID != m.fixture.OwnerID || card.Title != expected.Title || card.Body != expected.Body || card.CategoryID != m.fixture.AccessCategoryID || card.State != "PUBLISHED" {
		return ErrResponse
	}
	return nil
}

func (m *Mutations) prepareAccess(ctx context.Context, p *pending.Plan) error {
	if err := m.accessRecord(ctx, m.owner); err != nil {
		return err
	}
	c, etag, err := m.category(ctx)
	if err != nil {
		return err
	}
	if len(c.Groups) != 0 {
		return ErrFixture
	}
	p.GrantETag = etag
	if err = m.state.Save(p); err != nil {
		return err
	}
	op, err := m.setGrants(ctx, []string{m.fixture.GroupID}, p.Key("grant"), etag)
	if err != nil {
		return err
	}
	var preparationPolls uint32
	if err = m.waitOperation(ctx, op, &preparationPolls); err != nil {
		return err
	}
	c, etag, err = m.category(ctx)
	if err != nil {
		return err
	}
	if len(c.Groups) != 1 || c.Groups[0] != m.fixture.GroupID {
		return ErrResponse
	}
	p.RevokeETag = etag
	if err = m.state.Save(p); err != nil {
		return err
	}
	return m.accessRecord(ctx, m.reader)
}

func (m *Mutations) revoke(ctx context.Context, p *pending.Plan) (pending.Outcome, error) {
	result := pending.Outcome{}
	if err := m.prepareAccess(ctx, p); err != nil {
		return result, err
	}
	started := time.Now()
	result.Measured = true
	op, err := m.setGrants(ctx, []string{}, p.Key("revoke"), p.RevokeETag)
	if err != nil {
		result.Elapsed = time.Since(started)
		return result, err
	}
	p.OperationID = op.ID
	if err = m.state.Save(p); err != nil {
		result.Elapsed = time.Since(started)
		return result, err
	}
	// Validate denial as soon as the local change is acknowledged. This extra
	// canary read runs alongside status polling; latency ends at DURABLE, not at
	// the later completion of the independent authorization assertion.
	denied := make(chan error, 1)
	go func() {
		_, err := m.reader.JSON(ctx, "GET", m.memoryPath(m.fixture.AccessRecord.ID), nil, nil, publicapi.Call{Want: []int{404}})
		denied <- err
	}()
	err = m.waitOperation(ctx, op, &result.StatusPolls)
	result.Elapsed = time.Since(started)
	result.Finished = m.now().UTC()
	if err != nil {
		return result, err
	}
	select {
	case err = <-denied:
		if err != nil {
			return result, err
		}
	case <-ctx.Done():
		return result, ctx.Err()
	}
	if _, err = m.reader.JSON(ctx, "GET", m.memoryPath(m.fixture.AccessRecord.ID), nil, nil, publicapi.Call{Want: []int{404}}); err != nil {
		return result, err
	}
	return result, nil
}
