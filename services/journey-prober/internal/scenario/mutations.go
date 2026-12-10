package scenario

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"memoryplanet/journey-prober/internal/pending"
	"memoryplanet/journey-prober/internal/probefile"
	"memoryplanet/journey-prober/internal/publicapi"
	"memoryplanet/platform/journey"
)

type MutationFixture struct {
	Version           int    `json:"version"`
	Namespace         string `json:"namespace"`
	OwnerID           string `json:"owner_id"`
	ReaderID          string `json:"reader_id"`
	TagID             string `json:"tag_id"`
	PrivateCategoryID string `json:"private_category_id"`
	AccessCategoryID  string `json:"access_category_id"`
	GroupID           string `json:"group_id"`
	AccessRecord      Record `json:"access_record"`
}

type Mutations struct {
	owner, reader *publicapi.Client
	fixture       MutationFixture
	baseline      Baseline
	state         *pending.Store
	payload       []byte
	checksum      string
	locks         map[journey.Scenario]*sync.Mutex
	now           func() time.Time
}

func OpenMutations(path string, owner, reader *publicapi.Client, b Baseline, f MutationFixture) (*Mutations, error) {
	if owner == nil || reader == nil || b.Validate() != nil || f.Version != 1 || f.Namespace != b.Namespace || f.OwnerID != b.OwnerID ||
		owner.UserID() != f.OwnerID || reader.UserID() != f.ReaderID || owner.Origin() != reader.Origin() || f.ReaderID == f.OwnerID ||
		f.TagID == b.TagID || f.PrivateCategoryID == f.AccessCategoryID || !b.Bounds.contains(f.AccessRecord.Point) {
		return nil, ErrFixture
	}
	ids := []string{f.OwnerID, f.ReaderID, f.TagID, f.PrivateCategoryID, f.AccessCategoryID, f.GroupID, f.AccessRecord.ID}
	seen := map[string]bool{}
	for _, id := range ids {
		if !validID(id) || seen[id] {
			return nil, ErrFixture
		}
		seen[id] = true
	}
	if f.AccessRecord.Title != "Access probe "+f.Namespace || f.AccessRecord.Body == "" {
		return nil, ErrFixture
	}
	for _, record := range b.Records {
		if record.ID == f.AccessRecord.ID {
			return nil, ErrFixture
		}
	}
	binding, _ := json.Marshal(struct {
		Origin    string
		Baseline  Baseline
		Mutations MutationFixture
	}{owner.Origin(), b, f})
	digest := sha256.Sum256(binding)
	store, err := pending.Open(path, hex.EncodeToString(digest[:]))
	if err != nil {
		return nil, err
	}
	payload, err := probefile.PNG()
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	checksum := sha256.Sum256(payload)
	locks := make(map[journey.Scenario]*sync.Mutex, 3)
	for _, which := range []journey.Scenario{journey.Publish, journey.Upload, journey.Access} {
		locks[which] = new(sync.Mutex)
	}
	b.Records = append([]Record(nil), b.Records...)
	return &Mutations{owner: owner, reader: reader, fixture: f, baseline: b, state: store, payload: payload, checksum: hex.EncodeToString(checksum[:]), locks: locks, now: time.Now}, nil
}
func (m *Mutations) Close() error { return m.state.Close() }
func (m *Mutations) Pending(which journey.Scenario) (*pending.Plan, error) {
	return m.state.Load(which)
}
func (m *Mutations) Release(p pending.Plan) error { return m.state.Release(p) }

// Run performs a NEW action only. Recovery never replays it as a new measured
// success. The caller supplies the UTC slot and its own absolute slot deadline;
// this additional 15 s cap also bounds manual invocations.
func (m *Mutations) Run(ctx context.Context, which journey.Scenario, slot time.Time) (pending.Outcome, error) {
	lock := m.locks[which]
	if lock == nil {
		return pending.Outcome{}, ErrScenario
	}
	if !lock.TryLock() {
		return pending.Outcome{}, pending.ErrPending
	}
	defer lock.Unlock()
	if previous, err := m.state.Load(which); err != nil {
		return pending.Outcome{}, err
	} else if previous != nil {
		return pending.Outcome{}, pending.ErrPending
	}
	now := m.now().UTC()
	if !journey.SlotStart(now).Equal(slot) {
		return pending.Outcome{}, ErrFixture
	}
	ctx, cancel := context.WithTimeout(ctx, journey.Interval)
	defer cancel()
	if err := m.owner.Authenticate(ctx); err != nil {
		return pending.Outcome{}, err
	}
	if which == journey.Access {
		if err := m.reader.Authenticate(ctx); err != nil {
			return pending.Outcome{}, err
		}
	}
	if which != journey.Access {
		var private category
		if _, err := m.owner.JSON(ctx, "GET", "/api/v1/access-categories/"+m.fixture.PrivateCategoryID, nil, &private, publicapi.Call{}); err != nil {
			return pending.Outcome{}, err
		}
		if private.ID != m.fixture.PrivateCategoryID || !private.Private || len(private.Groups) != 0 {
			return pending.Outcome{}, ErrFixture
		}
	}
	// Authentication may cross a boundary. A caller must schedule the next slot
	// rather than write an intent with an invalid creation/slot relationship.
	now = m.now().UTC()
	if !journey.SlotStart(now).Equal(slot) {
		return pending.Outcome{}, ErrFixture
	}
	plan := pending.Plan{Scenario: which, Slot: slot, Created: now, Nonce: uuid.NewString()}
	if which != journey.Access {
		plan.Draft = m.newDraft(plan)
	}
	if err := m.state.Begin(&plan); err != nil {
		return pending.Outcome{}, err
	}
	var outcome pending.Outcome
	var err error
	switch which {
	case journey.Publish:
		outcome, err = m.publish(ctx, &plan)
	case journey.Upload:
		outcome, err = m.upload(ctx, &plan)
	case journey.Access:
		outcome, err = m.revoke(ctx, &plan)
	}
	if outcome.Finished.IsZero() {
		outcome.Finished = m.now().UTC()
	}
	outcome.Success = err == nil
	plan.Outcome = &outcome
	if saved := m.state.Save(&plan); saved != nil {
		outcome.Success = false
		err = errors.Join(err, saved)
	}
	return outcome, err
}

type draftInput struct {
	Title      string `json:"title"`
	Body       string `json:"body_markdown"`
	CategoryID string `json:"category_id"`
	Location   struct {
		Point
		Source string `json:"source"`
	} `json:"location"`
	Tags        []string `json:"tag_ids"`
	Collections []string `json:"collection_ids"`
	Capture     any      `json:"capture_time"`
}

func (m *Mutations) title(p pending.Plan) string {
	return "Probe " + m.fixture.Namespace + " " + string(p.Scenario) + " " + p.Nonce
}
func (m *Mutations) newDraft(p pending.Plan) json.RawMessage {
	in := draftInput{Title: m.title(p), Body: "Disposable synthetic journey record.", CategoryID: m.fixture.PrivateCategoryID, Tags: []string{m.fixture.TagID}, Collections: []string{}}
	in.Location.Point = m.baseline.Records[0].Point
	in.Location.Source = "MANUAL"
	raw, _ := json.Marshal(in)
	return raw
}
func (m *Mutations) draft(p pending.Plan) (draftInput, error) {
	var in draftInput
	if json.Unmarshal(p.Draft, &in) != nil || in.Title != m.title(p) || in.CategoryID != m.fixture.PrivateCategoryID || in.Body == "" ||
		len(in.Tags) != 1 || in.Tags[0] != m.fixture.TagID || len(in.Collections) != 0 || in.Capture != nil || in.Location.Source != "MANUAL" || !samePoint(in.Location.Point, m.baseline.Records[0].Point) {
		return in, pending.ErrState
	}
	return in, nil
}

type memoryCard struct {
	ID         string   `json:"id"`
	OwnerID    string   `json:"owner_id"`
	Title      string   `json:"title"`
	Body       string   `json:"body_markdown"`
	CategoryID string   `json:"category_id"`
	State      string   `json:"state"`
	Version    int64    `json:"version"`
	Tags       []string `json:"tag_ids"`
}

func (m *Mutations) validCard(card memoryCard, p pending.Plan) bool {
	in, err := m.draft(p)
	return err == nil && validID(card.ID) && (p.MemoryID == "" || p.MemoryID == card.ID) && card.OwnerID == m.fixture.OwnerID &&
		card.Title == in.Title && card.Body == in.Body && card.CategoryID == in.CategoryID && card.Version > 0 && len(card.Tags) == 1 && card.Tags[0] == m.fixture.TagID
}
func (m *Mutations) memoryPath(id string) string {
	return "/api/v1/memories/" + id + "?owner_id=" + m.fixture.OwnerID
}
func (m *Mutations) create(ctx context.Context, p *pending.Plan) error {
	if _, err := m.draft(*p); err != nil {
		return err
	}
	var card memoryCard
	meta, err := m.owner.JSON(ctx, "POST", "/api/v1/memories", p.Draft, &card, publicapi.Call{Key: p.Key("create"), Want: []int{201}})
	if err != nil {
		return err
	}
	if !m.validCard(card, *p) || card.State != "DRAFT" || meta.ETag == "" {
		return ErrResponse
	}
	p.MemoryID, p.MemoryETag = card.ID, meta.ETag
	return m.state.Save(p)
}
func (m *Mutations) publish(ctx context.Context, p *pending.Plan) (pending.Outcome, error) {
	started := time.Now()
	result := pending.Outcome{Measured: true}
	if err := m.create(ctx, p); err != nil {
		result.Elapsed = time.Since(started)
		return result, err
	}
	var card memoryCard
	_, err := m.owner.JSON(ctx, "POST", "/api/v1/memories/"+p.MemoryID+"/publish?owner_id="+m.fixture.OwnerID, nil, &card, publicapi.Call{Key: p.Key("publish"), ETag: p.MemoryETag})
	result.Elapsed = time.Since(started)
	result.Finished = m.now().UTC()
	if err != nil {
		return result, err
	}
	if !m.validCard(card, *p) || card.State != "PUBLISHED" {
		return result, ErrResponse
	}
	return result, nil
}
