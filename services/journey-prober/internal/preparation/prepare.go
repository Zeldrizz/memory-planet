package preparation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	"memoryplanet/journey-prober/internal/publicapi"
	"memoryplanet/journey-prober/internal/scenario"
)

// Prepare is explicit initialization, never a normal probe. Both ordinary
// accounts must already be verified. No registration, SQL or token injection
// occurs here. A completed output is immutable and is never auto-healed.
func Prepare(ctx context.Context, owner, reader *publicapi.Client, namespace, work, output string) error {
	if owner == nil || reader == nil || owner.UserID() == reader.UserID() || owner.Origin() != reader.Origin() || !validID(namespace) || work == "" || output == "" || filepath.Clean(work) == filepath.Clean(output) {
		return ErrFixture
	}
	for _, client := range []*publicapi.Client{owner, reader} {
		if err := client.Authenticate(ctx); err != nil {
			return err
		}
	}
	if existing, err := loadFixture(output); err == nil {
		if existing.Baseline.Namespace != namespace || existing.Baseline.OwnerID != owner.UserID() || existing.Mutations.ReaderID != reader.UserID() {
			return ErrBinding
		}
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	for _, path := range []string{work, output} {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return err
		}
	}
	bind, _ := json.Marshal(struct {
		Version                          int
		Origin, Owner, Reader, Namespace string
	}{1, owner.Origin(), owner.UserID(), reader.UserID(), namespace})
	digest := sha256.Sum256(bind)
	journal, err := openJournal(work, hex.EncodeToString(digest[:]), uuid.MustParse(namespace))
	if err != nil {
		return err
	}
	defer journal.db.Close()
	builder := builder{owner: owner, reader: reader, journal: journal, namespace: namespace}
	if err = builder.befriend(ctx); err != nil {
		return err
	}
	fixture, err := builder.build(ctx)
	if err != nil {
		return err
	}
	if fixture.Validate() != nil {
		return ErrFixture
	}
	return publishFixture(output, fixture)
}

type builder struct {
	owner, reader *publicapi.Client
	journal       *journal
	namespace     string
}

type node struct {
	ID      string   `json:"id"`
	Name    string   `json:"name"`
	Version int64    `json:"version"`
	Private bool     `json:"is_private_system"`
	Groups  []string `json:"group_ids"`
}

type card struct {
	ID       string          `json:"id"`
	Owner    string          `json:"owner_id"`
	Title    string          `json:"title"`
	Body     string          `json:"body_markdown"`
	Category string          `json:"category_id"`
	Tags     []string        `json:"tag_ids"`
	Location *scenario.Point `json:"location"`
	State    string          `json:"state"`
	Version  int64           `json:"version"`
}

func (b builder) build(ctx context.Context) (scenario.Fixture, error) {
	var result scenario.Fixture
	private, err := b.privateCategory(ctx)
	if err != nil {
		return result, err
	}
	baselineTag, err := b.node(ctx, "baseline-tag", "/api/v1/tags", "Baseline "+b.namespace)
	if err != nil {
		return result, err
	}
	mutationTag, err := b.node(ctx, "mutation-tag", "/api/v1/tags", "Mutations "+b.namespace)
	if err != nil {
		return result, err
	}
	access, err := b.node(ctx, "access-category", "/api/v1/access-categories", "Access "+b.namespace)
	if err != nil {
		return result, err
	}
	if access.Private || len(access.Groups) != 0 {
		return result, ErrFixture
	}
	group, err := b.node(ctx, "reader-group", "/api/v1/audience-groups", "Readers "+b.namespace)
	if err != nil {
		return result, err
	}
	if err = b.groupMember(ctx, group.ID); err != nil {
		return result, err
	}
	baseline := scenario.Baseline{Version: 1, Namespace: b.namespace, OwnerID: b.owner.UserID(), TagID: baselineTag.ID,
		Bounds: scenario.Bounds{West: 69.20, East: 69.24, South: 41.25, North: 41.29}, Zoom: 13}
	for i := 0; i < scenario.LibraryPageSize; i++ {
		record := scenario.Record{Title: fmt.Sprintf("Probe %s baseline %02d", b.namespace, i), Body: fmt.Sprintf("Saved control text %02d.", i), Point: scenario.Point{Lon: 69.21 + float64(i%10)*.001, Lat: 41.26 + float64(i/10)*.001}}
		record, err = b.memory(ctx, fmt.Sprintf("baseline-%02d", i), record, private, []string{baselineTag.ID})
		if err != nil {
			return result, err
		}
		baseline.Records = append(baseline.Records, record)
	}
	control := scenario.Record{Title: "Access probe " + b.namespace, Body: "Saved access control record.", Point: baseline.Records[0].Point}
	control, err = b.memory(ctx, "access-record", control, access.ID, []string{})
	if err != nil {
		return result, err
	}
	result.Baseline = baseline
	result.Mutations = scenario.MutationFixture{Version: 1, Namespace: b.namespace, OwnerID: b.owner.UserID(), ReaderID: b.reader.UserID(), TagID: mutationTag.ID, PrivateCategoryID: private, AccessCategoryID: access.ID, GroupID: group.ID, AccessRecord: control}
	return result, nil
}

func (b builder) node(ctx context.Context, step, path, name string) (node, error) {
	var created, current node
	if err := b.journal.do(ctx, b.owner, step, "POST", path, map[string]string{"name": name}, "", 201, &created); err != nil {
		return current, err
	}
	if !validID(created.ID) {
		return current, ErrFixture
	}
	if _, err := b.owner.JSON(ctx, "GET", path+"/"+created.ID, nil, &current, publicapi.Call{}); err != nil {
		return current, err
	}
	if current.ID != created.ID || current.Name != name || current.Version < 1 {
		return current, ErrFixture
	}
	return current, nil
}

func (b builder) privateCategory(ctx context.Context) (string, error) {
	selected := ""
	err := pages(ctx, b.owner, "/api/v1/access-categories", func(raw json.RawMessage) error {
		var n node
		if json.Unmarshal(raw, &n) != nil {
			return ErrFixture
		}
		if n.Private {
			if selected != "" || !validID(n.ID) || len(n.Groups) != 0 {
				return ErrFixture
			}
			selected = n.ID
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if selected == "" {
		return "", ErrFixture
	}
	return selected, nil
}

func (b builder) memory(ctx context.Context, step string, record scenario.Record, category string, tags []string) (scenario.Record, error) {
	input := map[string]any{"title": record.Title, "body_markdown": record.Body, "category_id": category, "tag_ids": tags, "collection_ids": []string{}, "capture_time": nil, "location": map[string]any{"lon": record.Point.Lon, "lat": record.Point.Lat, "source": "MANUAL"}}
	var created, current card
	if err := b.journal.do(ctx, b.owner, step+"-create", "POST", "/api/v1/memories", input, "", 201, &created); err != nil {
		return record, err
	}
	if !validID(created.ID) {
		return record, ErrFixture
	}
	record.ID = created.ID
	path := "/api/v1/memories/" + created.ID + "?owner_id=" + b.owner.UserID()
	meta, err := b.owner.JSON(ctx, "GET", path, nil, &current, publicapi.Call{})
	if err != nil {
		return record, err
	}
	if !b.matches(current, record, category, tags) {
		return record, ErrFixture
	}
	if current.State == "DRAFT" {
		if meta.ETag == "" {
			return record, ErrFixture
		}
		if err = b.journal.do(ctx, b.owner, step+"-publish", "POST", "/api/v1/memories/"+created.ID+"/publish?owner_id="+b.owner.UserID(), nil, meta.ETag, 200, &current); err != nil {
			return record, err
		}
	} else if current.State != "PUBLISHED" {
		return record, ErrFixture
	}
	// Cached command responses are not proof that the data still exists.
	if _, err = b.owner.JSON(ctx, "GET", path, nil, &current, publicapi.Call{}); err != nil {
		return record, err
	}
	if current.State != "PUBLISHED" || !b.matches(current, record, category, tags) {
		return record, ErrFixture
	}
	return record, nil
}

func (b builder) matches(c card, r scenario.Record, category string, tags []string) bool {
	if c.ID != r.ID || c.Owner != b.owner.UserID() || c.Title != r.Title || c.Body != r.Body || c.Category != category || c.Version < 1 || c.Location == nil || *c.Location != r.Point || len(c.Tags) != len(tags) {
		return false
	}
	for i, tag := range tags {
		if tag != c.Tags[i] {
			return false
		}
	}
	return true
}

func loadFixture(path string) (scenario.Fixture, error) {
	var fixture scenario.Fixture
	file, err := os.Open(path)
	if err != nil {
		return fixture, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 256<<10 {
		return fixture, ErrFixture
	}
	raw, err := io.ReadAll(io.LimitReader(file, (256<<10)+1))
	if err != nil || len(raw) > 256<<10 {
		return fixture, ErrFixture
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&fixture) != nil || decoder.Decode(new(any)) != io.EOF || fixture.Validate() != nil {
		return fixture, ErrFixture
	}
	return fixture, nil
}

func publishFixture(path string, fixture scenario.Fixture) error {
	raw, err := json.MarshalIndent(fixture, "", "  ")
	if err != nil {
		return err
	}
	directory := filepath.Dir(path)
	file, err := os.CreateTemp(directory, ".fixture-")
	if err != nil {
		return err
	}
	temporary := file.Name()
	defer os.Remove(temporary)
	if _, err = file.Write(append(raw, '\n')); err == nil {
		err = file.Sync()
	}
	closed := file.Close()
	if err == nil {
		err = closed
	}
	if err != nil {
		return err
	}
	// Link is an atomic no-clobber publication in the same filesystem.
	if err = os.Link(temporary, path); err != nil {
		return err
	}
	dir, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
