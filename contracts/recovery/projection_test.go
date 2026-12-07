package recovery

import (
	"strings"
	"testing"

	"github.com/google/uuid"

	"memoryplanet/contracts/discovery"
)

func TestProjectionProofBindsCoordinatesOwnersAndRestore(t *testing.T) {
	stamp := Stamp{
		SnapshotID:    uuid.NewString(),
		SnapshotEpoch: 1,
		RestoreID:     uuid.NewString(),
		Epoch:         uuid.NewString(),
		JournalDigest: strings.Repeat("a", 64),
	}
	owner := ProjectionOwner{ID: uuid.NewString(), Generation: 2, Revision: 3, Active: true}
	header := ProjectionEntry{Owner: owner}
	point := ProjectionEntry{
		Owner: owner,
		Point: &discovery.Point{ID: uuid.NewString(), Longitude: 37, Latitude: 55},
	}
	build := func(stamp Stamp, point ProjectionEntry) ProjectionProof {
		b, err := NewProjectionBuilder(stamp)
		if err != nil {
			t.Fatal(err)
		}
		if err = b.Add(header); err != nil {
			t.Fatal(err)
		}
		if err = b.Add(point); err != nil {
			t.Fatal(err)
		}
		return b.Seal()
	}
	proof := build(stamp, point)
	if !proof.Valid() || proof.Owners != 1 || proof.Points != 1 {
		t.Fatal("invalid proof")
	}
	changed := point
	changed.Point = &discovery.Point{ID: point.Point.ID, Longitude: 38, Latitude: 55}
	if proof == build(stamp, changed) {
		t.Fatal("coordinates not bound")
	}
	stamp.Epoch = uuid.NewString()
	if proof == build(stamp, point) {
		t.Fatal("epoch not bound")
	}
	b, _ := NewProjectionBuilder(stamp)
	if b.Add(point) == nil {
		t.Fatal("point without owner accepted")
	}
	_ = b.Add(header)
	stale := point
	stale.Owner.Revision++
	if b.Add(stale) == nil {
		t.Fatal("different owner revision accepted")
	}
	if b.Add(header) == nil {
		t.Fatal("duplicate header accepted")
	}
	point.Owner.Active = false
	if point.Valid() {
		t.Fatal("inactive owner exposes points")
	}
}
func TestProjectionPageCursorAndRetryBinding(t *testing.T) {
	stamp := Stamp{
		SnapshotID:    uuid.NewString(),
		SnapshotEpoch: 1,
		RestoreID:     uuid.NewString(),
		Epoch:         uuid.NewString(),
		JournalDigest: strings.Repeat("a", 64),
	}
	e := ProjectionEntry{
		Owner: ProjectionOwner{ID: uuid.NewString(), Generation: 1, Revision: 1, Active: true},
	}
	p := ProjectionPage{Stamp: stamp, Entries: []ProjectionEntry{e}, Next: e.Cursor(), Complete: true}
	if !p.Valid() {
		t.Fatal("valid terminal page rejected")
	}
	original := p.Digest()
	p.Complete = false
	if p.Valid() || p.Digest() == original {
		t.Fatal("truncated page accepted or terminal flag not bound")
	}
	p.Complete = true
	p.Next.MemoryID = uuid.NewString()
	if p.Valid() {
		t.Fatal("nonmatching cursor accepted")
	}
	p.Next = e.Cursor()
	p.After = e.Cursor()
	if p.Valid() {
		t.Fatal("duplicate cursor accepted")
	}
	p.Entries = nil
	p.Next = p.After
	if !p.Valid() {
		t.Fatal("empty last page rejected")
	}
}
