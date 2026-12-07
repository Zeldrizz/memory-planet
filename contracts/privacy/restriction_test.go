package privacy

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestRestrictionRejectsUnknownOrUnownedActionBeforeLookup(t *testing.T) {
	owner := uuid.NewString()
	targets, _ := json.Marshal(map[string]string{"asset_id": uuid.NewString()})
	original := Intent{
		ID:         uuid.NewString(),
		OwnerID:    owner,
		Producer:   "memories",
		Action:     "MEDIA_PURGE",
		Generation: 1,
		Targets:    targets,
		CreatedAt:  time.Now(),
	}
	if _, err := original.Restriction(2); err != nil {
		t.Fatal(err)
	}
	for _, modify := range []func(*Intent){
		func(i *Intent) { i.Action = "UNKNOWN_ACTION" }, func(i *Intent) { i.Producer = "identity" },
		func(i *Intent) { i.Targets = []byte(`{"asset_id":"not-uuid"}`) }, func(i *Intent) { i.Targets = []byte(`{}`) },
		func(i *Intent) { i.Action = "MEMORY_PRIVATE"; i.Targets = []byte(`{"clear_location":"false"}`) },
	} {
		i := original
		modify(&i)
		if _, err := i.Restriction(2); err == nil {
			t.Fatal("invalid action accepted", i.Action)
		}
	}
	legacy := original
	legacy.Producer = ""
	legacy.Generation = 0
	if _, err := legacy.Restriction(0); err != nil {
		t.Fatal("legacy action lost", err)
	}
	if _, err := legacy.Restriction(3); err == nil {
		t.Fatal("unknown schema accepted")
	}
}

func TestCollectionRestrictionValidatesOwnerAndTarget(t *testing.T) {
	original := Intent{ID: uuid.NewString(), OwnerID: uuid.NewString(), Producer: "memories", Action: "COLLECTION_PRIVATE", Generation: 1, CreatedAt: time.Now(), Targets: json.RawMessage(`{"collection_id":"` + uuid.NewString() + `"}`)}
	if _, err := original.Restriction(2); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []Intent{
		{ID: original.ID, OwnerID: original.OwnerID, Producer: "media", Action: original.Action, Generation: 1, CreatedAt: original.CreatedAt, Targets: original.Targets},
		{ID: original.ID, OwnerID: original.OwnerID, Producer: "memories", Action: original.Action, Generation: 1, CreatedAt: original.CreatedAt, Targets: json.RawMessage(`{}`)},
	} {
		if _, err := bad.Restriction(2); err == nil {
			t.Fatal("invalid album restriction accepted")
		}
	}
}
