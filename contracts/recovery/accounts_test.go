package recovery

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestAccountFencePreservesLifecycleAndWorkflowAuthority(t *testing.T) {
	account := AccountFence{ID: uuid.NewString(), State: "ACTIVE", Generation: 1, Version: 2,
		ProvisionID: uuid.NewString(), ProvisionGeneration: 1, ProvisionState: "SUCCEEDED"}
	if !account.Valid() {
		t.Fatal("active lifecycle rejected")
	}
	invalid := account
	invalid.DeletionID = uuid.NewString()
	invalid.DeletionState = "PENDING"
	if invalid.Valid() {
		t.Fatal("active deletion accepted")
	}
	invalid = account
	invalid.ProvisionGeneration = 2
	if invalid.Valid() {
		t.Fatal("future provisioning generation accepted")
	}
	deleted := account
	deleted.State = "DELETING"
	deleted.Generation = 2
	deleted.DeletionID = uuid.NewString()
	deleted.DeletionState = "PENDING"
	deleted.DeletionReference = strings.Repeat("a", 64)
	if !deleted.Valid() || !deleted.Deleted() {
		t.Fatal("valid deletion rejected")
	}
	invalid = deleted
	invalid.ProvisionState = "PENDING"
	if invalid.Valid() {
		t.Fatal("terminal account provisioning accepted")
	}
	invalid = deleted
	invalid.DeletionReference = "arbitrary"
	if invalid.Valid() {
		t.Fatal("malformed journal reference accepted")
	}
	stamp := Stamp{
		SnapshotID:    uuid.NewString(),
		SnapshotEpoch: 1,
		RestoreID:     uuid.NewString(),
		Epoch:         uuid.NewString(),
		JournalDigest: strings.Repeat("a", 64),
	}
	makeProof := func(a AccountFence) AccountProof {
		b, err := NewAccountBuilder(stamp)
		if err != nil {
			t.Fatal(err)
		}
		if err = b.Add(a); err != nil {
			t.Fatal(err)
		}
		if b.Add(a) == nil {
			t.Fatal("duplicate account accepted")
		}
		return b.Seal()
	}
	proof := makeProof(deleted)
	if !proof.Valid() || proof.Count != 1 {
		t.Fatal("invalid account proof")
	}
	changed := deleted
	changed.DeletionID = uuid.NewString()
	if makeProof(changed) == proof {
		t.Fatal("workflow identity not bound")
	}
	changed = deleted
	changed.DeletionReference = strings.Repeat("b", 64)
	if makeProof(changed) == proof {
		t.Fatal("journal receipt not bound")
	}
}
