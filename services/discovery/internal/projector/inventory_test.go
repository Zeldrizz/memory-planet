package projector

import (
	"testing"

	wire "memoryplanet/contracts/discovery"
)

func TestInventoryRejectsIncompleteOrForeignPages(t *testing.T) {
	epoch := "4adb570e-7367-4ea6-96d2-8b5a2e3a328d"
	owner := "123e4567-e89b-12d3-a456-426614174000"
	revision := wire.Revision{OwnerID: owner, Generation: 1, Revision: 2, RecoveryEpoch: epoch}
	for _, test := range []struct {
		name, after string
		page        wire.OwnersPage
		valid       bool
	}{
		{"empty end", "", wire.OwnersPage{}, true},
		{"one owner", "", wire.OwnersPage{Items: []wire.Revision{revision}}, true},
		{"duplicate", "", wire.OwnersPage{Items: []wire.Revision{revision, revision}}, false},
		{"regressed cursor", owner, wire.OwnersPage{Items: []wire.Revision{revision}}, false},
		{"incomplete next", "", wire.OwnersPage{Items: []wire.Revision{revision}, Next: owner}, false},
		{"oversized", "", wire.OwnersPage{Items: make([]wire.Revision, wire.PageSize+1)}, false},
		{"foreign epoch", "", wire.OwnersPage{Items: []wire.Revision{{OwnerID: owner, Generation: 1, Revision: 2, RecoveryEpoch: "813a51af-e442-47e1-a760-cb81142e2363"}}}, false},
		{"invalid owner", "", wire.OwnersPage{Items: []wire.Revision{{OwnerID: "wrong", Generation: 1, Revision: 2, RecoveryEpoch: epoch}}}, false},
		{"zero generation", "", wire.OwnersPage{Items: []wire.Revision{{OwnerID: owner, Revision: 2, RecoveryEpoch: epoch}}}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := ValidateInventory(test.after, test.page, epoch); (err == nil) != test.valid {
				t.Fatalf("valid=%v, expected=%v", err == nil, test.valid)
			}
		})
	}
}
