package postgres

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/economy"
	"memoryplanet/memories/internal/economy"
	"memoryplanet/platform/fault"
)

func TestEconomyReceiptSeparatesPhysicalAndNormalizedOutcome(t *testing.T) {
	original := wire.Receipt{ID: uuid.NewString(), AdmissionHash: strings.Repeat("a", 64)}
	encode := func(code string) []byte { r := original; r.ErrorCode = code; raw, _ := json.Marshal(r); return raw }
	for _, test := range []struct {
		name, state, source, logical, physical string
		missingPhysical                        bool
		want                                   string
	}{
		{"success", "SUCCEEDED", "PHYSICAL", "", "", false, ""},
		{"negative", "FAILED", "PHYSICAL", "resource_not_found", "resource_not_found", false, ""},
		{"normalized_success", "FAILED", "PHYSICAL", "state_conflict", "", false, ""},
		{"normalized_refusal", "FAILED", "PHYSICAL", "state_conflict", "resource_not_found", false, ""},
		{"contradictory_success", "SUCCEEDED", "PHYSICAL", "", "state_conflict", false, "dependency_unavailable"},
		{"contradictory_refusal", "FAILED", "PHYSICAL", "resource_not_found", "", false, "dependency_unavailable"},
		{"wrong_state", "SUCCEEDED", "PHYSICAL", "state_conflict", "", false, "dependency_unavailable"},
		{"missing_physical", "FAILED", "PHYSICAL", "state_conflict", "", true, "dependency_unavailable"},
		{"legacy", "FAILED", "LEGACY", "state_conflict", "", true, "dependency_unavailable"},
		{"legacy_invented_receipt", "FAILED", "LEGACY", "state_conflict", "", false, "dependency_unavailable"},
		{"undelivered", "FAILED", "RECOVERY_UNDELIVERED", "state_conflict", "", true, ""},
		{"undelivered_success", "SUCCEEDED", "RECOVERY_UNDELIVERED", "", "", true, "dependency_unavailable"},
		{"undelivered_has_physical", "FAILED", "RECOVERY_UNDELIVERED", "state_conflict", "state_conflict", false, "dependency_unavailable"},
	} {
		t.Run(test.name, func(t *testing.T) {
			record := economyReceiptRecord{state: test.state, source: test.source, logical: encode(test.logical)}
			if !test.missingPhysical {
				record.physical = encode(test.physical)
			}
			got, err := record.result(original.ID, original.AdmissionHash)
			if test.want != "" {
				if fault.Code(err) != test.want || got.ID != "" {
					t.Fatal(got, err)
				}
			} else if err != nil || got.ErrorCode != test.logical {
				t.Fatal(got, err)
			}
			if errors.Is(err, economy.ErrReceiptRecoveryRequired) != (test.name == "legacy") {
				t.Fatal("wrong recovery classification", err)
			}
		})
	}
}
