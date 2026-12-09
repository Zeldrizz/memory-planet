package postgres

import (
	"slices"
	"strings"
	"testing"

	"memoryplanet/media/internal/transport"
	"memoryplanet/platform/fault"
)

func TestQuotaBatchRejectsInvalidInputBeforeRouting(t *testing.T) {
	// A nil router deliberately proves validation precedes any pool access.
	repository := &RoutedRepository{}
	valid := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	cases := [][]string{nil, {}, {""}, {"invalid"}, {"00000000-0000-0000-0000-000000000000"},
		{valid, strings.ToUpper(valid)}, slices.Repeat([]string{valid}, 51)}
	for _, ids := range cases {
		out, err := repository.Quotas(t.Context(), ids)
		if fault.Code(err) != "invalid_request" || out != nil {
			t.Fatalf("invalid batch reached routing: size=%d, result=%v, error=%v", len(ids), out, err)
		}
	}
}

var _ transport.QuotaQueries = (*RoutedRepository)(nil)
