package memory

import (
	"encoding/json"
	"strings"
	"time"

	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

// ClusterSelection authenticates only the filter needed to select fresh owner
// facts. The repository must still verify route lineage, cursor and current ACL.
// Both issued token formats remain valid for their short lifetime.
func ClusterSelection(keys security.Keyring, actor, token string, now time.Time) (Filter, error) {
	for _, prefix := range []string{"routed-cluster-v1:", "cluster-v2:"} {
		signed, err := keys.DecodeScopedCursor(token, actor, prefix, now)
		if err != nil {
			continue
		}
		var scope struct {
			Filter   Filter   `json:"filter"`
			Viewport Bounds   `json:"viewport"`
			Cell     GridCell `json:"cell"`
		}
		if json.Unmarshal([]byte(strings.TrimPrefix(signed.Filter, prefix)), &scope) != nil || !scope.Viewport.Valid() || !scope.Cell.Valid() {
			return Filter{}, fault.New("invalid_cursor")
		}
		return scope.Filter, nil
	}
	return Filter{}, fault.New("invalid_cursor")
}
