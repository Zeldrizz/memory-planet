package transport

import (
	"net/http"
	"net/url"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/platform/fault"
)

// The explicit owner selects the private shard before the first workflow read.
// The caller's workload certificate is checked independently by the route.
func proofOwner(r *http.Request) (string, error) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return "", fault.New("invalid_request")
	}
	owners := query["owner_id"]
	if len(owners) != 1 || !workflow.ValidID(owners[0]) {
		return "", fault.New("invalid_request")
	}
	return owners[0], nil
}
