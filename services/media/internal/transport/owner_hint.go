package transport

import (
	"net/http"
	"net/url"

	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

// The hint chooses data to check. It never grants access to that owner's files.
func requestOwner(r *http.Request, actor string) (string, error) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return "", fault.New("invalid_request")
	}
	values, provided := query["owner_id"]
	if !provided {
		if !upload.ValidID(actor) {
			return "", fault.New("invalid_request")
		}
		return actor, nil
	}
	if len(values) != 1 || !upload.ValidID(values[0]) {
		return "", fault.New("invalid_request")
	}
	return values[0], nil
}
