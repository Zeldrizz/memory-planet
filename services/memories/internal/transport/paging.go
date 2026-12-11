package transport

import (
	"net/http"
	"strconv"

	"memoryplanet/platform/fault"
)

func listLimit(r *http.Request) (int, error) {
	limit := 50
	if value := r.URL.Query().Get("limit"); value != "" {
		var err error
		limit, err = strconv.Atoi(value)
		if err != nil {
			return 0, fault.New("invalid_request")
		}
	}
	if limit < 1 || limit > 100 {
		return 0, fault.New("invalid_request")
	}
	return limit, nil
}
