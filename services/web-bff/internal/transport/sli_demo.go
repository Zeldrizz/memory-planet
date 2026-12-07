package transport

import (
	"net/http"
	"sync/atomic"
	"time"

	"memoryplanet/platform/fault"
	"memoryplanet/web-bff/internal/config"
)

type sliDemo struct {
	config config.SLIDemo
	calls  atomic.Uint64
}

func (d *sliDemo) apply(r *http.Request, route Route) error {
	if !d.config.Enabled || route.Method != http.MethodGet || route.Path != "/api/v1/memories/{id}" {
		return nil
	}

	if d.config.Delay > 0 {
		timer := time.NewTimer(d.config.Delay)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			return r.Context().Err()
		case <-timer.C:
		}
	}

	if every := d.config.FailureEvery; every != 0 && d.calls.Add(1)%every == 0 {
		return fault.New("dependency_unavailable")
	}

	return nil
}
