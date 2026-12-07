package recovery

import (
	"context"
	"net/http"
	"time"

	"memoryplanet/platform/servicehttp"
)

// Protect also covers reads: a restored Identity database must not authenticate
// an old session before the independent privacy journal has been replayed.
func Protect(db Queryer, next http.Handler) http.Handler {
	return protect(func(ctx context.Context) error { return Ready(ctx, db) }, next)
}

// ProtectEpoch also rejects a process configured for an older restored lineage.
func ProtectEpoch(db Queryer, epoch string, next http.Handler) http.Handler {
	return protect(func(ctx context.Context) error { return ReadyEpoch(ctx, db, epoch) }, next)
}

func protect(ready func(context.Context) error, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health/live" {
			next.ServeHTTP(w, r)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		err := ready(ctx)
		cancel()
		if err != nil {
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Retry-After", "5")
			_ = servicehttp.JSON(w, http.StatusServiceUnavailable,
				map[string]string{"code": "dependency_unavailable"})
			return
		}
		next.ServeHTTP(w, r)
	})
}
