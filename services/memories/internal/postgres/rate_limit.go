package postgres

import (
	"context"
	"time"

	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

func (s *Store) HitRateLimit(ctx context.Context, key []byte, window time.Duration, max int) (bool, error) {
	var hits int
	err := s.Pool.QueryRow(ctx, `
	INSERT INTO
	    app.rate_limits (key_hash, window_start, hits)
	VALUES
	    (
	        $1,
	        date_bin($2::double precision * interval '1 second', now(), '2000-01-01'::timestamptz),
	        1
	    )
	ON CONFLICT (key_hash, window_start) DO UPDATE
	SET
	    hits = least(app.rate_limits.hits + 1, $3 + 1)
	RETURNING
	    hits
	`, key, window.Seconds(), max).Scan(&hits)
	return hits <= max, Translate(err)
}

func (s *Store) LimitLookup(ctx context.Context, actor string) error {
	allowed, err := s.HitRateLimit(ctx, securetoken.Hash("profile-lookup:"+actor), time.Minute, 30)
	if err != nil {
		return err
	}
	if !allowed {
		return fault.New("rate_limited")
	}
	return nil
}
