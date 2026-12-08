package postgres

import (
	"context"
	"errors"

	"memoryplanet/platform/fault"
)

var errReadRevisionChanged = errors.New("owner changed while preparing read facts")

// Keep the revision share lock until the current SQL root commits. A writer
// cannot publish a new owner revision in the middle of an authorized page.
func readRevision(ctx context.Context, s *Store, actor string, expected int64) (int64, error) {
	var revision int64
	if err := s.Pool.QueryRow(ctx, `SELECT spatial_revision FROM app.owner_revisions WHERE owner_id=$1 FOR SHARE`, actor).Scan(&revision); err != nil {
		return 0, fault.Wrap("dependency_unavailable", err)
	}
	if expected >= 0 && revision != expected {
		return 0, errReadRevisionChanged
	}
	return revision, nil
}
