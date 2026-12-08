package postgres

import (
	"context"

	"memoryplanet/platform/fault"
)

// A historical album edge to a different owner is not a local editing grant.
// Such data must be repaired before routed operations can use it.
func requireOwnedMemoryGraph(ctx context.Context, db Database, owner, memoryID string) error {
	var valid bool
	err := db.QueryRow(ctx, `SELECT NOT EXISTS (
    SELECT 1 FROM app.collection_memories cm JOIN app.collections c ON c.id=cm.collection_id
    WHERE cm.memory_id=$1 AND (cm.owner_id<>$2::uuid OR c.owner_id<>$2::uuid)
)`, memoryID, owner).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return fault.New("dependency_unavailable")
	}
	return nil
}
