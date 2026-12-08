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

// A snapshot must not silently drop an album edge that lives under a different
// storage owner. Only rows selected for this export participate in the guard.
func requireOwnedExportGraph(ctx context.Context, db Database, owner string) error {
	var invalid bool
	err := db.QueryRow(ctx, `SELECT EXISTS (
    SELECT 1 FROM app.memories m
    JOIN app.collection_memories cm ON cm.memory_id=m.id
    JOIN app.collections c ON c.id=cm.collection_id
    WHERE m.owner_id=$1 AND m.state IN ('DRAFT','PUBLISHED')
        AND (cm.owner_id<>$1::uuid OR c.owner_id<>$1::uuid)
 )`, owner).Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return fault.New("dependency_unavailable")
	}
	return nil
}
