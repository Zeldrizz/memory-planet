package postgres

import (
	"bytes"
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

// Read only from the actor's shard. The staged receipt contains no decrypted
// request data. Any response body still goes through the normal permission
// checks that apply to the resource today.
func readLegacyCommand(ctx context.Context, db Database, owner string, c memory.Command, key []byte) (memory.Mutation, bool, error) {
	var out memory.Mutation
	var requestHash []byte
	var target string
	var replayable bool
	err := db.QueryRow(ctx, `
SELECT request_hash,coalesce(target_id::text,''),resource_id::text,result_status,
       coalesce(operation_id::text,''),replayable
FROM app.legacy_command_receipts WHERE actor_id=$1 AND route_scope=$2 AND key_hash=$3`,
		c.Actor, c.Scope, key).
		Scan(&requestHash, &target, &out.ID, &out.Status, &out.OperationID, &replayable)
	if errors.Is(err, pgx.ErrNoRows) {
		return memory.Mutation{}, false, nil
	}
	if err != nil {
		return memory.Mutation{}, false, err
	}
	if !c.ValidPublicRequest() || !bytes.Equal(requestHash, c.Hash) || (target != "" && target != owner) {
		return memory.Mutation{}, true, fault.New("idempotency_conflict")
	}
	if !replayable || !canonicalID(target) || !canonicalID(out.ID) ||
		(out.OperationID != "" && (!canonicalID(out.OperationID) || out.Status != 202)) {
		return memory.Mutation{}, true, fault.New("dependency_unavailable")
	}
	out.Replayed = true
	return out, true, nil
}

func historicOperationOwner(ctx context.Context, db Database, actor, operation string) (string, error) {
	var owner string
	var total int
	err := db.QueryRow(ctx, `
SELECT coalesce(min(owner),''),count(*) FROM (
    SELECT DISTINCT privacy_owner_id::text AS owner
    FROM app.legacy_command_receipts
    WHERE actor_id=$1 AND operation_id=$2 AND privacy_owner_id IS NOT NULL
    LIMIT 2
) matching`, actor, operation).Scan(&owner, &total)
	if err != nil {
		return "", err
	}
	switch total {
	case 0:
		return actor, nil
	case 1:
		return owner, nil
	default:
		return "", fault.New("dependency_unavailable")
	}
}
