package librarystage

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shardstage"
)

// Resolve the old target from the resource type and the frozen authoritative
// rows. An unresolved binding reserves the key without authorizing a replay.
func commandReceipts() shardstage.Projection {
	t := table("legacy_command_receipts", "actor_id route_scope key_hash", `
		actor_id route_scope key_hash request_hash target_id resource_id result_status operation_id privacy_owner_id replayable`)
	return shardstage.Projection{Table: t, Source: `
WITH active_receipts AS (
    SELECT i.actor_id,i.route_scope,i.key_hash,i.request_hash,i.resource_id,i.result_status,i.state,
           (i.safe_result->>'operation_id')::uuid AS operation_id,
           string_to_array(split_part(i.route_scope,' ',2),'/') AS path
    FROM app.idempotency_records i CROSS JOIN runtime.recovery_barrier b
    WHERE b.singleton AND (i.state='PENDING' OR i.expires_at>b.accepted_at)
), resolved AS (
    SELECT i.*, p.owner_id AS privacy_owner_id,
           CASE
               WHEN i.path[4]='memories' AND i.path[6]='uploads' THEN u.owner_id
               WHEN i.path[4]='memories' THEN m.owner_id
               WHEN i.path[4]='collections' AND i.path[6]='memories' THEN c.owner_id
               WHEN i.path[4]='media' AND i.path[6]='economy' THEN e.owner_id
               WHEN i.path[4]='media' THEN a.owner_id
               -- These library and social commands were scoped to their actor.
               WHEN i.path[4] IN ('collections','access-categories','tags','audience-groups','friend-requests','friends','me')
               THEN i.actor_id
           END AS target_id,
           CASE
               WHEN i.path[4]='memories' AND i.path[6]='uploads' THEN
                   NOT coalesce(u.state IN ('PENDING','BOUND') AND u.actor_id=i.actor_id AND NOT (u.preparation ? 'import')
                       AND NOT slot.terminal AND NOT upload_owner.tombstoned AND slot.memory_id::text=i.path[5],false)
               WHEN i.path[4]='media' AND i.path[6]='economy' THEN true
               ELSE false
           END AS needs_workflow
    FROM active_receipts i
    LEFT JOIN app.privacy_intents p ON p.id=i.operation_id
    LEFT JOIN app.memories m ON i.path[4]='memories' AND m.id=i.resource_id
    LEFT JOIN app.upload_sagas u ON i.path[4]='memories' AND i.path[6]='uploads' AND u.id=i.resource_id
    LEFT JOIN app.attachment_slots slot ON slot.id=u.asset_id
    LEFT JOIN app.subjects upload_owner ON upload_owner.id=u.owner_id
    LEFT JOIN app.collections c ON i.path[4]='collections' AND c.id=i.resource_id
    LEFT JOIN app.attachment_slots a ON i.path[4]='media' AND a.id=i.resource_id
    LEFT JOIN app.economy_commands e ON i.path[4]='media' AND i.path[6]='economy' AND e.id=i.resource_id
)
SELECT ` + shardstage.Destination("actor_id") + `, jsonb_build_object(
    'actor_id',actor_id,'route_scope',route_scope,'key_hash',key_hash,'request_hash',request_hash,
    'target_id',target_id,'resource_id',resource_id,'result_status',result_status,
    'operation_id',operation_id,'privacy_owner_id',privacy_owner_id,
    'replayable', NOT coalesce(needs_workflow,false) AND target_id IS NOT NULL
       AND (operation_id IS NOT NULL AND privacy_owner_id IS NOT NULL OR operation_id IS NULL AND
            (state='SUCCEEDED' OR (state='PENDING' AND path[4]='memories' AND path[6]='uploads')))
)
FROM resolved`}
}

func checkCommandReceipts(ctx context.Context, tx pgx.Tx) error {
	var invalid bool
	err := tx.QueryRow(ctx, `
SELECT EXISTS (
    SELECT FROM app.idempotency_records i CROSS JOIN runtime.recovery_barrier b
    WHERE b.singleton AND (i.state='PENDING' OR i.expires_at>b.accepted_at)
      AND (i.state NOT IN ('PENDING','SUCCEEDED') OR i.resource_id IS NULL
           OR i.safe_result->>'id' IS DISTINCT FROM i.resource_id::text
           OR jsonb_typeof(i.safe_result)<>'object')
)`).Scan(&invalid)
	if err != nil {
		return errors.New("cannot inspect historical command receipts")
	}
	if invalid {
		return errors.New("historical command receipt has inconsistent resource identity")
	}
	return nil
}
