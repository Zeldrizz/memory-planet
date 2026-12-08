package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/access"
	"memoryplanet/platform/fault"
)

// WithRequest has already cloned and sorted both lists. A malformed snapshot
// must fail before the upsert, rather than choosing an arbitrary duplicate fact.
func refreshRequestSubjects(ctx context.Context, tx pgx.Tx, snapshot access.Snapshot) error {
	for i, status := range snapshot.Statuses {
		if !canonicalID(status.ID) || (i > 0 && snapshot.Statuses[i-1].ID == status.ID) {
			return fault.New("dependency_unavailable")
		}
	}
	for i, profile := range snapshot.Profiles {
		if !canonicalID(profile.ID) || (i > 0 && snapshot.Profiles[i-1].ID == profile.ID) {
			return fault.New("dependency_unavailable")
		}
	}
	statuses, err := json.Marshal(snapshot.Statuses)
	if err != nil {
		return err
	}
	// Keep the single-subject monotonicity rules: no resurrection, generation
	// rollback, stale status update or loss of the same version's provisioning.
	if _, err = tx.Exec(ctx, `
        INSERT INTO app.subjects(id,state,generation,version,provisioned,tombstoned)
        SELECT incoming.id,incoming.state,incoming.generation,incoming.version,
            incoming.provisioned,incoming.state IN ('DELETING','DELETED')
        FROM jsonb_to_recordset($1::jsonb) AS incoming(
            id uuid,state text,generation bigint,version bigint,provisioned boolean
        )
        WHERE NOT EXISTS (
            SELECT 1 FROM app.subjects current WHERE current.id=incoming.id AND (
                current.tombstoned OR current.generation>incoming.generation OR (
                    current.generation=incoming.generation AND current.version>=incoming.version
                    AND (current.provisioned OR NOT incoming.provisioned)
                )
            )
        )
        ORDER BY incoming.id
        ON CONFLICT(id) DO UPDATE SET
            state=excluded.state,generation=excluded.generation,version=excluded.version,
            provisioned=excluded.provisioned,tombstoned=excluded.tombstoned,updated_at=now(),
            handle=CASE WHEN excluded.tombstoned THEN NULL ELSE app.subjects.handle END,
            display_name=CASE WHEN excluded.tombstoned THEN 'Deleted account' ELSE app.subjects.display_name END,
            avatar=CASE WHEN excluded.tombstoned THEN 'planet-sage' ELSE app.subjects.avatar END
        WHERE NOT app.subjects.tombstoned AND app.subjects.generation<=excluded.generation
            AND app.subjects.version<=excluded.version`, statuses); err != nil {
		return err
	}
	if len(snapshot.Profiles) == 0 {
		return nil
	}
	profiles, err := json.Marshal(snapshot.Profiles)
	if err != nil {
		return err
	}
	// Unchanged profiles never acquire row locks. Changed rows lock in UUID
	// order, as in the former per-profile loop, without one SQL RPC per person.
	_, err = tx.Exec(ctx, `
        WITH updates AS MATERIALIZED (
            SELECT subject.id,profile.handle,profile.display_name,profile.avatar,profile.version
            FROM app.subjects subject JOIN jsonb_to_recordset($1::jsonb) AS profile(
                id uuid,handle text,display_name text,avatar text,version bigint
            ) ON subject.id=profile.id
            WHERE NOT subject.tombstoned AND subject.profile_version<profile.version
            ORDER BY subject.id FOR UPDATE OF subject
        )
        UPDATE app.subjects subject SET handle=updates.handle,display_name=updates.display_name,
            avatar=updates.avatar,profile_version=updates.version
        FROM updates WHERE subject.id=updates.id`, profiles)
	return err
}
