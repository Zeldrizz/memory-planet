package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shards"
)

// StageLegacyArchiveAdmissions restores the global charges for unsharded
// workflows and their matching owner receipts while all runtime logins are
// closed. It does not mark the control primary ready.
func StageLegacyArchiveAdmissions(ctx context.Context, source pgx.Tx, primaries map[string]pgx.Tx, catalog *shards.Catalog) error {
	control := primaries[catalog.ControlShard()]
	if control == nil {
		return errors.New("archive staging requires the Media control primary")
	}
	if err := requireUnshardedArchiveHistory(ctx, source); err != nil {
		return err
	}
	var ownerLimit, limit int64
	var activeLimit int
	err := source.QueryRow(ctx, `SELECT owner_temporary_bytes,deployment_temporary_bytes,owner_active_operations
		FROM app.archive_capacity WHERE singleton`).Scan(&ownerLimit, &limit, &activeLimit)
	if err != nil || ownerLimit < 1 || limit < ownerLimit || activeLimit < 1 {
		return errors.New("source archive capacity unavailable")
	}
	for id, target := range primaries {
		tag, err := target.Exec(ctx, `UPDATE app.archive_capacity
			SET owner_temporary_bytes=$1,deployment_temporary_bytes=$2,owner_active_operations=$3
			WHERE singleton AND ((owner_temporary_bytes=$1 AND deployment_temporary_bytes=$2 AND owner_active_operations=$3)
				OR (owner_temporary_bytes=68719476736 AND deployment_temporary_bytes=274877906944 AND owner_active_operations=2))`,
			ownerLimit, limit, activeLimit)
		if err != nil || tag.RowsAffected() != 1 {
			return fmt.Errorf("target %s archive limits differ from source", id)
		}
	}
	var ready bool
	if err := control.QueryRow(ctx, `SELECT ready FROM runtime.control_placement WHERE singleton`).Scan(&ready); err != nil || ready {
		return errors.New("archive staging requires an inactive control placement")
	}
	if _, err := control.Exec(ctx, `SELECT set_config('app.recovery_epoch',$1,true)`, catalog.Epoch()); err != nil {
		return errors.New("cannot establish archive admission epoch")
	}
	if _, err := control.Exec(ctx, `INSERT INTO app.archive_global_capacity(singleton,limit_bytes) VALUES(true,$1)
		ON CONFLICT(singleton) DO NOTHING`, limit); err != nil {
		return errors.New("cannot stage archive capacity")
	}
	if err := checkExistingArchiveCapacity(ctx, control, limit); err != nil {
		return errors.New("target archive capacity differs from source")
	}

	rows, err := source.Query(ctx, `SELECT to_jsonb(w) FROM app.archive_workflows AS w ORDER BY id`)
	if err != nil {
		return errors.New("source archive workflows unavailable")
	}
	defer rows.Close()
	var records int64
	receipts := make(map[string]int64, len(primaries))
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return errors.New("invalid historical archive row")
		}
		p, err := archiveCapacityFromSource(raw, nil, nil, nil)
		if err != nil {
			return err
		}
		p.RecoveryEpoch = catalog.Epoch()
		if err := mergeArchiveCapacity(ctx, control, p, catalog.Epoch()); err != nil {
			return errors.New("archive capacity could not retain a historical reservation")
		}
		stored, err := readArchivePermit(ctx, control, p.ID)
		if err != nil || stored.ReservationRequest != p.ReservationRequest || stored.charged != p.charged ||
			stored.state != p.state || generationValue(stored.closedGeneration) != generationValue(p.closedGeneration) {
			return errors.New("target archive reservation differs from source")
		}
		records++
		if p.state != "HELD" {
			continue
		}
		route, err := catalog.Owner(p.OwnerID)
		if err != nil || primaries[route.ShardID] == nil {
			return errors.New("archive workflow owner not in placement")
		}
		if err := bindArchiveReceipt(ctx, primaries[route.ShardID], p); err != nil {
			return fmt.Errorf("target %s archive admission differs from source", route.ShardID)
		}
		receipts[route.ShardID]++
	}
	if rows.Err() != nil {
		return errors.New("archive snapshot scan did not complete")
	}
	var actual int64
	if err := control.QueryRow(ctx, "SELECT count(*) FROM app.archive_global_reservations").Scan(&actual); err != nil || actual != records {
		return errors.New("target has unmatched archive reservations")
	}
	for id, target := range primaries {
		if err := target.QueryRow(ctx, "SELECT count(*) FROM app.archive_admission_receipts").Scan(&actual); err != nil || actual != receipts[id] {
			return fmt.Errorf("target %s has unmatched archive admissions", id)
		}
	}
	return nil
}

func requireUnshardedArchiveHistory(ctx context.Context, source pgx.Tx) error {
	// Standalone deployments may have the new DDL after a preparatory schema
	// upgrade. Its distributed ledger must still be empty before legacy adoption.
	for _, table := range []string{"archive_global_reservations", "archive_admission_receipts", "archive_absence_fences"} {
		var exists bool
		name := "app." + table
		if err := source.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", name).Scan(&exists); err != nil {
			return errors.New("cannot inspect archive history")
		}
		if exists {
			if err := source.QueryRow(ctx, "SELECT EXISTS(SELECT FROM "+name+")").Scan(&exists); err != nil || exists {
				return errors.New("distributed archive history requires coordinated recovery")
			}
		}
	}
	return nil
}

func generationValue(generation *int64) int64 {
	if generation == nil {
		return 0
	}
	return *generation
}
