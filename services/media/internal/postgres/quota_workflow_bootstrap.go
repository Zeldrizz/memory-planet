package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/shards"
)

// InitializeQuotaCoordinator activates an empty command ledger only after the
// policy baseline is verified everywhere. Existing historical receipts require
// explicit adoption, never an implicit reset or guessed author/placement.
func InitializeQuotaCoordinator(ctx context.Context, catalog *shards.Catalog, dsns map[string]string) error {
	if catalog == nil || catalog.Service() != "media" || catalog.ControlShard() == "" || len(dsns) != len(catalog.Endpoints()) {
		return errors.New("complete Media quota coordinator bootstrap required")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	sources := []quotaPolicySource{}
	defer func() {
		for i := len(sources) - 1; i >= 0; i-- {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			_ = sources[i].tx.Rollback(cleanup)
			_ = sources[i].conn.Close(cleanup)
			stop()
		}
	}()
	control := -1
	for _, endpoint := range catalog.Endpoints() {
		if dsns[endpoint.ID] == "" {
			return errors.New("missing Media quota migration endpoint")
		}
		source, err := openQuotaPolicySource(ctx, catalog, endpoint.ID, dsns[endpoint.ID])
		if err != nil {
			return err
		}
		if endpoint.ID == catalog.ControlShard() {
			control = len(sources)
		}
		sources = append(sources, source)
	}
	if control < 0 || sources[control].seed == nil || !sources[control].seed.ready {
		return errors.New("quota policy genesis must be ready first")
	}
	targets, _ := json.Marshal(quotaTargets(catalog))
	digest := catalog.ControlCommitment()
	tx := sources[control].tx
	var epoch string
	var version int64
	var commitment, retainedTargets []byte
	err := tx.QueryRow(ctx, `SELECT recovery_epoch::text,map_version,catalogue_hash,targets FROM app.quota_coordinator_genesis WHERE singleton`).Scan(&epoch, &version, &commitment, &retainedTargets)
	active := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if active {
		var equal bool
		if err := tx.QueryRow(ctx, `SELECT $1::jsonb=$2::jsonb`, targets, retainedTargets).Scan(&equal); err != nil {
			return err
		}
		if epoch != catalog.Epoch() || version != catalog.Version() || !bytes.Equal(commitment, digest[:]) || !equal {
			return errors.New("quota coordinator genesis binding differs")
		}
		var state bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.quota_coordinator_state WHERE singleton)`).Scan(&state); err != nil {
			return err
		}
		if !state {
			return errors.New("quota coordinator state missing")
		}
	}
	baseline := sources[control].seed.policy
	for _, source := range sources {
		if source.seed == nil || !quotaSeedMatches(*source.seed, catalog, source.id, baseline) || source.seed.ready != (source.id == catalog.ControlShard()) {
			return errors.New("quota policy genesis incomplete")
		}
		if err := verifyQuotaPolicyHistory(ctx, source.tx, *source.seed, source.policy); err != nil {
			return err
		}
		if source.id != catalog.ControlShard() {
			var foreign bool
			if err := source.tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.quota_coordinator_genesis) OR EXISTS(SELECT 1 FROM app.quota_workflows) OR EXISTS(SELECT 1 FROM app.quota_coordinator_state)`).Scan(&foreign); err != nil {
				return err
			}
			if foreign {
				return errors.New("quota coordinator data on non-control primary")
			}
		}
		if !active {
			// Freeze retained author receipts while proving this is an empty command
			// genesis. Quota policy genesis already refuses new legacy mutations.
			if _, err := source.tx.Exec(ctx, `LOCK TABLE app.quota_commands IN SHARE MODE`); err != nil {
				return err
			}
			var retained bool
			if err := source.tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.quota_commands)
      OR EXISTS(SELECT 1 FROM app.quota_override_receipts) OR EXISTS(SELECT 1 FROM app.quota_projection_receipts)
      OR EXISTS(SELECT 1 FROM app.quota_policy_revisions) OR EXISTS(SELECT 1 FROM app.quota_workflows)
      OR EXISTS(SELECT 1 FROM app.quota_coordinator_state)`).Scan(&retained); err != nil {
				return err
			}
			if retained {
				return errors.New("historical quota commands require verified adoption")
			}
		}
	}
	if !active {
		if _, err := tx.Exec(ctx, `INSERT INTO app.quota_coordinator_genesis(singleton,recovery_epoch,map_version,catalogue_hash,targets) VALUES(true,$1,$2,$3,$4)`, catalog.Epoch(), catalog.Version(), digest[:], targets); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO app.quota_coordinator_state(singleton) VALUES(true)`); err != nil {
			return err
		}
	}
	// Only the control transaction changed. Its uncertain COMMIT is resolved by
	// repeating the initializer against the same immutable binding.
	return tx.Commit(ctx)
}
