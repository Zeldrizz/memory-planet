package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/platform/shards"
)

type archiveCapacitySource struct {
	id   string
	conn *pgx.Conn
	tx   pgx.Tx
}

// InitializeArchiveCapacity is a deployment/migration operation, never an API
// startup fallback. Share locks freeze archive admissions and receipts while
// bounded pages are copied to one control transaction. Ordinary file reads keep
// working. A failed initialization never publishes READY or resets old permits.
func InitializeArchiveCapacity(ctx context.Context, catalog *shards.Catalog, dsns map[string]string, limit int64) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	if catalog == nil || catalog.Service() != "media" || catalog.ControlShard() == "" || limit < 1 || len(dsns) != len(catalog.Endpoints()) {
		return errors.New("complete Media archive control bootstrap required")
	}
	for _, endpoint := range catalog.Endpoints() {
		if dsns[endpoint.ID] == "" {
			return errors.New("missing Media migration endpoint")
		}
	}
	sources := []archiveCapacitySource{}
	defer func() {
		for i := len(sources) - 1; i >= 0; i-- {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			_ = sources[i].tx.Rollback(cleanup)
			_ = sources[i].conn.Close(cleanup)
			stop()
		}
	}()
	for _, endpoint := range catalog.Endpoints() {
		conn, err := shards.OpenMigration(ctx, dsns[endpoint.ID], "media")
		if err != nil {
			return err
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			_ = conn.Close(ctx)
			return err
		}
		sources = append(sources, archiveCapacitySource{endpoint.ID, conn, tx})
		if _, err = tx.Exec(ctx, "SET LOCAL ROLE mp_media_owner; SET LOCAL idle_in_transaction_session_timeout='600000'"); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `LOCK TABLE app.archive_workflows,app.archive_admission_receipts,app.archive_absence_fences IN SHARE MODE`); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `SELECT runtime.require_shard('media',$1,$2)`, endpoint.ID, catalog.Epoch()); err != nil {
			return err
		}
		if endpoint.ID == catalog.ControlShard() {
			if err := checkExistingArchiveCapacity(ctx, tx, limit); err != nil {
				return err
			}
		}
	}
	return shards.InitializeControl(ctx, catalog, dsns, func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('app.recovery_epoch',$1,true)`, catalog.Epoch()); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO app.archive_global_capacity(singleton,limit_bytes) VALUES(true,$1)
            ON CONFLICT(singleton) DO NOTHING`, limit); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO app.archive_capacity_reconciliation(singleton) VALUES(true)
            ON CONFLICT(singleton) DO NOTHING`); err != nil {
			return err
		}
		var configured, used, sum int64
		if err := tx.QueryRow(ctx, `SELECT limit_bytes,reserved_bytes,
            (SELECT coalesce(sum(charged_bytes),0) FROM app.archive_global_reservations)
            FROM app.archive_global_capacity WHERE singleton FOR UPDATE`).Scan(&configured, &used, &sum); err != nil {
			return err
		}
		if configured != limit || used != sum {
			return errors.New("existing archive capacity ledger does not match bootstrap")
		}
		for _, source := range sources {
			after := ""
			for {
				page, err := readArchiveCapacitySource(ctx, source.tx, after)
				if err != nil {
					return err
				}
				for _, item := range page {
					after = item.id
					route, err := catalog.Owner(item.permit.OwnerID)
					if err != nil {
						return err
					}
					if route.ShardID != source.id {
						continue
					}
					if err := mergeArchiveCapacity(ctx, tx, item.permit, catalog.Epoch()); err != nil {
						return err
					}
				}
				if len(page) < 256 {
					break
				}
			}
		}
		return nil
	})
}

type archiveCapacityCandidate struct {
	id     string
	permit archivePermit
}
type archiveCapacityWorkflow struct {
	wire.Workflow
	Requested int64  `json:"requested_bytes"`
	Reserved  int64  `json:"reserved_bytes"`
	State     string `json:"state"`
	Released  bool   `json:"released"`
}
type archiveCapacityReceipt struct {
	wire.Workflow
	Bytes int64 `json:"requested_bytes"`
}

func readArchiveCapacitySource(ctx context.Context, tx pgx.Tx, after string) ([]archiveCapacityCandidate, error) {
	rows, err := tx.Query(ctx, `SELECT coalesce(w.id,r.id,f.id)::text,CASE WHEN w.id IS NOT NULL THEN to_jsonb(w) END,
        CASE WHEN r.id IS NOT NULL THEN to_jsonb(r)-'grant_hash' END,r.grant_hash,CASE WHEN f.id IS NOT NULL THEN to_jsonb(f) END
        FROM app.archive_workflows w FULL JOIN app.archive_admission_receipts r ON r.id=w.id
        FULL JOIN app.archive_absence_fences f ON f.id=coalesce(w.id,r.id)
        WHERE ($1='' OR coalesce(w.id,r.id,f.id)>nullif($1,'')::uuid)
        ORDER BY coalesce(w.id,r.id,f.id) LIMIT 256`, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []archiveCapacityCandidate{}
	for rows.Next() {
		var id string
		var workflow, receipt, fence, hash []byte
		if err := rows.Scan(&id, &workflow, &receipt, &hash, &fence); err != nil {
			return nil, err
		}
		p, err := archiveCapacityFromSource(workflow, receipt, fence, hash)
		if err != nil {
			return nil, err
		}
		if p.ID != id {
			return nil, errors.New("archive source identity mismatch")
		}
		out = append(out, archiveCapacityCandidate{id, p})
	}
	return out, rows.Err()
}

func archiveCapacityFromSource(workflow, receipt, fence, hash []byte) (archivePermit, error) {
	var p archivePermit
	present := func(raw []byte) bool { return len(raw) > 0 && string(raw) != "null" }
	var w archiveCapacityWorkflow
	var r archiveCapacityReceipt
	var f wire.Workflow
	if present(workflow) && json.Unmarshal(workflow, &w) != nil {
		return p, errors.New("invalid archive workflow snapshot")
	}
	if present(receipt) && json.Unmarshal(receipt, &r) != nil {
		return p, errors.New("invalid archive receipt snapshot")
	}
	if present(fence) && json.Unmarshal(fence, &f) != nil {
		return p, errors.New("invalid archive close snapshot")
	}
	switch {
	case present(receipt):
		p.ReservationRequest = wire.ReservationRequest{Workflow: r.Workflow, Bytes: r.Bytes}
		expected := archiveGrantHash(p.ReservationRequest)
		if !bytes.Equal(hash, expected[:]) {
			return p, errors.New("archive admission digest mismatch")
		}
	case present(workflow):
		p.ReservationRequest = wire.ReservationRequest{Workflow: w.Workflow, Bytes: w.Requested}
	case present(fence):
		p.Workflow = f
	default:
		return p, errors.New("empty archive capacity source")
	}
	p.state, p.charged = "HELD", p.Bytes
	if present(workflow) {
		if !sameArchive(w.Workflow, p.Workflow) || w.Requested != p.Bytes || w.Generation < p.Generation ||
			(w.State != "ACTIVE" && w.State != "RETAINED" && w.State != "CLOSED") ||
			w.Reserved < 0 || w.Reserved > p.Bytes || (w.Released && (w.State != "CLOSED" || w.Reserved != 0)) {
			return p, errors.New("inconsistent owner archive snapshot")
		}
		p.charged = w.Reserved
		if w.State == "CLOSED" {
			p.state = "CLOSING"
			generation := w.Generation
			p.closedGeneration = &generation
		} else if w.Generation != p.Generation || w.Reserved != p.Bytes {
			return p, errors.New("active archive changed its admission")
		}
	}
	if present(fence) {
		if present(workflow) || !sameArchive(f, p.Workflow) || f.Generation < p.Generation {
			return p, errors.New("inconsistent absent archive fence")
		}
		p.state, p.charged = "CLOSING", 0
		generation := f.Generation
		p.closedGeneration = &generation
	}
	return p, nil
}

func mergeArchiveCapacity(ctx context.Context, tx pgx.Tx, p archivePermit, epoch string) error {
	if archiveio.Validate(p.Workflow, epoch) != nil || p.Bytes < 0 || p.Bytes > archiveio.MaxBytes || p.charged < 0 || p.charged > p.Bytes ||
		(p.state == "HELD" && (p.Bytes == 0 || p.charged != p.Bytes)) {
		return errors.New("invalid authoritative archive capacity source")
	}
	previous, err := readArchivePermit(ctx, tx, p.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		_, err = tx.Exec(ctx, `INSERT INTO app.archive_global_reservations
            (id,owner_id,kind,generation,owner_generation,recovery_epoch,requested_bytes,charged_bytes,state,closed_generation)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, p.ID, p.OwnerID, p.Kind, p.Generation, p.OwnerGeneration, epoch, p.Bytes, p.charged, p.state, p.closedGeneration)
		return archiveCapacityError(err)
	}
	if err != nil {
		return err
	}
	if !sameArchive(previous.Workflow, p.Workflow) || previous.Bytes != p.Bytes ||
		(p.state == "HELD" && (previous.Generation != p.Generation || previous.state != "HELD" || previous.charged != p.charged)) ||
		(p.state == "CLOSING" && (p.closedGeneration == nil || *p.closedGeneration < previous.Generation)) {
		return errors.New("global and owner archive admissions disagree")
	}
	// Existing unknown control outcomes remain conservatively charged. Only a
	// later authoritative Complete+Closed receipt can lower that old charge.
	if p.state == "CLOSING" && previous.state != "RELEASED" {
		_, err = tx.Exec(ctx, `UPDATE app.archive_global_reservations SET state='CLOSING',
            closed_generation=greatest(coalesce(closed_generation,0),$2) WHERE id=$1`, p.ID, *p.closedGeneration)
	}
	return err
}

// A successful repeat cannot silently accept a changed limit, a missing ledger
// behind READY, or a counter that disagrees with durable reservations.
func checkExistingArchiveCapacity(ctx context.Context, tx pgx.Tx, limit int64) error {
	var configured, used, sum int64
	err := tx.QueryRow(ctx, `SELECT limit_bytes,reserved_bytes,
        (SELECT coalesce(sum(charged_bytes),0) FROM app.archive_global_reservations)
        FROM app.archive_global_capacity WHERE singleton`).Scan(&configured, &used, &sum)
	if errors.Is(err, pgx.ErrNoRows) {
		var ready bool
		if err := tx.QueryRow(ctx, `SELECT ready FROM runtime.control_placement WHERE singleton`).Scan(&ready); err != nil {
			return err
		}
		if ready {
			return errors.New("activated archive capacity ledger is missing")
		}
		return nil
	}
	if err != nil {
		return err
	}
	if configured != limit || used != sum {
		return errors.New("existing archive capacity ledger does not match bootstrap")
	}
	return nil
}
