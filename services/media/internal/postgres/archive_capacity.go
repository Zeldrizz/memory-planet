package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/fault"
)

type archivePermit struct {
	wire.ReservationRequest
	charged          int64
	state            string
	closedGeneration *int64
}

func archiveGrantHash(q wire.ReservationRequest) [32]byte {
	raw, _ := json.Marshal(q)
	return sha256.Sum256(raw)
}

func readArchivePermit(ctx context.Context, tx pgx.Tx, id string) (archivePermit, error) {
	var p archivePermit
	err := tx.QueryRow(ctx, `SELECT id::text,owner_id::text,kind,generation,owner_generation,recovery_epoch::text,
        requested_bytes,charged_bytes,state,closed_generation FROM app.archive_global_reservations WHERE id=$1 FOR UPDATE`, id).
		Scan(&p.ID, &p.OwnerID, &p.Kind, &p.Generation, &p.OwnerGeneration, &p.RecoveryEpoch, &p.Bytes, &p.charged, &p.state, &p.closedGeneration)
	return p, err
}

func archiveCapacityError(err error) error {
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "P0001" && pg.Message == "archive_capacity_exceeded" {
		return fault.New("archive_capacity_exceeded")
	}
	return err
}

func (s *Store) reserveArchiveCapacity(ctx context.Context, q wire.ReservationRequest) (archivePermit, error) {
	var out archivePermit
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		// Serialize a new ID and a close-before-create fence before INSERT.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, q.ID); err != nil {
			return err
		}
		p, err := readArchivePermit(ctx, tx, q.ID)
		if err == nil {
			if !sameArchive(p.Workflow, q.Workflow) {
				return fault.New("idempotency_conflict")
			}
			if p.state != "HELD" {
				return fault.New("state_conflict")
			}
			if p.Generation != q.Generation || p.Bytes != q.Bytes {
				return fault.New("idempotency_conflict")
			}
			out = p
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO app.archive_global_reservations
            (id,owner_id,kind,generation,owner_generation,recovery_epoch,requested_bytes,charged_bytes,state)
            VALUES($1,$2,$3,$4,$5,$6,$7,$7,'HELD')`, q.ID, q.OwnerID, q.Kind, q.Generation, q.OwnerGeneration, q.RecoveryEpoch, q.Bytes); err != nil {
			return archiveCapacityError(err)
		}
		out, err = readArchivePermit(ctx, tx, q.ID)
		return err
	})
	return out, archiveCapacityError(err)
}

func (s *Store) bindArchivePermit(ctx context.Context, p archivePermit) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if p.state != "HELD" || p.charged != p.Bytes || p.RecoveryEpoch != s.Epoch {
			return fault.New("state_conflict")
		}
		return bindArchiveReceipt(ctx, tx, p)
	})
}

func bindArchiveReceipt(ctx context.Context, tx pgx.Tx, p archivePermit) error {
	hash := archiveGrantHash(p.ReservationRequest)
	if _, err := tx.Exec(ctx, `INSERT INTO app.archive_admission_receipts
            (id,owner_id,kind,generation,owner_generation,recovery_epoch,requested_bytes,grant_hash)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(id) DO NOTHING`,
		p.ID, p.OwnerID, p.Kind, p.Generation, p.OwnerGeneration, p.RecoveryEpoch, p.Bytes, hash[:]); err != nil {
		return err
	}
	var owner, kind, epoch string
	var generation, ownerGeneration, size int64
	var stored []byte
	err := tx.QueryRow(ctx, `SELECT owner_id::text,kind,generation,owner_generation,recovery_epoch::text,
            requested_bytes,grant_hash FROM app.archive_admission_receipts WHERE id=$1`, p.ID).
		Scan(&owner, &kind, &generation, &ownerGeneration, &epoch, &size, &stored)
	if err != nil {
		return err
	}
	if owner != p.OwnerID || kind != p.Kind || generation != p.Generation || ownerGeneration != p.OwnerGeneration || epoch != p.RecoveryEpoch || size != p.Bytes || !bytes.Equal(stored, hash[:]) {
		return fault.New("idempotency_conflict")
	}
	return nil
}

// Only a locally obtained owner closure receipt reaches this method. A partial
// closure seals admission but retains all charged bytes until physical absence.
func (s *Store) closeArchiveCapacity(ctx context.Context, w wire.Workflow, complete bool) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, w.ID); err != nil {
			return err
		}
		p, err := readArchivePermit(ctx, tx, w.ID)
		state := "CLOSING"
		if complete {
			state = "RELEASED"
		}
		if errors.Is(err, pgx.ErrNoRows) {
			if !complete {
				return fault.New("dependency_unavailable")
			}
			_, err = tx.Exec(ctx, `INSERT INTO app.archive_global_reservations
                (id,owner_id,kind,generation,owner_generation,recovery_epoch,requested_bytes,charged_bytes,state,closed_generation)
                VALUES($1,$2,$3,$4,$5,$6,0,0,'RELEASED',$4)`, w.ID, w.OwnerID, w.Kind, w.Generation, w.OwnerGeneration, s.Epoch)
			return err
		}
		if err != nil {
			return err
		}
		if !sameArchive(p.Workflow, w) || w.Generation < p.Generation {
			return fault.New("state_conflict")
		}
		if p.state == "RELEASED" {
			return nil
		}
		_, err = tx.Exec(ctx, `UPDATE app.archive_global_reservations SET state=$2,
            charged_bytes=CASE WHEN $3 THEN 0 ELSE charged_bytes END,
            closed_generation=greatest(coalesce(closed_generation,0),$4) WHERE id=$1`, w.ID, state, complete, w.Generation)
		return err
	})
}
