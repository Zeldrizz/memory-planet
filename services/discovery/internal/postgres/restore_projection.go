package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func StartRestoreProjection(ctx context.Context, tx pgx.Tx) (wire.ProjectionReply, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return wire.ProjectionReply{}, err
	}
	out, err := restoreProjectionState(ctx, tx, stamp)
	if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	// Derived data is discarded only inside the authorized isolated restore target.
	// Authoritative memories and the independently loaded geodata catalog stay owned
	// by their respective services and are not rewritten here.
	if _, err = tx.Exec(ctx, `TRUNCATE app.candidate_points`); err != nil {
		return out, err
	}
	if _, err = tx.Exec(ctx, `UPDATE app.owner_segments SET current_build=NULL,revision=0,
 dirty=NOT tombstoned,build_id=NULL,build_revision=0,build_after=NULL,lease_id=NULL,lease_until=NULL,retry_after=now()`); err != nil {
		return out, err
	}
	if _, err = tx.Exec(ctx, `UPDATE app.inventory_cursor SET after_owner=NULL,next_at=now(),lease_id=NULL,lease_until=NULL`); err != nil {
		return out, err
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.runtime_control SET recovery_epoch=$1,restore_required=true,updated_at=now()`,
		stamp.Epoch,
	); err != nil {
		return out, err
	}
	if _, err = tx.Exec(
		ctx,
		`INSERT INTO app.restore_projection(restore_id,stamp,next_cursor) VALUES($1,$2,$3)`,
		stamp.RestoreID,
		stamp,
		wire.ProjectionCursor{},
	); err != nil {
		return out, err
	}
	return restoreProjectionState(ctx, tx, stamp)
}
func restoreProjectionState(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) (wire.ProjectionReply, error) {
	var out wire.ProjectionReply
	err := tx.QueryRow(ctx, `SELECT stamp,next_cursor,complete FROM app.restore_projection WHERE restore_id=$1 FOR UPDATE`, stamp.RestoreID).
		Scan(&out.Stamp, &out.Next, &out.Complete)
	if err != nil {
		return out, err
	}
	if out.Stamp != stamp || !out.Next.Valid() {
		return out, errors.New("projection restore binding mismatch")
	}
	return out, nil
}

func ApplyRestoreProjection(
	ctx context.Context,
	tx pgx.Tx,
	page wire.ProjectionPage,
) (wire.ProjectionReply, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return wire.ProjectionReply{}, err
	}
	if !page.Valid() || page.Stamp != stamp {
		return wire.ProjectionReply{}, errors.New("invalid projection page")
	}
	out, err := restoreProjectionState(ctx, tx, stamp)
	if err != nil {
		return out, err
	}
	var digest string
	err = tx.QueryRow(ctx, `SELECT digest FROM app.restore_projection_pages WHERE after_key=$1 AND restore_id=$2`, page.After.Key(), stamp.RestoreID).
		Scan(&digest)
	if err == nil {
		if digest != page.Digest() {
			return out, errors.New("projection page retry changed payload")
		}
		out.Acknowledged = true
		return out, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	if out.Complete || page.After != out.Next {
		return out, errors.New("projection page gap or stale cursor")
	}
	for _, entry := range page.Entries {
		if err = applyProjectionEntry(ctx, tx, stamp, entry); err != nil {
			return out, err
		}
	}
	if _, err = tx.Exec(
		ctx,
		`INSERT INTO app.restore_projection_pages(after_key,digest,restore_id) VALUES($1,$2,$3)`,
		page.After.Key(),
		page.Digest(),
		stamp.RestoreID,
	); err != nil {
		return out, err
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.restore_projection SET next_cursor=$1,complete=$2 WHERE restore_id=$3`,
		page.Next,
		page.Complete,
		stamp.RestoreID,
	); err != nil {
		return out, err
	}
	out.Next = page.Next
	out.Complete = page.Complete
	out.Acknowledged = true
	return out, nil
}
func applyProjectionEntry(ctx context.Context, tx pgx.Tx, stamp wire.Stamp, e wire.ProjectionEntry) error {
	o := e.Owner
	if e.Point == nil {
		tag, err := tx.Exec(
			ctx,
			`INSERT INTO app.owner_segments(owner_id,generation,desired_revision,tombstoned)
   VALUES($1,$2,$3,$4) ON CONFLICT(owner_id) DO UPDATE SET generation=$2,desired_revision=$3,tombstoned=$4
   WHERE app.owner_segments.generation<=$2 AND (NOT app.owner_segments.tombstoned OR $4)`,
			o.ID,
			o.Generation,
			o.Revision,
			o.Tombstoned,
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("projection would resurrect stale owner")
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.restore_projection_owners(owner_id,record,restore_id) VALUES($1,$2,$3)`,
			o.ID,
			o,
			stamp.RestoreID,
		)
		return err
	}
	var registered wire.ProjectionOwner
	if err := tx.QueryRow(ctx, `SELECT record FROM app.restore_projection_owners WHERE owner_id=$1 AND restore_id=$2`, o.ID, stamp.RestoreID).
		Scan(&registered); err != nil {
		return err
	}
	if registered != o {
		return errors.New("projection point owner changed")
	}
	p := e.Point
	_, err := tx.Exec(ctx, `INSERT INTO app.candidate_points(owner_id,build_id,memory_id,location)
  VALUES($1,$2,$3,ST_SetSRID(ST_Point($4,$5),4326))`, o.ID, stamp.RestoreID, p.ID, p.Longitude, p.Latitude)
	return err
}
