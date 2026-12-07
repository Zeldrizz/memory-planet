package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/discovery"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// Header rows include every known subject, including deleted subjects without
// remaining memories. Coordinates come only from the approved published state.
const restoreProjectionSource = `WITH owners AS (
 SELECT s.id,s.generation,coalesce(r.spatial_revision,1) AS revision,s.tombstoned,
 s.state='ACTIVE' AND NOT s.tombstoned AS active FROM app.subjects s
 LEFT JOIN app.owner_revisions r ON r.owner_id=s.id
), entries AS (
 SELECT o.*, '00000000-0000-0000-0000-000000000000'::uuid AS memory_id,
 NULL::double precision AS longitude,NULL::double precision AS latitude FROM owners o
 UNION ALL
 SELECT o.*,m.id,ST_X(m.approved_location),ST_Y(m.approved_location)
 FROM owners o JOIN app.memories m ON m.owner_id=o.id
 WHERE o.active AND m.state='PUBLISHED'
) SELECT id::text,generation,revision,tombstoned,active,
 CASE WHEN memory_id='00000000-0000-0000-0000-000000000000' THEN '' ELSE memory_id::text END,
 longitude,latitude FROM entries`

func projectionEntry(rows pgx.Rows) (wire.ProjectionEntry, error) {
	var e wire.ProjectionEntry
	var id string
	var lon, lat *float64
	err := rows.Scan(
		&e.Owner.ID,
		&e.Owner.Generation,
		&e.Owner.Revision,
		&e.Owner.Tombstoned,
		&e.Owner.Active,
		&id,
		&lon,
		&lat,
	)
	if err != nil {
		return e, err
	}
	if id != "" {
		if lon == nil || lat == nil {
			return e, errors.New("published projection point missing coordinates")
		}
		e.Point = &discovery.Point{ID: id, Longitude: *lon, Latitude: *lat}
	}
	if !e.Valid() {
		return e, errors.New("invalid authoritative projection entry")
	}
	return e, nil
}

func RestoreProjectionPage(
	ctx context.Context,
	tx pgx.Tx,
	after wire.ProjectionCursor,
) (wire.ProjectionPage, error) {
	out := wire.ProjectionPage{After: after, Next: after, Entries: []wire.ProjectionEntry{}}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	if !after.Valid() {
		return out, errors.New("invalid projection cursor")
	}
	rows, err := tx.Query(ctx, restoreProjectionSource+`
 WHERE nullif($1,'')::uuid IS NULL OR (id,memory_id)>(nullif($1,'')::uuid,coalesce(nullif($2,'')::uuid,'00000000-0000-0000-0000-000000000000'::uuid))
 ORDER BY id,memory_id LIMIT $3`, after.OwnerID, after.MemoryID, wire.ProjectionPageSize+1)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		e, err := projectionEntry(rows)
		if err != nil {
			return out, err
		}
		out.Entries = append(out.Entries, e)
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	out.Complete = len(out.Entries) <= wire.ProjectionPageSize
	if !out.Complete {
		out.Entries = out.Entries[:wire.ProjectionPageSize]
	}
	if len(out.Entries) > 0 {
		out.Next = out.Entries[len(out.Entries)-1].Cursor()
	}
	return out, nil
}
func RestoreProjectionProof(ctx context.Context, tx pgx.Tx) (wire.ProjectionProof, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return wire.ProjectionProof{}, err
	}
	b, err := wire.NewProjectionBuilder(stamp)
	if err != nil {
		return wire.ProjectionProof{}, err
	}
	rows, err := tx.Query(ctx, restoreProjectionSource+` ORDER BY id,memory_id`)
	if err != nil {
		return wire.ProjectionProof{}, err
	}
	defer rows.Close()
	for rows.Next() {
		e, err := projectionEntry(rows)
		if err != nil {
			return wire.ProjectionProof{}, err
		}
		if err = b.Add(e); err != nil {
			return wire.ProjectionProof{}, err
		}
	}
	return b.Seal(), rows.Err()
}
