package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

func (s *Store) Memory(ctx context.Context, actor, id string) (memory.Record, error) {
	var data []byte
	var record memory.Record
	err := s.Pool.QueryRow(ctx, `SELECT `+memoryJSON+` FROM app.memories m WHERE m.id=$2 AND app.can_view_memory($1,m)`, actor, id).
		Scan(&data)
	if err != nil {
		return record, Translate(err)
	}
	err = json.Unmarshal(data, &record)
	return record, err
}

func lockedMemory(ctx context.Context, tx pgx.Tx, actor, id string) (memory.Record, error) {
	var data []byte
	var r memory.Record
	e := tx.QueryRow(ctx, `SELECT `+memoryJSON+`
	,
	m.lifecycle_generation,
	coalesce(m.state_before_trash, '')
	FROM app.memories m
	WHERE m.id = $2
	    AND m.owner_id = $1
	    AND m.state NOT IN ('PURGING', 'PURGED')
	FOR UPDATE OF
	    m
	`, actor, id).Scan(&data, &r.Generation, &r.PreviousState)
	if e != nil {
		return r, e
	}
	e = json.Unmarshal(data, &r)
	return r, e
}

func (s *Store) CreateMemory(
	ctx context.Context,
	c memory.Command,
	in memory.Input,
) (memory.Mutation, error) {
	if err := in.Validate(); err != nil {
		return memory.Mutation{}, err
	}
	var err error
	c, err = s.collaborationCommand(ctx, c, "", in.CollectionIDs)
	if err != nil {
		return memory.Mutation{}, err
	}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		if err := verifyCollaborationLocks(ctx, tx, c, "", in.CollectionIDs); err != nil {
			return memory.Mutation{}, err
		}
		owner, err := creationOwner(ctx, tx, c.Actor, in.CollectionIDs)
		if err != nil {
			return memory.Mutation{}, err
		}
		if owner != c.Actor {
			in.CategoryID = ""
			if len(in.TagIDs) != 0 {
				return memory.Mutation{}, fault.Invalid("tag_ids", "Теги должны принадлежать владельцу альбома.")
			}
		}
		if in.CategoryID == "" {
			if e := tx.QueryRow(ctx, `SELECT id::text FROM app.access_categories WHERE owner_id=$1 AND is_private_system`, owner).
				Scan(&in.CategoryID); e != nil {
				return memory.Mutation{}, e
			}
		}
		id := uuid.NewString()
		if _, e := tx.Exec(
			ctx,
			`INSERT INTO app.memories(id,owner_id,access_category_id,created_by) VALUES($1,$2,$3,$4)`,
			id,
			owner,
			in.CategoryID, c.Actor,
		); e != nil {
			return memory.Mutation{}, e
		}
		if e := saveMemoryInput(ctx, tx, owner, id, in, false); e != nil {
			return memory.Mutation{}, e
		}
		return memory.Mutation{
				ID:     id,
				Status: 201,
			}, auditAs(
				ctx,
				tx,
				owner, c.Actor,
				"memory.created",
				"memory",
				id,
				1,
			)
	})
}

func saveMemoryInput(
	ctx context.Context,
	tx pgx.Tx,
	actor, id string,
	in memory.Input,
	increment bool,
) error {
	if err := validateCollectionChanges(ctx, tx, actor, id, in.CollectionIDs); err != nil {
		return err
	}
	if len(in.CollectionIDs) > 0 {
		if err := tx.QueryRow(ctx, `SELECT id::text FROM app.access_categories WHERE owner_id=$1 AND is_private_system`, actor).Scan(&in.CategoryID); err != nil {
			return err
		}
	}
	var lon, lat, accuracy, source, label any
	if in.Location != nil {
		lon = in.Location.Lon
		lat = in.Location.Lat
		accuracy = in.Location.Accuracy
		source = in.Location.Source
		label = in.Location.Label
	}
	var local, utc, zone, offset, capSource any
	status, precision := "NOT_SET", "UNKNOWN"
	if in.Capture != nil {
		c := in.Capture
		local = c.Local
		if c.UTC != "" {
			utc = c.UTC
		}
		if c.Timezone != "" {
			zone = c.Timezone
		}
		offset = c.Offset
		capSource = c.Source
		status = c.Status
		precision = c.Precision
	}
	delta := 0
	if increment {
		delta = 1
	}
	_, e := tx.Exec(ctx, `
	UPDATE app.memories
	SET title = $3,
	    body_markdown = $4,
	    access_category_id = $5,
	    approved_location = CASE
	        WHEN $6::float8 IS NULL THEN NULL
	        ELSE ST_SetSRID (ST_MakePoint ($6, $7), 4326)
	    END,
	    location_accuracy_m = $8,
	    location_source = $9,
	    place_label = $10,
	    capture_local = $11::timestamp,
	    capture_utc = $12::timestamptz,
	    capture_timezone = $13,
	    capture_offset_minutes = $14,
	    capture_source = $15,
	    capture_timezone_status = $16,
	    capture_precision = $17,
	    version = version + $18,
	    updated_at = now()
	WHERE owner_id = $1
	    AND id = $2
	`, actor, id, in.Title, in.Body, in.CategoryID, lon, lat, accuracy, source, label, local, utc, zone, offset, capSource, status, precision, delta)
	if e != nil {
		return e
	}
	if _, e = tx.Exec(ctx, `DELETE FROM app.memory_tags WHERE memory_id=$1`, id); e != nil {
		return e
	}
	for _, tag := range in.TagIDs {
		if _, e = tx.Exec(
			ctx,
			`INSERT INTO app.memory_tags(owner_id,memory_id,tag_id) VALUES($1,$2,$3)`,
			actor,
			id,
			tag,
		); e != nil {
			return e
		}
	}
	// Membership is part of the collection version, including edits made through
	// the memory editor. Unchanged membership preserves both version and position.
	if _, e = tx.Exec(
		ctx,
		`UPDATE app.collections c SET version=version+1,updated_at=now() WHERE EXISTS(SELECT 1 FROM app.memories m WHERE m.id=$2 AND m.owner_id=$1) AND
 (EXISTS(SELECT 1 FROM app.collection_memories cm WHERE cm.collection_id=c.id AND cm.memory_id=$2))
 IS DISTINCT FROM (c.id=ANY(coalesce($3::uuid[],'{}'::uuid[])))`,
		actor,
		id,
		in.CollectionIDs,
	); e != nil {
		return e
	}
	if _, e = tx.Exec(ctx, `
	DELETE FROM app.collection_memories
	WHERE memory_id = $1
	    AND NOT (collection_id = ANY (coalesce($2::uuid[], '{}'::uuid[])))
	`, id, in.CollectionIDs); e != nil {
		return e
	}
	for _, collection := range in.CollectionIDs {
		if _, e = tx.Exec(ctx, `
		INSERT INTO
		    app.collection_memories (owner_id, collection_id, memory_id, position)
		VALUES
		    (
		        $1,
		        $2,
		        $3,
		        (
		            SELECT coalesce(max(position), 0) + 1
		            FROM app.collection_memories
		            WHERE collection_id = $2
		        )
		    )
		ON CONFLICT (collection_id, memory_id) DO NOTHING
		`, actor, collection, id); e != nil {
			return e
		}
	}
	return nil
}

func (s *Store) PatchMemory(
	ctx context.Context,
	c memory.Command,
	id string,
	version int64,
	patch memory.Patch,
	keys security.Keyring,
) (memory.Mutation, error) {
	var requestedAlbums []string
	if patch.CollectionIDs.Value != nil {
		requestedAlbums = *patch.CollectionIDs.Value
	}
	var err error
	c, err = s.collaborationCommand(ctx, c, id, requestedAlbums)
	if err != nil {
		return memory.Mutation{}, err
	}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		if err := verifyCollaborationLocks(ctx, tx, c, id, requestedAlbums); err != nil {
			return memory.Mutation{}, err
		}
		r, e := lockedEditableMemory(ctx, tx, c.Actor, id)
		if e != nil {
			return memory.Mutation{}, e
		}
		if r.OwnerID != c.Actor && (patch.CategoryID.Set || patch.TagIDs.Set || patch.CollectionIDs.Set) {
			return memory.Mutation{}, fault.New("operation_not_allowed")
		}
		before := r.Input
		hadAlbum := len(r.CollectionIDs) > 0
		r.Input, e = r.Edit(version, patch)
		if e != nil {
			return memory.Mutation{}, e
		}
		if hadAlbum && patch.CollectionIDs.Set && len(r.CollectionIDs) == 0 && !patch.CategoryID.Set {
			if e = tx.QueryRow(ctx, `SELECT id::text FROM app.access_categories WHERE owner_id=$1 AND is_private_system`, r.OwnerID).Scan(&r.CategoryID); e != nil {
				return memory.Mutation{}, e
			}
		}
		if e = checkContent(ctx, tx, r); e != nil {
			return memory.Mutation{}, e
		}
		if e = saveMemoryInput(ctx, tx, r.OwnerID, id, r.Input, true); e != nil {
			return memory.Mutation{}, e
		}
		out := memory.Mutation{ID: id, Status: 200}
		// Conservative restrictive replay: a restored backup may hide more than the
		// live edit, but it must never re-expose an old location or an old audience.
		if patch.CategoryID.Set || patch.Location.Set || patch.CollectionIDs.Set {
			out.OperationID, e = privacyIntent(
				ctx,
				tx,
				keys,
				r.OwnerID,
				"MEMORY_PRIVATE",
				map[string]any{"memory_id": id, "clear_location": patch.Location.Set},
			)
			out.Status = 202
			if e != nil {
				return out, e
			}
		}
		return out, auditChange(ctx, tx, r.OwnerID, c.Actor, "memory.updated", "memory", id, version+1, memory.ChangedFields(before, r.Input))
	})
}

func readyMedia(ctx context.Context, tx pgx.Tx, id string) (bool, error) {
	var ready bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.attachment_slots WHERE memory_id=$1 AND state='READY')`, id).
		Scan(&ready)
	return ready, err
}

func checkContent(ctx context.Context, tx pgx.Tx, r memory.Record) error {
	if !r.RequiresReadyMedia() {
		return nil
	}
	ready, err := readyMedia(ctx, tx, r.ID)
	if err != nil {
		return err
	}
	return r.ValidatePublication(ready)
}

func (s *Store) TransitionMemory(
	ctx context.Context,
	c memory.Command,
	id string,
	version int64,
	action string,
	keys security.Keyring,
) (memory.Mutation, error) {
	var err error
	c, err = s.collaborationCommand(ctx, c, id, nil)
	if err != nil {
		return memory.Mutation{}, err
	}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		if err := verifyCollaborationLocks(ctx, tx, c, id, nil); err != nil {
			return memory.Mutation{}, err
		}
		r, err := lockedEditableMemory(ctx, tx, c.Actor, id)
		if err != nil {
			return memory.Mutation{}, err
		}
		// Query facts under the same owner/memory locks as the policy and write.
		ready := false
		if (action == "publish" || action == "restore") && !r.HasText() {
			ready, err = readyMedia(ctx, tx, id)
			if err != nil {
				return memory.Mutation{}, err
			}
		}
		change, err := r.Transition(version, action, time.Now(), ready)
		if err != nil {
			return memory.Mutation{}, err
		}
		_, err = tx.Exec(
			ctx,
			`
			UPDATE app.memories
			SET state_before_trash = CASE
			        WHEN $4 THEN state
			        ELSE state_before_trash
			    END,
			    state = $3,
			    access_category_id = CASE
			        WHEN $5 THEN (
			            SELECT id
			            FROM app.access_categories
			            WHERE owner_id = $2
			                AND is_private_system
			        )
			        ELSE access_category_id
			    END,
			    trashed_at = CASE
			        WHEN $4 THEN now()
			        WHEN $5 THEN NULL
			        ELSE trashed_at
			    END,
			    purge_after = CASE
			        WHEN $4 THEN now() + ($7::double precision * interval '1 second')
			        WHEN $5 THEN NULL
			        WHEN $6 THEN now()
			        ELSE purge_after
			    END,
			    lifecycle_generation = lifecycle_generation + CASE
			        WHEN $4
			        OR $5
			        OR $6 THEN 1
			        ELSE 0
			    END,
			    version = version + 1,
			    updated_at = now()
			WHERE id = $1
			`,
			id,
			r.OwnerID,
			change.State,
			change.EnterTrash,
			change.Restore,
			change.Purge,
			memory.TrashRetention.Seconds(),
		)
		out := memory.Mutation{ID: id, Status: 200}
		if err != nil {
			return out, err
		}
		if change.PrivacyIntent != "" {
			out.OperationID, err = privacyIntent(
				ctx,
				tx,
				keys,
				r.OwnerID,
				change.PrivacyIntent,
				map[string]string{"memory_id": id},
			)
			out.Status = 202
			if err != nil {
				return out, err
			}
		}
		if err = s.fenceMemoryAttachments(ctx, tx, r, change, out.OperationID); err != nil {
			return out, err
		}
		return out, auditAs(ctx, tx, r.OwnerID, c.Actor, "memory."+action, "memory", id, version+1)
	})
}

const filterSQL = `
(
    (
        (
            $7 = 'draft'
            AND m.state = 'DRAFT'
        )
        OR (
            $7 = 'trashed'
            AND m.state = 'TRASHED'
        )
    )
    AND (m.owner_id = $1 OR app.can_edit_memory($1,m))
    OR (
        $7 = ''
        AND app.can_view_memory ($1, m)
    )
)
AND (
    ($6 <> '' AND $7 = '')
    OR ($2 = 'all' AND (m.owner_id=$1 OR app.can_edit_memory($1,m)))
    OR (
        $2 = 'me'
        AND (m.owner_id = $1 OR app.can_edit_memory($1,m))
    )
    OR (
        $2 = 'friends'
        AND m.owner_id <> $1
    )
)
AND (
    $3 = ''
    OR ($6 = '' AND m.owner_id = NULLIF($3, '')::uuid)
    OR ($6 <> '' AND EXISTS(SELECT 1 FROM app.collections c WHERE c.id=NULLIF($6,'')::uuid AND c.owner_id=NULLIF($3,'')::uuid))
)
AND (
    $4 = ''
    OR m.access_category_id = NULLIF($4, '')::uuid
)
AND (
    $5 = ''
    OR EXISTS (
        SELECT 1
        FROM app.memory_tags mt
        WHERE mt.memory_id = m.id
            AND mt.tag_id = NULLIF($5, '')::uuid
    )
)
AND (
    $6 = ''
    OR EXISTS (
        SELECT 1
        FROM app.collection_memories cm
            JOIN app.collections c ON c.id=cm.collection_id
        WHERE (m.owner_id=$1 OR app.can_view_collection($1,c,m.state)) AND cm.memory_id = m.id
            AND cm.collection_id = NULLIF($6, '')::uuid
    )
)
AND (
    $8 = ''
    OR m.search_document @@ plainto_tsquery('simple', $8)
)
AND (
    $9 = ''
    OR m.capture_local >= NULLIF($9, '')::timestamp
)
AND (
    $10 = ''
    OR m.capture_local < NULLIF($10, '')::timestamp
)
AND (
    NOT $11
    OR (
        m.owner_id = $1
        AND m.approved_location IS NULL
    )
)
AND (
    $12 = ''
    OR EXISTS (
        SELECT 1
        FROM app.attachment_slots a
        WHERE a.memory_id = m.id
            AND a.kind = $12
            AND (
                a.state = 'READY'
                OR (
                    a.owner_id = $1
                    AND a.state IN ('AWAITING_UPLOAD', 'VERIFYING', 'PROCESSING', 'FAILED')
                )
            )
    )
)
AND (
    NOT $13
    OR (
        CASE
            WHEN $14::float8 <= $16::float8 THEN m.approved_location && ST_MakeEnvelope ($14, $15, $16, $17, 4326)
            ELSE m.approved_location && ST_MakeEnvelope ($14, $15, 180, $17, 4326)
            OR m.approved_location && ST_MakeEnvelope (-180, $15, $16, $17, 4326)
        END
    )
)
AND (
    NOT $18
    OR m.state = 'PUBLISHED'
)
`

func filterArgs(actor string, f memory.Filter) []any {
	b := memory.Bounds{}
	if f.Bounds != nil {
		b = *f.Bounds
	}
	return []any{
		actor,
		f.Owner,
		f.AuthorID,
		f.CategoryID,
		f.TagID,
		f.CollectionID,
		f.State,
		f.Query,
		f.From,
		f.To,
		f.WithoutLocation,
		f.MediaKind,
		f.Bounds != nil,
		b.West,
		b.South,
		b.East,
		b.North,
		f.PublishedOnly,
	}
}

func (s *Store) ListMemories(
	ctx context.Context,
	actor string,
	f memory.Filter,
	limit int,
	cursor string,
	keys security.Keyring,
) (memory.Page, error) {
	page := memory.Page{Items: []memory.Record{}}
	encoded, e := json.Marshal(f)
	if e != nil {
		return page, e
	}
	filter := security.HexHash(encoded)
	now := time.Now().UTC()
	c := security.Cursor{
		Actor:     actor,
		Filter:    filter,
		Cutoff:    now,
		CreatedAt: now,
		ID:        "ffffffff-ffff-ffff-ffff-ffffffffffff",
		ExpiresAt: now.Add(15 * time.Minute),
	}
	if cursor != "" {
		c, e = keys.DecodeCursor(cursor, actor, filter, now)
		if e != nil {
			return page, fault.New("invalid_cursor")
		}
	}
	args := append(filterArgs(actor, f), c.Cutoff, c.CreatedAt, c.ID, limit+1)
	rows, e := s.Pool.Query(
		ctx,
		`SELECT `+memoryJSON+` FROM app.memories m WHERE (`+filterSQL+`)
            AND m.created_at <= $19
            AND (m.created_at, m.id) < ($20, $21::uuid)
        ORDER BY m.created_at DESC, m.id DESC
        LIMIT $22
        `,
		args...)
	if e != nil {
		return page, Translate(e)
	}
	defer rows.Close()
	for rows.Next() {
		var b []byte
		var r memory.Record
		if e = rows.Scan(&b); e != nil {
			return page, e
		}
		if e = json.Unmarshal(b, &r); e != nil {
			return page, e
		}
		if r.State == "TRASHED" {
			r.Input = memory.Input{Title: r.Title}
			r.Media = []json.RawMessage{}
		} // Trash has its own owner-only metadata DTO.
		page.Items = append(page.Items, r)
	}
	if e = rows.Err(); e != nil {
		return page, Translate(e)
	}
	if len(page.Items) > limit {
		page.Items = page.Items[:limit]
		last := page.Items[limit-1]
		c.CreatedAt = last.CreatedAt
		c.ID = last.ID
		page.NextCursor, e = keys.EncodeCursor(c)
	}
	return page, e
}

func (s *Store) MapMemories(
	ctx context.Context,
	actor string,
	f memory.Filter,
	b memory.Bounds,
	zoom float64,
	keys security.Keyring,
) ([]memory.MapItem, error) {
	return s.mapMemories(ctx, actor, f, b, zoom, keys, nil)
}

func (s *Store) mapMemories(
	ctx context.Context,
	actor string,
	f memory.Filter,
	b memory.Bounds,
	zoom float64,
	keys security.Keyring,
	ids []string,
) ([]memory.MapItem, error) {
	// Grid size adapts to density. Every aggregate is built from the authorized
	// materialized relation, including centroid/count/bounds. No hidden point can
	// influence the public result. The final coarse grid covers the whole planet.
	// Globe zoom is latitude-dependent and may be below the renderer's nominal
	// minimum. Every nonpositive zoom uses the world overview grid; clamp before
	// exponentiation so even extreme finite input cannot underflow the divisor.
	// Dyadic cells are nested: each parent is exactly four child cells. A
	// fractional zoom must not shift every cell boundary and regroup points.
	// At an integer zoom the cell is about 64 screen pixels at the equator,
	// giving the 54px photo markers room before the next level opens.
	cell := 360 / math.Pow(2, math.Min(25, math.Floor(math.Max(0, zoom)))+3)
	for range 24 {
		args := append(filterArgs(actor, f), b.West, b.South, b.East, b.North, cell, ids)
		rows, e := s.Pool.Query(ctx, `
		WITH
		    visible AS MATERIALIZED (
		        SELECT m.id,
		            m.title,
		            ST_X (m.approved_location) x,
		            ST_Y (m.approved_location) y
		        FROM app.memories m
		        WHERE (
		`+filterSQL+`
		)
		            AND m.state = 'PUBLISHED'
            AND ($24::uuid[] IS NULL OR m.id=ANY($24::uuid[]))
		            AND (
		                CASE
		                    WHEN $19::float8 <= $21::float8 THEN m.approved_location && ST_MakeEnvelope ($19, $20, $21, $22, 4326)
		                    ELSE m.approved_location && ST_MakeEnvelope ($19, $20, 180, $22, 4326)
		                    OR m.approved_location && ST_MakeEnvelope (-180, $20, $21, $22, 4326)
		                END
		            )
		    )
		SELECT count(*)::int,
		    min(id::text),
		    CASE
		        WHEN count(*) = 1 THEN min(title)
		        ELSE ''
		    END,
		    avg(x),
		    avg(y),
		    min(x),
		    min(y),
		    max(x),
		    max(y)
		FROM visible
		GROUP BY floor((x + 180) / $23::float8),
		    floor((y + 90) / $23::float8)
		LIMIT 501
		`, args...)
		if e != nil {
			return nil, Translate(e)
		}
		items := []memory.MapItem{}
		for rows.Next() {
			var item memory.MapItem
			if e = rows.Scan(
				&item.Count,
				&item.ID,
				&item.Title,
				&item.Lon,
				&item.Lat,
				&item.Bounds.West,
				&item.Bounds.South,
				&item.Bounds.East,
				&item.Bounds.North,
			); e != nil {
				rows.Close()
				return nil, e
			}
			item.Type = "pin"
			if item.Count > 1 {
				item.Type = "cluster"
				item.ID = ""
			}
			items = append(items, item)
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return nil, Translate(e)
		}
		if len(items) <= 500 {
			for i := range items {
				if items[i].Type == "cluster" {
					payload, _ := json.Marshal(struct {
						Filter memory.Filter `json:"filter"`
						Bounds memory.Bounds `json:"bounds"`
					}{f, items[i].Bounds})
					items[i].Token, e = keys.EncodeCursor(
						security.Cursor{
							Actor:     actor,
							Filter:    "cluster-v1:" + string(payload),
							ID:        uuid.NewString(),
							ExpiresAt: time.Now().Add(10 * time.Minute),
						},
					)
					if e != nil {
						return nil, e
					}
				}
			}
			if zoom >= 7 {
				if e := s.mapPreviews(ctx, actor, f, items, ids); e != nil {
					return nil, e
				}
			}
			return items, nil
		}
		cell *= 2
	}
	return nil, fmt.Errorf("grid budget exhausted")
}
