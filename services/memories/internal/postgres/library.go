package postgres

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

// Table names come only from this closed enum, never from request text.
func libraryTable(kind library.Kind) string {
	switch kind {
	case library.Category:
		return "app.access_categories"
	case library.Group:
		return "app.audience_groups"
	case library.Tag:
		return "app.tags"
	case library.Collection:
		return "app.collections"
	}
	return ""
}

func (s *Store) Library(
	ctx context.Context,
	actor string,
	kind library.Kind,
	id string,
) ([]library.Node, error) {
	if id == "" {
		return nil, fault.New("invalid_request")
	}
	return s.libraryRows(ctx, actor, kind, id, paging.Query{Limit: 1}, kind == library.Collection)
}

func (s *Store) LibraryPage(
	ctx context.Context,
	actor string,
	kind library.Kind,
	q paging.Query,
) ([]library.Node, error) {
	return s.libraryRows(ctx, actor, kind, "", q, false)
}

// AvailableCollections includes readable shared albums, even when still empty.
func (s *Store) AvailableCollections(ctx context.Context, actor string, q paging.Query) ([]library.Node, error) {
	return s.libraryRows(ctx, actor, library.Collection, "", q, true)
}

func (s *Store) libraryRows(
	ctx context.Context,
	actor string,
	kind library.Kind,
	id string,
	q paging.Query,
	shared bool,
) ([]library.Node, error) {
	table := libraryTable(kind)
	if table == "" {
		return nil, fault.New("invalid_request")
	}
	name, description, private, groups, count := "n.name", "n.description", "false", "'[]'::jsonb", "0"
	if kind == library.Tag {
		description = "''"
	}
	sharing, category := "false", "''"
	collaboration, editable, ownerName := "false", "false", "''"
	members := "'[]'::jsonb"
	predicate := "n.owner_id=$1"
	if kind == library.Collection {
		sharing, category = "n.share_with_friends", "coalesce(n.access_category_id::text,'')"
		collaboration, editable = "n.collaborative", "app.can_contribute_collection($1,n)"
		ownerName = "coalesce((SELECT display_name FROM app.subjects WHERE id=n.owner_id),'')"
		members = "CASE WHEN n.owner_id=$1 THEN coalesce((SELECT jsonb_agg(jsonb_build_object('user_id',user_id,'role',role) ORDER BY user_id) FROM app.collection_members WHERE collection_id=n.id),'[]'::jsonb) ELSE '[]'::jsonb END"
		if shared {
			predicate = "(n.owner_id=$1 OR app.can_view_collection($1,n,'PUBLISHED'))"
		}
		name = "n.title"
		count = "(SELECT count(*) FROM app.collection_memories cm JOIN app.memories m ON m.id=cm.memory_id WHERE cm.collection_id=n.id AND app.can_view_memory($1,m))"
	}
	if kind == library.Category {
		private = "n.is_private_system"
		groups = "coalesce((SELECT jsonb_agg(group_id ORDER BY group_id) FROM app.category_group_grants WHERE category_id=n.id),'[]')"
		count = "(SELECT count(*) FROM app.memories WHERE access_category_id=n.id AND state IN ('DRAFT','PUBLISHED'))"
	}
	rows, e := s.Pool.Query(
		ctx,
		`SELECT n.id::text,`+name+`,`+description+`,n.version,`+private+`,`+groups+`,`+count+`,`+sharing+`,`+category+`,`+collaboration+`,`+editable+`,n.owner_id::text,`+ownerName+`,`+members+` FROM `+table+`
		n
		WHERE `+predicate+`
		    AND (
		        $2 = ''
		        OR n.id = NULLIF($2, '')::uuid
		    )
		    AND (
		        $3 = ''
		        OR n.id > NULLIF($3, '')::uuid
		    )
		    AND (
		        $2 <> ''
		        OR n.created_at <= $4
		    )
		ORDER BY n.id
		LIMIT $5
		`,
		actor,
		id,
		q.After,
		q.Cutoff,
		q.Limit+1,
	)
	if e != nil {
		return nil, Translate(e)
	}
	defer rows.Close()
	out := []library.Node{}
	for rows.Next() {
		var n library.Node
		var b, membership []byte
		if e = rows.Scan(&n.ID, &n.Name, &n.Description, &n.Version, &n.Private, &b, &n.Count, &n.ShareWithFriends, &n.CategoryID, &n.Collaborative, &n.CanEdit, &n.OwnerID, &n.OwnerName, &membership); e != nil {
			return nil, e
		}
		if e = json.Unmarshal(b, &n.GroupIDs); e != nil {
			return nil, e
		}
		if err := json.Unmarshal(membership, &n.Members); err != nil {
			return nil, err
		}
		if kind == library.Collection {
			n.Title = n.Name
		}
		out = append(out, n)
	}
	if e = rows.Err(); e != nil {
		return nil, Translate(e)
	}
	if id != "" && len(out) == 0 {
		return nil, fault.New("resource_not_found")
	}
	return out, nil
}

func (s *Store) CreateLibrary(
	ctx context.Context,
	c memory.Command,
	kind library.Kind,
	in library.Input,
) (memory.Mutation, error) {
	if e := in.Validate(kind); e != nil {
		return memory.Mutation{}, e
	}
	table := libraryTable(kind)
	if table == "" {
		return memory.Mutation{}, fault.New("invalid_request")
	}
	return s.command(ctx, memberCommand(c, in.Members), func(tx pgx.Tx) (memory.Mutation, error) {
		var count int
		if e := tx.QueryRow(ctx, `SELECT count(*) FROM `+table+` WHERE owner_id=$1`, c.Actor).
			Scan(&count); e != nil {
			return memory.Mutation{}, e
		}
		if count >= 1000 {
			return memory.Mutation{}, fault.Invalid("name", "Достигнут лимит 1000 объектов этого типа.")
		}
		id := uuid.NewString()
		var e error
		if kind == library.Collection {
			_, e = tx.Exec(
				ctx,
				`INSERT INTO app.collections(id,owner_id,title,description,share_with_friends,access_category_id,collaborative)
                VALUES($1,$2,$3,$4,$5,NULLIF($6,'')::uuid,$7)`,
				id, c.Actor, in.Name, in.Description, in.ShareWithFriends, in.CategoryID, in.Collaborative,
			)
		} else if kind == library.Tag {
			_, e = tx.Exec(
				ctx,
				`INSERT INTO app.tags(id,owner_id,name,normalized_name) VALUES($1,$2,$3,$4)`,
				id,
				c.Actor,
				in.Name,
				strings.ToLower(in.Name),
			)
		} else {
			_, e = tx.Exec(
				ctx,
				`INSERT INTO `+table+`(id,owner_id,name,normalized_name,description) VALUES($1,$2,$3,$4,$5)`,
				id,
				c.Actor,
				in.Name,
				strings.ToLower(in.Name),
				in.Description,
			)
		}
		if e != nil {
			return memory.Mutation{}, e
		}
		if kind == library.Collection {
			if err := saveAlbumMembers(ctx, tx, c.Actor, id, in.Members); err != nil {
				return memory.Mutation{}, err
			}
		}
		return memory.Mutation{
				ID:     id,
				Status: 201,
			}, audit(
				ctx,
				tx,
				c.Actor,
				string(kind)+".created",
				string(kind),
				id,
				1,
			)
	})
}

func lockLibrary(ctx context.Context, tx pgx.Tx, actor, id string, kind library.Kind, version int64) error {
	table := libraryTable(kind)
	if table == "" {
		return fault.New("invalid_request")
	}
	var actual int64
	if e := tx.QueryRow(ctx, `SELECT version FROM `+table+` WHERE id=$1 AND owner_id=$2 FOR UPDATE`, id, actor).
		Scan(&actual); e != nil {
		return e
	}
	if actual != version {
		return fault.New("version_conflict")
	}
	return nil
}

func (s *Store) UpdateLibrary(
	ctx context.Context,
	c memory.Command,
	id string,
	v int64,
	kind library.Kind,
	in library.Input,
	keys security.Keyring,
) (memory.Mutation, error) {
	if e := in.Validate(kind); e != nil {
		return memory.Mutation{}, e
	}
	return s.command(ctx, memberCommand(c, in.Members), func(tx pgx.Tx) (memory.Mutation, error) {
		out := memory.Mutation{ID: id, Status: 200}
		if e := lockLibrary(ctx, tx, c.Actor, id, kind, v); e != nil {
			return out, e
		}
		var e error
		if kind == library.Collection {
			var changed bool
			if e = tx.QueryRow(ctx, `SELECT share_with_friends IS DISTINCT FROM $2
                OR coalesce(access_category_id::text,'') IS DISTINCT FROM $3
                OR collaborative IS DISTINCT FROM $4
                FROM app.collections WHERE id=$1`, id, in.ShareWithFriends, in.CategoryID, in.Collaborative).Scan(&changed); e != nil {
				return out, e
			}
			membershipChanged, err := albumMembersChanged(ctx, tx, id, in.Members)
			if err != nil {
				return out, err
			}
			changed = changed || membershipChanged
			if changed {
				out.OperationID, e = privacyIntent(ctx, tx, keys, c.Actor, "COLLECTION_PRIVATE", map[string]string{"collection_id": id})
				if e != nil {
					return out, e
				}
				out.Status = 202
			}
			_, e = tx.Exec(ctx, `
			UPDATE app.collections
			SET title = $3,
			    description = $4,
                share_with_friends = $5,
                access_category_id = NULLIF($6,'')::uuid,
                collaborative = $7,
			    version = version + 1,
			    updated_at = now()
			WHERE id = $1
			    AND owner_id = $2
			`, id, c.Actor, in.Name, in.Description, in.ShareWithFriends, in.CategoryID, in.Collaborative)
			if e == nil {
				e = saveAlbumMembers(ctx, tx, c.Actor, id, in.Members)
			}
		} else if kind == library.Tag {
			_, e = tx.Exec(
				ctx,
				`
				UPDATE app.tags
				SET name = $3,
				    normalized_name = $4,
				    version = version + 1,
				    updated_at = now()
				WHERE id = $1
				    AND owner_id = $2
				`,
				id,
				c.Actor,
				in.Name,
				strings.ToLower(in.Name),
			)
		} else {
			_, e = tx.Exec(
				ctx,
				`UPDATE `+libraryTable(
					kind,
				)+`
				SET name = $3,
				    normalized_name = $4,
				    description = $5,
				    version = version + 1,
				    updated_at = now()
				WHERE id = $1
				    AND owner_id = $2
				`,
				id,
				c.Actor,
				in.Name,
				strings.ToLower(in.Name),
				in.Description,
			)
		}
		if e != nil {
			return out, e
		}
		return out, audit(ctx, tx, c.Actor, string(kind)+".updated", string(kind), id, v+1)
	})
}

func (s *Store) DeleteLibrary(
	ctx context.Context,
	c memory.Command,
	id string,
	v int64,
	kind library.Kind,
	destination string,
	keys security.Keyring,
) (memory.Mutation, error) {
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		out := memory.Mutation{ID: id, Status: 204}
		if e := lockLibrary(ctx, tx, c.Actor, id, kind, v); e != nil {
			return out, e
		}
		if kind == library.Collection {
			if _, e := tx.Exec(ctx, `UPDATE app.memories m SET access_category_id=(
                SELECT id FROM app.access_categories WHERE owner_id=$1 AND is_private_system),
                version=version+1,updated_at=now() WHERE owner_id=$1
                AND EXISTS(SELECT 1 FROM app.collection_memories WHERE collection_id=$2 AND memory_id=m.id)`, c.Actor, id); e != nil {
				return out, e
			}
			var e error
			out.OperationID, e = privacyIntent(ctx, tx, keys, c.Actor, "COLLECTION_PRIVATE", map[string]string{"collection_id": id})
			if e != nil {
				return out, e
			}
			out.Status = 202
		}
		if kind == library.Category {
			var private bool
			if e := tx.QueryRow(ctx, `SELECT is_private_system FROM app.access_categories WHERE id=$1`, id).
				Scan(&private); e != nil {
				return out, e
			}
			if private || destination == id {
				return out, fault.New("operation_not_allowed")
			}
			var count int
			if e := tx.QueryRow(ctx, `SELECT count(*) FROM app.memories WHERE access_category_id=$1`, id).
				Scan(&count); e != nil {
				return out, e
			}
			if count > 0 && destination == "" {
				return out, fault.New("category_not_empty")
			}
			if _, e := tx.Exec(ctx, `UPDATE app.collections SET access_category_id=NULL,collaborative=false,
                version=version+1,updated_at=now() WHERE owner_id=$1 AND access_category_id=$2`, c.Actor, id); e != nil {
				return out, e
			}
			if destination != "" {
				if _, e := tx.Exec(ctx, `
				UPDATE app.memories
				SET access_category_id = $3,
				    version = version + 1,
				    updated_at = now()
				WHERE owner_id = $1
				    AND access_category_id = $2
				`, c.Actor, id, destination); e != nil {
					return out, e
				}
			}
		}
		if kind == library.Category || kind == library.Group {
			var e error
			out.OperationID, e = privacyIntent(
				ctx,
				tx,
				keys,
				c.Actor,
				strings.ToUpper(string(kind))+"_DELETE",
				map[string]string{"id": id},
			)
			out.Status = 202
			if e != nil {
				return out, e
			}
		}
		if _, e := tx.Exec(
			ctx,
			`DELETE FROM `+libraryTable(kind)+` WHERE id=$1 AND owner_id=$2`,
			id,
			c.Actor,
		); e != nil {
			return out, e
		}
		return out, audit(ctx, tx, c.Actor, string(kind)+".deleted", string(kind), id, v+1)
	})
}

func (s *Store) ReplaceGrants(
	ctx context.Context,
	c memory.Command,
	id string,
	v int64,
	groups []string,
	keys security.Keyring,
) (memory.Mutation, error) {
	if e := library.ValidateIDs(groups); e != nil {
		return memory.Mutation{}, e
	}
	return s.command(ctx, c, func(tx pgx.Tx) (memory.Mutation, error) {
		out := memory.Mutation{ID: id, Status: 202}
		if e := lockLibrary(ctx, tx, c.Actor, id, library.Category, v); e != nil {
			return out, e
		}
		var private bool
		if e := tx.QueryRow(ctx, `SELECT is_private_system FROM app.access_categories WHERE id=$1`, id).
			Scan(&private); e != nil {
			return out, e
		}
		if private {
			return out, fault.New("operation_not_allowed")
		}
		if _, e := tx.Exec(ctx, `DELETE FROM app.category_group_grants WHERE category_id=$1`, id); e != nil {
			return out, e
		}
		for _, group := range groups {
			if _, e := tx.Exec(
				ctx,
				`INSERT INTO app.category_group_grants(owner_id,category_id,group_id) VALUES($1,$2,$3)`,
				c.Actor,
				id,
				group,
			); e != nil {
				return out, e
			}
		}
		if _, e := tx.Exec(
			ctx,
			`UPDATE app.access_categories SET version=version+1,updated_at=now() WHERE id=$1`,
			id,
		); e != nil {
			return out, e
		}
		var e error
		out.OperationID, e = privacyIntent(
			ctx,
			tx,
			keys,
			c.Actor,
			"CATEGORY_PRIVATE",
			map[string]string{"category_id": id},
		)
		if e != nil {
			return out, e
		}
		return out, audit(ctx, tx, c.Actor, "category.grants_changed", "category", id, v+1)
	})
}
