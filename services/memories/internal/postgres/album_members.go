package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"

	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

func memberCommand(c memory.Command, members []library.Member) memory.Command {
	for _, member := range members {
		c.LockParticipants = append(c.LockParticipants, member.UserID)
	}
	return c
}

// The command holds the album owner's account lock, shared by friendship/block
// mutations and all collaborative writes. Permissions cannot change mid-write.
func saveAlbumMembers(ctx context.Context, tx pgx.Tx, owner, album string, members []library.Member) error {
	if members == nil {
		return nil
	}
	raw, err := json.Marshal(members)
	if err != nil {
		return err
	}
	var allowed bool
	if err = tx.QueryRow(ctx, `SELECT NOT EXISTS (
        SELECT 1 FROM jsonb_to_recordset($2::jsonb) AS member(user_id uuid,role text)
        WHERE NOT app.active_friends($1,member.user_id)
    )`, owner, raw).Scan(&allowed); err != nil {
		return err
	}
	if !allowed {
		return fault.Invalid("members", "Выберите человека из списка друзей.")
	}
	if _, err = tx.Exec(ctx, `DELETE FROM app.collection_members WHERE collection_id=$1`, album); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO app.collection_members(collection_id,user_id,role)
        SELECT $1,member.user_id,member.role
        FROM jsonb_to_recordset($2::jsonb) AS member(user_id uuid,role text)
        ORDER BY member.user_id`, album, raw); err != nil {
		return err
	}
	return nil
}

func albumMembersChanged(ctx context.Context, tx pgx.Tx, album string, members []library.Member) (bool, error) {
	if members == nil {
		return false, nil
	}
	raw, err := json.Marshal(members)
	if err != nil {
		return false, err
	}
	var changed bool
	err = tx.QueryRow(ctx, `SELECT coalesce(jsonb_agg(jsonb_build_object('user_id',user_id,'role',role) ORDER BY user_id),'[]'::jsonb) <> $2::jsonb
        FROM app.collection_members WHERE collection_id=$1`, album, raw).Scan(&changed)
	return changed, err
}

// A record has one storage owner. Every selected album must belong to that
// same owner; ownership cannot be inferred from whichever album is listed first.
func creationOwner(ctx context.Context, tx pgx.Tx, actor string, albums []string) (string, error) {
	owner := ""
	for _, id := range albums {
		var albumOwner string
		var allowed bool
		err := tx.QueryRow(ctx, `
            SELECT owner_id::text, app.can_contribute_collection($1,c)
            FROM app.collections c WHERE id=$2`, actor, id).Scan(&albumOwner, &allowed)
		if err != nil {
			return "", err
		}
		if !allowed {
			return "", fault.New("operation_not_allowed")
		}
		if owner != "" && owner != albumOwner {
			return "", fault.Invalid("collection_ids", "Выберите альбомы одного владельца.")
		}
		owner = albumOwner
	}
	if owner == "" {
		owner = actor
	}
	return owner, nil
}
