package postgres

import (
	"context"
	"encoding/json"
	"strconv"

	"github.com/jackc/pgx/v5"

	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

const importStatusColumns = `jsonb_build_object('id',w.id,'state',w.state,'counts',w.counts,
 'manifest_version',1,'created_at',w.created_at,'expires_at',w.expires_at,'error_code',w.error_code,
 'validation',coalesce(w.validation,'{}'::jsonb),'upload_id',s.upload_id,'version',w.version)`

func (s *Store) ImportList(ctx context.Context, status identity.AccountStatus) ([]json.RawMessage, error) {
	out := []json.RawMessage{}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT `+importStatusColumns+` FROM app.workflows w
   JOIN app.import_sources s ON s.workflow_id=w.id
   WHERE w.owner_id=$1 AND w.kind='IMPORT' AND w.admitted ORDER BY w.created_at DESC,w.id DESC LIMIT 50`, status.ID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var item json.RawMessage
			if err = rows.Scan(&item); err != nil {
				return err
			}
			out = append(out, item)
		}
		return rows.Err()
	})
	return out, err
}

func (s *Store) ImportItems(
	ctx context.Context,
	status identity.AccountStatus,
	id string,
	after int64,
) (map[string]any, error) {
	items := []json.RawMessage{}
	next := ""
	if after < 0 {
		return nil, fault.New("invalid_cursor")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		var state string
		if err := tx.QueryRow(ctx, `SELECT state FROM app.workflows WHERE id=$1 AND owner_id=$2
   AND kind='IMPORT' AND admitted`, id, status.ID).Scan(&state); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT ordinal,jsonb_build_object('source_item_key',source_key,
   'title',source_snapshot->>'title','memory_id',memory_id,
   'status',CASE WHEN $3='CANCELLED' AND state<>'APPLIED' THEN 'CANCELLED' ELSE state END,
   'error_code',CASE WHEN $3='CANCELLED' AND state<>'APPLIED' THEN 'import_cancelled' ELSE error_code END)
   FROM app.import_items WHERE workflow_id=$1 AND ordinal>$2 ORDER BY ordinal LIMIT 51`, id, after, state)
		if err != nil {
			return err
		}
		defer rows.Close()
		var last int64
		for rows.Next() {
			var ordinal int64
			var item json.RawMessage
			if err = rows.Scan(&ordinal, &item); err != nil {
				return err
			}
			if len(items) == 50 {
				next = strconv.FormatInt(last, 10)
				return nil
			}
			items = append(items, item)
			last = ordinal
		}
		return rows.Err()
	})
	return map[string]any{"items": items, "next_cursor": next}, err
}
