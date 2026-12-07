package restorearchives

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// FinalVerifiers validate current owner state using already accepted, immutable
// admissions. They must not classify unseen workflows or invent peer receipts.
type FinalVerifiers struct {
	Closure      func(context.Context, pgx.Tx, wire.ArchiveClosure) error
	Export       func(context.Context, pgx.Tx, wire.ArchiveExport) error
	Import       func(context.Context, pgx.Tx, wire.ArchiveImport) error
	Continuation func(context.Context, pgx.Tx, wire.ImportContinuation) error
}

type graphRow struct {
	ID, Kind string
	Raw      json.RawMessage
	Complete bool
}

func FinalGraph(
	ctx context.Context,
	tx pgx.Tx,
	verify FinalVerifiers,
	peer *wire.ArchiveGraph,
) (wire.ArchiveGraph, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	out := wire.ArchiveGraph{Stamp: stamp}
	if err != nil {
		return out, err
	}
	if verify.Closure == nil || verify.Export == nil || verify.Import == nil || verify.Continuation == nil {
		return out, errors.New("archive verifiers missing")
	}
	h := sha256.New()
	after := ""
	for {
		rows, err := tx.Query(ctx, `SELECT workflow_id::text,kind,record,complete FROM (
 SELECT workflow_id,'CLOSURE' AS kind,record,complete FROM app.restore_archive_closures WHERE restore_id=$1
 UNION ALL SELECT workflow_id,'EXPORT',record,complete FROM app.restore_archive_exports WHERE restore_id=$1
 UNION ALL SELECT workflow_id,'IMPORT',record,complete FROM app.restore_archive_imports WHERE restore_id=$1
 UNION ALL SELECT workflow_id,'CONTINUATION',record,true FROM app.restore_import_continuations WHERE restore_id=$1
 ) records WHERE $2='' OR workflow_id>nullif($2,'')::uuid ORDER BY workflow_id,kind LIMIT 128`, stamp.RestoreID, after)
		if err != nil {
			return out, err
		}
		batch, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (graphRow, error) {
			var v graphRow
			err := r.Scan(&v.ID, &v.Kind, &v.Raw, &v.Complete)
			return v, err
		})
		if err != nil {
			return out, err
		}
		if len(batch) == 0 {
			break
		}
		for _, r := range batch {
			if r.ID <= after || !r.Complete {
				return out, errors.New("duplicate or incomplete archive agreement")
			}
			var canonical []byte
			var itemStamp wire.Stamp
			var itemID string
			switch r.Kind {
			case "CLOSURE":
				var v wire.ArchiveClosure
				if err = json.Unmarshal(r.Raw, &v); err == nil && v.Valid() {
					itemID = v.Workflow.ID
					itemStamp = v.Stamp
					canonical, err = json.Marshal(v)
					if err == nil {
						err = verify.Closure(ctx, tx, v)
					}
				}
			case "EXPORT":
				var v wire.ArchiveExport
				if err = json.Unmarshal(r.Raw, &v); err == nil && v.Valid() {
					itemID = v.Workflow.ID
					itemStamp = v.Stamp
					canonical, err = json.Marshal(v)
					if err == nil {
						err = verify.Export(ctx, tx, v)
					}
				}
			case "IMPORT":
				var v wire.ArchiveImport
				if err = json.Unmarshal(r.Raw, &v); err == nil && v.Valid() {
					itemID = v.Workflow.ID
					itemStamp = v.Stamp
					canonical, err = json.Marshal(v)
					if err == nil {
						err = verify.Import(ctx, tx, v)
					}
				}
			case "CONTINUATION":
				var v wire.ImportContinuation
				if err = json.Unmarshal(r.Raw, &v); err == nil && v.Valid() {
					itemID = v.Import.Workflow.ID
					itemStamp = v.Import.Stamp
					canonical, err = json.Marshal(v)
					if err == nil {
						err = verify.Continuation(ctx, tx, v)
					}
				}
			}
			if err != nil {
				return out, err
			}
			if itemID != r.ID || itemStamp != stamp || len(canonical) == 0 {
				return out, errors.New("invalid archive graph record")
			}
			// A workflow belongs to exactly one final disposition. A duplicate just over
			// a page boundary must not be skipped by the workflow-only cursor.
			var copies int
			if err = tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.restore_archive_closures WHERE restore_id=$1 AND workflow_id=$2)+(SELECT count(*) FROM app.restore_archive_exports WHERE restore_id=$1 AND workflow_id=$2)+(SELECT count(*) FROM app.restore_archive_imports WHERE restore_id=$1 AND workflow_id=$2)+(SELECT count(*) FROM app.restore_import_continuations WHERE restore_id=$1 AND workflow_id=$2)`, stamp.RestoreID, r.ID).
				Scan(&copies); err != nil {
				return out, err
			}
			if copies != 1 {
				return out, errors.New("ambiguous archive disposition")
			}
			fmt.Fprintf(h, "%s:%s:", r.ID, r.Kind)
			h.Write(canonical)
			h.Write([]byte{'\n'})
			out.Count++
			after = r.ID
		}
	}
	out.SHA256 = hex.EncodeToString(h.Sum(nil))
	if peer != nil && (!peer.Valid() || *peer != out) {
		return out, errors.New("archive owners disagree")
	}
	return out, nil
}
