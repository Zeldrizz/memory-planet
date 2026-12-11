package postgres

import (
	"context"
	"errors"
	"reflect"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/discovery"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func restoreArchiveCandidate(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	id string,
) (wire.ArchiveCandidate, error) {
	c := wire.ArchiveCandidate{Stamp: stamp}
	w := &c.Workflow
	err := tx.QueryRow(ctx, `SELECT id::text,owner_id::text,kind,generation,owner_generation,recovery_epoch::text,state,phase,version,admitted,expires_at FROM app.workflows WHERE id=$1 AND NOT closed`, id).
		Scan(&w.ID, &w.OwnerID, &w.Kind, &w.Generation, &w.OwnerGeneration, &w.RecoveryEpoch, &c.State, &c.Phase, &c.Version, &c.Admitted, &c.ExpiresAt)
	if err != nil {
		return c, err
	}
	c.ExpiresAt = c.ExpiresAt.UTC()
	if c.RequiresSource() {
		if w.Kind == "EXPORT" {
			var o archives.Output
			if err = tx.QueryRow(ctx, `SELECT output FROM app.workflows WHERE id=$1`, id).
				Scan(&o); err != nil {
				return c, err
			}
			if !o.Ready {
				return c, errors.New("published export lacks ready output")
			}
			c.SourceID, c.Bytes, c.SHA256 = o.ID, o.Bytes, o.SHA256
		} else {
			err = tx.QueryRow(ctx, `SELECT upload_id::text,verified_bytes,verified_sha256 FROM app.import_sources WHERE workflow_id=$1`, id).
				Scan(&c.SourceID, &c.Bytes, &c.SHA256)
			if err != nil {
				return c, err
			}
		}
	}
	if !c.Valid() {
		return c, errors.New("invalid active archive")
	}
	return c, nil
}

func RestoredArchiveCandidates(
	ctx context.Context,
	tx pgx.Tx,
	after string,
) (wire.ArchiveCandidatePage, error) {
	out := wire.ArchiveCandidatePage{Items: []wire.ArchiveCandidate{}}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	if after != "" && !discovery.ValidID(after) {
		return out, errors.New("invalid archive classification cursor")
	}
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return out, err
	}
	rows, err := tx.Query(
		ctx,
		`SELECT id::text FROM app.workflows WHERE NOT closed AND ($1='' OR id>nullif($1,'')::uuid) ORDER BY id LIMIT 65`,
		after,
	)
	if err != nil {
		return out, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return out, err
	}
	for _, id := range ids {
		if len(out.Items) == 64 {
			out.Next = out.Items[63].Workflow.ID
			break
		}
		c, err := restoreArchiveCandidate(ctx, tx, stamp, id)
		if err != nil {
			return out, err
		}
		out.Items = append(out.Items, c)
	}
	return out, nil
}

func ClassifyRestoredArchive(
	ctx context.Context,
	tx pgx.Tx,
	a wire.ArchiveAssessment,
) (wire.ArchiveDisposition, error) {
	out := wire.ArchiveDisposition{Assessment: a}
	c := a.Candidate
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	if !c.Valid() || c.Stamp != stamp || a.Owner != "media" ||
		(a.Source != "VERIFIED" && a.Source != "ABSENT" && a.Source != "INTERRUPTED") ||
		(c.RequiresSource() == (a.Source == "INTERRUPTED")) {
		return out, errors.New("invalid archive assessment")
	}
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return out, err
	}
	var saved wire.ArchiveDisposition
	err = tx.QueryRow(ctx, `SELECT record FROM app.restore_archive_dispositions WHERE restore_id=$1 AND workflow_id=$2`, stamp.RestoreID, c.Workflow.ID).
		Scan(&saved)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	if err == nil && saved.Outcome != "KEEP" {
		if !reflect.DeepEqual(saved.Assessment, a) {
			return out, errors.New("archive classification replay changed")
		}
		var valid bool
		if err = tx.QueryRow(ctx, `SELECT closed AND state=$2 AND generation=$3 AND owner_id=$4 FROM app.workflows WHERE id=$1`, c.Workflow.ID, saved.Outcome, c.Workflow.Generation+1, c.Workflow.OwnerID).
			Scan(&valid); err != nil {
			return out, err
		}
		if !valid {
			return out, errors.New("classified terminal archive changed")
		}
		return saved, nil
	}
	current, err := restoreArchiveCandidate(ctx, tx, stamp, c.Workflow.ID)
	if err != nil {
		return out, err
	}
	if current != c {
		return out, errors.New("canonical archive changed during classification")
	}
	var expired bool
	if err = tx.QueryRow(ctx, `SELECT expires_at<=now() FROM app.workflows WHERE id=$1`, c.Workflow.ID).
		Scan(&expired); err != nil {
		return out, err
	}
	out.Outcome = "KEEP"
	if expired {
		out.Outcome = "EXPIRED"
	} else if a.Source != "VERIFIED" {
		out.Outcome = "FAILED"
	}
	if out.Outcome != "KEEP" {
		_, err = tx.Exec(
			ctx,
			`UPDATE app.workflows SET state=$2,closed=true,phase='CLEANUP',generation=generation+1,version=version+1,cleanup_complete=false,reports_retained=CASE WHEN $2='EXPIRED' THEN false ELSE reports_retained END,error_code=CASE WHEN $2='FAILED' THEN 'processing_interrupted' ELSE NULL END,lease_token=NULL,lease_until=NULL,attempts=0,available_at=now(),updated_at=now() WHERE id=$1`,
			c.Workflow.ID,
			out.Outcome,
		)
		if err != nil {
			return out, err
		}
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.restore_archive_dispositions(restore_id,workflow_id,record) VALUES($1,$2,$3) ON CONFLICT(restore_id,workflow_id) DO UPDATE SET record=excluded.record`,
		stamp.RestoreID,
		c.Workflow.ID,
		out,
	)
	return out, err
}
