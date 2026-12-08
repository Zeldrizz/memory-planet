package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	command "memoryplanet/contracts/command"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/deletion"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

func (s *Store) DeleteAccount(ctx context.Context, session identity.Session, c command.Metadata,
	version, authVersion int64, keys securetoken.Keyring) (command.Mutation, error) {
	return s.command(ctx, session, c, "POST /api/v1/me/deletion", func(tx pgx.Tx) (command.Mutation, error) {
		out := command.Mutation{ID: session.User.ID, Status: 202}
		var generation int64
		err := tx.QueryRow(ctx, `UPDATE app.users SET state='DELETING',auth_version=auth_version+1,
   generation=generation+1,version=version+1,updated_at=now()
   WHERE id=$1 AND state='ACTIVE' AND version=$2 AND auth_version=$3 RETURNING generation`,
			session.User.ID, version, authVersion).Scan(&generation)
		if errors.Is(err, pgx.ErrNoRows) {
			return out, fault.New("version_conflict")
		}
		if err != nil {
			return out, err
		}
		for _, statement := range []string{
			`UPDATE app.sessions SET revoked_at=coalesce(revoked_at,now()) WHERE user_id=$1`,
			`UPDATE app.email_tokens SET invalidated_at=coalesce(invalidated_at,now()) WHERE user_id=$1`,
			`UPDATE app.jobs SET state='CANCELLED',lease_until=NULL,sensitive_payload_encrypted=NULL,
    sensitive_payload_key_id=NULL,updated_at=now() WHERE owner_id=$1 AND kind='MAIL'
    AND state IN('PENDING','RETRY_WAIT','RUNNING','FAILED')`,
			`UPDATE app.account_provisioning SET state='CANCELLED',lease_token=NULL,lease_until=NULL
    WHERE owner_id=$1 AND state='PENDING'`,
		} {
			if _, err = tx.Exec(ctx, statement, session.User.ID); err != nil {
				return out, err
			}
		}
		out.OperationID, err = privacyIntent(ctx, tx, keys, session.User.ID, "ACCOUNT_DELETE", generation,
			map[string]string{"owner_id": session.User.ID})
		if err != nil {
			return out, err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO app.account_deletions(id,owner_id,generation,recovery_epoch)
   VALUES($1,$2,$3,$4)`, out.OperationID, session.User.ID, generation, s.Epoch); err != nil {
			return out, err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO app.account_deletion_participants(workflow_id,participant)
   SELECT $1,unnest(ARRAY['memories','media','archives','discovery'])`, out.OperationID); err != nil {
			return out, err
		}
		if err = audit(ctx, tx, out.ID, "account.deletion_requested", "user", out.ID, version+1); err != nil {
			return out, err
		}
		return out, s.accountEvent(ctx, tx, out.ID, "deletion_requested", version+1, generation)
	})
}

func (s *Store) ClaimDeletion(ctx context.Context) (deletion.Work, error) {
	return s.claimDeletion(ctx, nil, nil)
}

// A routed caller supplies the indexed candidate selected on the owning shard.
// A local caller retains the original queue behavior.
func (s *Store) claimDeletion(ctx context.Context, owner, workflow any) (deletion.Work, error) {
	work := deletion.Work{Lease: uuid.NewString(), Complete: map[string]bool{}}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var blocked bool
		if err := tx.QueryRow(ctx, `SELECT restore_required FROM app.runtime_control WHERE singleton FOR SHARE`).
			Scan(&blocked); err != nil {
			return err
		}
		if blocked {
			return deletion.ErrEmpty
		}
		err := tx.QueryRow(
			ctx,
			`WITH candidate AS (
   SELECT id FROM app.account_deletions WHERE state='PENDING' AND available_at<=clock_timestamp()
    AND (lease_until IS NULL OR lease_until<clock_timestamp()) AND recovery_epoch=$2
    AND ($3::uuid IS NULL OR owner_id=$3) AND ($4::uuid IS NULL OR id=$4)
   ORDER BY available_at,id FOR UPDATE SKIP LOCKED LIMIT 1)
   UPDATE app.account_deletions d SET lease_token=$1,lease_until=clock_timestamp()+interval '90 seconds',attempts=least(attempts,2147483646)+1
   FROM candidate WHERE d.id=candidate.id RETURNING d.id::text,d.owner_id::text,d.generation,d.recovery_epoch::text`,
			work.Lease,
			s.Epoch,
			owner, workflow,
		).Scan(&work.Command.WorkflowID, &work.Command.OwnerID, &work.Command.Generation, &work.Command.RecoveryEpoch)
		if errors.Is(err, pgx.ErrNoRows) {
			return deletion.ErrEmpty
		}
		if err != nil {
			return err
		}
		rows, err := tx.Query(
			ctx,
			`SELECT participant,complete FROM app.account_deletion_participants WHERE workflow_id=$1`,
			work.Command.WorkflowID,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var name string
			var done bool
			if err = rows.Scan(&name, &done); err != nil {
				return err
			}
			work.Complete[name] = done
		}
		return rows.Err()
	})
	return work, err
}

func deletionFence(ctx context.Context, tx pgx.Tx, work deletion.Work) error {
	var valid bool
	if err := tx.QueryRow(ctx, `SELECT state IN ('DELETING','DELETED') AND generation=$2 FROM app.users WHERE id=$1 FOR UPDATE`,
		work.Command.OwnerID, work.Command.Generation).
		Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return fault.New("state_conflict")
	}
	if err := tx.QueryRow(
		ctx,
		`SELECT state='PENDING' AND owner_id=$2 AND generation=$3 AND recovery_epoch=$4
  AND lease_token=$5 AND lease_until>clock_timestamp() FROM app.account_deletions WHERE id=$1 FOR UPDATE`,
		work.Command.WorkflowID,
		work.Command.OwnerID,
		work.Command.Generation,
		work.Command.RecoveryEpoch,
		work.Lease,
	).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return fault.New("state_conflict")
	}
	return nil
}

func (s *Store) RecordDeletionReceipt(ctx context.Context, work deletion.Work, r wire.DeleteReceipt) error {
	c := work.Command
	if r.WorkflowID != c.WorkflowID || r.OwnerID != c.OwnerID || r.Generation != c.Generation ||
		r.RecoveryEpoch != c.RecoveryEpoch || (r.Complete && !r.Fenced) {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if err := deletionFence(ctx, tx, work); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE app.account_deletion_participants SET fenced=fenced OR $3,
   complete=complete OR $4,acknowledged_at=now() WHERE workflow_id=$1 AND participant=$2`,
			c.WorkflowID, r.Participant, r.Fenced, r.Complete)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("invalid_request")
		}
		return nil
	})
}

func (s *Store) RetryDeletion(ctx context.Context, work deletion.Work) error {
	if work.Command.RecoveryEpoch != s.Epoch {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.account_deletions SET lease_token=NULL,lease_until=NULL,
 available_at=clock_timestamp()+make_interval(secs=>least(60,least(attempts,8)*least(attempts,8)))
 WHERE id=$1 AND lease_token=$2 AND state='PENDING' AND recovery_epoch=$3`, work.Command.WorkflowID, work.Lease, s.Epoch)
		return err
	})
}

// Only completed participant receipts plus the durable restrictive journal
// admission allow either releasing a login or anonymizing the account.
func deletionReady(ctx context.Context, tx pgx.Tx, work deletion.Work) (bool, error) {
	var ready bool
	err := tx.QueryRow(ctx, `SELECT
   (SELECT count(*)=4 AND bool_and(complete) FROM app.account_deletion_participants WHERE workflow_id=$1)
   AND EXISTS(SELECT 1 FROM app.privacy_intents WHERE id=$1 AND owner_id=$2 AND state='DURABLE'
    AND action='ACCOUNT_DELETE' AND envelope_hash=journal_reference)
   AND NOT EXISTS(SELECT 1 FROM app.privacy_intents WHERE owner_id=$2 AND state='PENDING')`,
		work.Command.WorkflowID, work.Command.OwnerID).Scan(&ready)
	return ready, err
}

func (s *Store) FinalizeDeletion(ctx context.Context, work deletion.Work) (bool, error) {
	complete := false
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := deletionFence(ctx, tx, work); err != nil {
			return err
		}
		ready, err := deletionReady(ctx, tx, work)
		if err != nil {
			return err
		}
		if !ready {
			return nil
		}
		for _, query := range []string{
			`DELETE FROM app.user_credentials WHERE user_id=$1`,
			`DELETE FROM app.email_tokens WHERE user_id=$1`,
			`DELETE FROM app.sessions WHERE user_id=$1`,
			`DELETE FROM app.account_administrators WHERE user_id=$1`,
		} {
			if _, err := tx.Exec(ctx, query, work.Command.OwnerID); err != nil {
				return err
			}
		}
		var version int64
		if err := tx.QueryRow(ctx, `UPDATE app.users SET state='DELETED',email_normalized=NULL,handle=NULL,
   display_name='Deleted account',display_timezone='UTC',locale='ru',avatar='planet-sage',map_preferences=DEFAULT,
   deleted_at=now(),updated_at=now() WHERE id=$1 RETURNING version`, work.Command.OwnerID).Scan(&version); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE app.account_deletions SET state='SUCCEEDED',completed_at=now(),
   lease_token=NULL,lease_until=NULL WHERE id=$1`, work.Command.WorkflowID); err != nil {
			return err
		}
		if err := audit(
			ctx,
			tx,
			work.Command.OwnerID,
			"account.purged",
			"user",
			work.Command.OwnerID,
			0,
		); err != nil {
			return err
		}
		if err := s.accountEvent(
			ctx,
			tx,
			work.Command.OwnerID,
			"deleted",
			version,
			work.Command.Generation,
		); err != nil {
			return err
		}
		complete = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return complete, nil
}

// DeletionProof exposes only the immutable restrictive admission. A successful
// response requires the exact journal hash, current owner generation and epoch.
func (s *Store) DeletionProof(ctx context.Context, id string) (wire.DeleteProof, error) {
	var out wire.DeleteProof
	err := s.Pool.QueryRow(ctx, `SELECT d.id::text,d.owner_id::text,d.generation,d.recovery_epoch::text,p.journal_reference
        FROM app.account_deletions d JOIN app.users u ON u.id=d.owner_id
        JOIN app.privacy_intents p ON p.id=d.id AND p.owner_id=d.owner_id
        WHERE d.id=$1 AND d.recovery_epoch=$2 AND u.generation=d.generation
        AND u.state IN ('DELETING','DELETED') AND p.action='ACCOUNT_DELETE'
        AND p.state='DURABLE' AND p.envelope_hash=p.journal_reference`, id, s.Epoch).
		Scan(&out.Command.WorkflowID, &out.Command.OwnerID, &out.Command.Generation, &out.Command.RecoveryEpoch, &out.JournalReference)
	return out, Translate(err)
}

// The owner hint is checked even when two users share a physical database.
func (s *Store) DeletionProofFor(ctx context.Context, owner, id string) (wire.DeleteProof, error) {
	out, err := s.DeletionProof(ctx, id)
	if err != nil {
		return wire.DeleteProof{}, err
	}
	if out.Command.OwnerID != owner {
		return wire.DeleteProof{}, fault.New("resource_not_found")
	}
	return out, nil
}
