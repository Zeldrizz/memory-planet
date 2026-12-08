package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"memoryplanet/identity/internal/registration"
	security "memoryplanet/platform/securetoken"
)

// The command row serializes reservation, abort and late retry on a participant.
// A terminal row is kept even when the visible login reservation is removed.
func lockRegistrationParticipant(ctx context.Context, tx pgx.Tx, work registration.Work, role string, bucket int) (string, error) {
	b := work.Binding
	if _, err := tx.Exec(ctx, `INSERT INTO app.registration_participants
  (command_id,role,owner_id,recovery_epoch,payload_hash,coordinator_bucket,bucket)
  VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(command_id,role) DO NOTHING`, b.ID, role, b.Owner, b.Epoch, b.Hash, b.CoordinatorBucket, bucket); err != nil {
		return "", err
	}
	var owner, epoch, hash, state string
	var coordinator, actualBucket int
	err := tx.QueryRow(ctx, `SELECT owner_id::text,recovery_epoch::text,payload_hash,coordinator_bucket,bucket,decision
  FROM app.registration_participants WHERE command_id=$1 AND role=$2 FOR UPDATE`, b.ID, role).Scan(&owner, &epoch, &hash, &coordinator, &actualBucket, &state)
	if err != nil {
		return "", err
	}
	if owner != b.Owner || epoch != b.Epoch || hash != b.Hash || coordinator != b.CoordinatorBucket || actualBucket != bucket {
		return "", registration.ErrDecision
	}
	return state, nil
}

func (s *RegistrationStore) ReserveHandle(ctx context.Context, work registration.Work) (bool, error) {
	if err := s.validate(work); err != nil {
		return false, err
	}
	reserved := false
	err := s.bucket(ctx, work.Binding.HandleBucket, func(ctx context.Context, tx pgx.Tx) error {
		state, err := lockRegistrationParticipant(ctx, tx, work, "HANDLE", work.Binding.HandleBucket)
		if err != nil {
			return err
		}
		if state == registration.Abort || state == "RELEASED" {
			return nil
		}
		if state == registration.Commit {
			reserved = true
			return nil
		}
		if _, err := tx.Exec(ctx, `INSERT INTO app.login_directory(kind,login,owner_id,command_id,state)
  VALUES('handle',$1,$2,$3,'RESERVED') ON CONFLICT(kind,login) DO NOTHING`, work.Handle, work.Binding.Owner, work.Binding.ID); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT owner_id=$2 AND command_id=$3 FROM app.login_directory WHERE kind='handle' AND login=$1`, work.Handle, work.Binding.Owner, work.Binding.ID).Scan(&reserved)
	})
	if err != nil {
		return false, err
	}
	return reserved, nil
}

func (s *RegistrationStore) StageOwner(ctx context.Context, work registration.Work) error {
	if err := s.validate(work); err != nil {
		return err
	}
	return s.bucket(ctx, work.Binding.OwnerBucket, func(ctx context.Context, tx pgx.Tx) error {
		state, err := lockRegistrationParticipant(ctx, tx, work, "OWNER", work.Binding.OwnerBucket)
		if err != nil {
			return err
		}
		if state == registration.Abort || state == "RELEASED" {
			return registration.ErrDecision
		}
		return nil
	})
}

func (s *RegistrationStore) PublishOwner(ctx context.Context, work registration.Work, payload registration.Payload, proof registration.Proof) error {
	if err := s.codec.Verify(work, proof); err != nil {
		return err
	}
	if err := s.validate(work); err != nil {
		return err
	}
	plain, err := json.Marshal(payload)
	if err != nil || security.HexHash(plain) != work.Binding.Hash {
		return registration.ErrDecision
	}
	return s.bucket(ctx, work.Binding.OwnerBucket, func(ctx context.Context, tx pgx.Tx) error {
		state, err := lockRegistrationParticipant(ctx, tx, work, "OWNER", work.Binding.OwnerBucket)
		if err != nil {
			return err
		}
		if work.Decision == registration.Abort {
			if state == registration.Commit || state == "RELEASED" {
				return registration.ErrDecision
			}
			_, err = tx.Exec(ctx, `UPDATE app.registration_participants SET decision='ABORT' WHERE command_id=$1 AND role='OWNER'`, work.Binding.ID)
			return err
		}
		if state == registration.Abort || state == "RELEASED" {
			return registration.ErrDecision
		}
		var command, hash string
		var coordinator int
		err = tx.QueryRow(ctx, `SELECT command_id::text,payload_hash,coordinator_bucket
  FROM app.account_registration_receipts WHERE owner_id=$1`, work.Binding.Owner).Scan(&command, &hash, &coordinator)
		if err == nil {
			if command != work.Binding.ID || hash != work.Binding.Hash || coordinator != work.Binding.CoordinatorBucket {
				return registration.ErrDecision
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) || state == registration.Commit {
			return registration.ErrDecision
		}
		payload.Registration.ID = work.Binding.Owner
		created, err := (&Store{Pool: tx, Epoch: s.codec.Epoch}).registerAccount(ctx, tx, payload.Registration, payload.PasswordHash, payload.Challenge)
		if err != nil {
			return err
		}
		if !created {
			return registration.ErrDecision
		}
		if _, err := tx.Exec(ctx, `INSERT INTO app.account_registration_receipts(owner_id,command_id,payload_hash,coordinator_bucket)
  VALUES($1,$2,$3,$4)`, work.Binding.Owner, work.Binding.ID, work.Binding.Hash, work.Binding.CoordinatorBucket); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE app.registration_participants SET decision='COMMIT' WHERE command_id=$1 AND role='OWNER'`, work.Binding.ID)
		return err
	})
}

func (s *RegistrationStore) ApplyHandle(ctx context.Context, work registration.Work, proof registration.Proof) error {
	if err := s.codec.Verify(work, proof); err != nil {
		return err
	}
	if err := s.validate(work); err != nil {
		return err
	}
	return s.bucket(ctx, work.Binding.HandleBucket, func(ctx context.Context, tx pgx.Tx) error {
		state, err := lockRegistrationParticipant(ctx, tx, work, "HANDLE", work.Binding.HandleBucket)
		if err != nil {
			return err
		}
		if work.Decision == registration.Abort {
			if state == registration.Commit || state == "RELEASED" {
				return registration.ErrDecision
			}
			if _, err := tx.Exec(ctx, `DELETE FROM app.login_directory
  WHERE kind='handle' AND login=$1 AND owner_id=$2 AND command_id=$3 AND state='RESERVED'`, work.Handle, work.Binding.Owner, work.Binding.ID); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `UPDATE app.registration_participants SET decision='ABORT' WHERE command_id=$1 AND role='HANDLE'`, work.Binding.ID)
			return err
		}
		if state == "RELEASED" {
			return nil
		}
		if state == registration.Abort {
			return registration.ErrDecision
		}
		tag, err := tx.Exec(ctx, `UPDATE app.login_directory SET state='ACTIVE'
  WHERE kind='handle' AND login=$1 AND owner_id=$2 AND command_id=$3`, work.Handle, work.Binding.Owner, work.Binding.ID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return registration.ErrDecision
		}
		_, err = tx.Exec(ctx, `UPDATE app.registration_participants SET decision='COMMIT' WHERE command_id=$1 AND role='HANDLE'`, work.Binding.ID)
		return err
	})
}

func (s *RegistrationStore) Finish(ctx context.Context, work registration.Work, proof registration.Proof) error {
	if err := s.codec.Verify(work, proof); err != nil {
		return err
	}
	if err := s.validate(work); err != nil {
		return err
	}
	return s.bucket(ctx, work.Binding.CoordinatorBucket, func(ctx context.Context, tx pgx.Tx) error {
		var current registration.Work
		var err error
		current, err = scanRegistration(tx.QueryRow(ctx, `SELECT `+registrationColumns+` FROM app.registration_workflows
  WHERE id=$1 AND lease_id=$2 AND lease_until>now() AND NOT completed FOR UPDATE`, work.Binding.ID, work.Lease))
		if errors.Is(err, pgx.ErrNoRows) {
			return registration.ErrLease
		}
		if err != nil {
			return err
		}
		if current.Binding != work.Binding || current.Decision != work.Decision {
			return registration.ErrDecision
		}
		if work.Decision == registration.Commit {
			tag, err := tx.Exec(ctx, `UPDATE app.login_directory SET state='ACTIVE'
  WHERE kind='email' AND login=$1 AND owner_id=$2 AND command_id=$3`, work.Email, work.Binding.Owner, work.Binding.ID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return registration.ErrDecision
			}
		} else {
			if _, err := tx.Exec(ctx, `DELETE FROM app.login_directory WHERE kind='email' AND login=$1
  AND owner_id=$2 AND command_id=$3 AND state='RESERVED'`, work.Email, work.Binding.Owner, work.Binding.ID); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `UPDATE app.registration_workflows SET completed=true,completed_at=now(),
  email=NULL,handle=NULL,sealed_payload=NULL,payload_key_id=NULL,lease_id=NULL,lease_until=NULL
  WHERE id=$1`, work.Binding.ID)
		return err
	})
}

var _ registration.Repository = (*RegistrationStore)(nil)
