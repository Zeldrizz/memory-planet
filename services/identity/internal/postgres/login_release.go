package postgres

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/deletion"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/registration"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

const releasePayloadPurpose = "memory-planet/login-release-payload/v1"
const releaseProofPurpose = "memory-planet/login-release-decision/v1"

// The deletion and the original registration must both match. An old cleanup
// command is never authority to remove a later account's reservation.
type releaseBinding struct {
	Command      wire.DeleteCommand   `json:"deletion"`
	Registration registration.Binding `json:"registration"`
	Hash         string               `json:"release_hash"`
}

type releaseRecord struct {
	Binding               releaseBinding
	Sealed                []byte
	KeyID                 string
	EmailDone, HandleDone bool
}

type releasePrincipals struct {
	Email  string `json:"email"`
	Handle string `json:"handle"`
	Nonce  string `json:"nonce"`
}

type releaseProof struct {
	Binding    releaseBinding
	KeyID, MAC string
}

func (b releaseBinding) valid(epoch string) bool {
	id, err := uuid.Parse(b.Command.WorkflowID)
	return err == nil && id != uuid.Nil && id.String() == b.Command.WorkflowID &&
		b.Command.Generation > 0 && b.Command.OwnerID == b.Registration.Owner &&
		b.Command.RecoveryEpoch == epoch && b.Registration.Epoch == epoch && b.Registration.Valid() &&
		len(b.Hash) == 64 && len(bytes.Trim([]byte(b.Hash), "0123456789abcdef")) == 0
}

func releaseBindingBytes(b releaseBinding) string {
	encoded, _ := json.Marshal(b)
	return string(encoded)
}

func (s *RoutedRepository) signRelease(record releaseRecord) (releaseProof, error) {
	if !record.Binding.valid(s.router.Catalog().Epoch()) {
		return releaseProof{}, registration.ErrDecision
	}
	proof := releaseProof{Binding: record.Binding, KeyID: s.releaseKeys.Current}
	var err error
	proof.MAC, err = s.releaseKeys.MAC(proof.KeyID, releaseProofPurpose, releaseBindingBytes(proof.Binding))
	return proof, err
}

func (s *RoutedRepository) verifyRelease(proof releaseProof) error {
	if !proof.Binding.valid(s.router.Catalog().Epoch()) {
		return registration.ErrDecision
	}
	mac, err := s.releaseKeys.MAC(proof.KeyID, releaseProofPurpose, releaseBindingBytes(proof.Binding))
	if err != nil || !security.Equal(mac, proof.MAC) {
		return registration.ErrDecision
	}
	return nil
}

func (s *RoutedRepository) decodeRelease(record releaseRecord) (releasePrincipals, error) {
	if !record.Binding.valid(s.router.Catalog().Epoch()) || len(record.Sealed) > 1052 {
		return releasePrincipals{}, registration.ErrDecision
	}
	plain, err := s.releaseKeys.Open(record.KeyID, record.Sealed, releasePayloadPurpose+"/"+releaseBindingBytes(record.Binding))
	if err != nil || len(plain) > 1024 || security.HexHash(plain) != record.Binding.Hash {
		return releasePrincipals{}, registration.ErrDecision
	}
	var out releasePrincipals
	decoder := json.NewDecoder(bytes.NewReader(plain))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&out) != nil || decoder.Decode(new(any)) != io.EOF {
		return releasePrincipals{}, registration.ErrDecision
	}
	email, err := identity.NormalizeEmail(out.Email)
	eb, eerr := registration.PrincipalBucket("email", out.Email)
	hb, herr := registration.PrincipalBucket("handle", out.Handle)
	nonce, nerr := base64.RawURLEncoding.DecodeString(out.Nonce)
	if err != nil || email != out.Email || !identity.ValidHandle(out.Handle) || eerr != nil || herr != nil ||
		eb != record.Binding.Registration.CoordinatorBucket || hb != record.Binding.Registration.HandleBucket ||
		nerr != nil || len(nonce) != 32 || base64.RawURLEncoding.EncodeToString(nonce) != out.Nonce {
		return releasePrincipals{}, registration.ErrDecision
	}
	return out, nil
}

const releaseColumns = `workflow_id::text,owner_id::text,generation,recovery_epoch::text,
 registration_id::text,registration_hash,coordinator_bucket,handle_bucket,
 release_hash,sealed_payload,coalesce(payload_key_id,''),email_done,handle_done`

func scanRelease(row pgx.Row) (releaseRecord, error) {
	var out releaseRecord
	c, r := &out.Binding.Command, &out.Binding.Registration
	err := row.Scan(&c.WorkflowID, &c.OwnerID, &c.Generation, &c.RecoveryEpoch, &r.ID, &r.Hash,
		&r.CoordinatorBucket, &r.HandleBucket, &out.Binding.Hash, &out.Sealed, &out.KeyID, &out.EmailDone, &out.HandleDone)
	if err != nil {
		return releaseRecord{}, err
	}
	r.Owner, r.Epoch = c.OwnerID, c.RecoveryEpoch
	r.OwnerBucket, err = shards.OwnerBucket(r.Owner)
	return out, err
}

// The owner transaction checks every deletion receipt before persisting the
// release. Only its confirmed root commit authorizes remote index mutations.
func (s *RoutedRepository) prepareLoginRelease(ctx context.Context, work deletion.Work) (releaseRecord, bool, error) {
	var out releaseRecord
	ready := false
	err := s.owned(ctx, work.Command.OwnerID, func(ctx context.Context, store *Store) error {
		return store.InTx(ctx, func(tx pgx.Tx) error {
			if err := deletionFence(ctx, tx, work); err != nil {
				return err
			}
			var err error
			ready, err = deletionReady(ctx, tx, work)
			if err != nil || !ready {
				return err
			}
			out, err = scanRelease(tx.QueryRow(ctx, `SELECT `+releaseColumns+` FROM app.login_releases WHERE workflow_id=$1 FOR UPDATE`, work.Command.WorkflowID))
			if err == nil {
				if out.Binding.Command != work.Command || !out.Binding.valid(store.Epoch) {
					return registration.ErrDecision
				}
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			var principals releasePrincipals
			b := releaseBinding{Command: work.Command}
			reg := &b.Registration
			reg.Owner, reg.Epoch = work.Command.OwnerID, work.Command.RecoveryEpoch
			reg.OwnerBucket, err = shards.OwnerBucket(reg.Owner)
			if err != nil {
				return err
			}
			// A missing receipt is an incomplete index bootstrap, never permission to
			// guess a registration command or release an unverified login.
			err = tx.QueryRow(ctx, `SELECT u.email_normalized,u.handle,r.command_id::text,r.payload_hash,r.coordinator_bucket
    FROM app.users u JOIN app.account_registration_receipts r ON r.owner_id=u.id
    JOIN app.registration_participants p ON p.command_id=r.command_id AND p.role='OWNER'
     AND p.owner_id=u.id AND p.payload_hash=r.payload_hash AND p.coordinator_bucket=r.coordinator_bucket
     AND p.bucket=$2 AND p.recovery_epoch=$3 AND p.decision='COMMIT'
    WHERE u.id=$1`, reg.Owner, reg.OwnerBucket, reg.Epoch).
				Scan(&principals.Email, &principals.Handle, &reg.ID, &reg.Hash, &reg.CoordinatorBucket)
			if err != nil {
				return err
			}
			eb, err := registration.PrincipalBucket("email", principals.Email)
			if err != nil || eb != reg.CoordinatorBucket {
				return registration.ErrDecision
			}
			reg.HandleBucket, err = registration.PrincipalBucket("handle", principals.Handle)
			if err != nil || !reg.Valid() {
				return registration.ErrDecision
			}
			principals.Nonce, _, err = security.Token()
			if err != nil {
				return err
			}
			plain, err := json.Marshal(principals)
			if err != nil || len(plain) > 1024 {
				return registration.ErrDecision
			}
			b.Hash = security.HexHash(plain)
			out = releaseRecord{Binding: b, KeyID: s.releaseKeys.Current}
			out.Sealed, err = s.releaseKeys.Seal(plain, releasePayloadPurpose+"/"+releaseBindingBytes(b))
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `INSERT INTO app.login_releases(workflow_id,owner_id,generation,recovery_epoch,
    registration_id,registration_hash,coordinator_bucket,handle_bucket,release_hash,sealed_payload,payload_key_id)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, b.Command.WorkflowID, reg.Owner, b.Command.Generation, reg.Epoch,
				reg.ID, reg.Hash, reg.CoordinatorBucket, reg.HandleBucket, b.Hash, out.Sealed, out.KeyID)
			if err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `UPDATE app.registration_participants SET decision='RELEASED'
    WHERE command_id=$1 AND role='OWNER' AND owner_id=$2 AND decision='COMMIT'`, reg.ID, reg.Owner)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return registration.ErrDecision
			}
			return nil
		})
	})
	if err != nil {
		return releaseRecord{}, false, err
	}
	return out, ready, nil
}

func removeReleasedPrincipal(ctx context.Context, tx pgx.Tx, kind, login string, b registration.Binding) error {
	tag, err := tx.Exec(ctx, `DELETE FROM app.login_directory WHERE kind=$1 AND login=$2 AND owner_id=$3 AND command_id=$4`, kind, login, b.Owner, b.ID)
	if err != nil || tag.RowsAffected() == 1 {
		return err
	}
	var current string
	err = tx.QueryRow(ctx, `SELECT owner_id::text FROM app.login_directory WHERE kind=$1 AND login=$2`, kind, login).Scan(&current)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if current == b.Owner {
		return registration.ErrDecision
	}
	// A later account already owns this name. The old command has no authority
	// over that reservation; its own cleanup is already complete.
	return nil
}

func validateReleasePrincipals(p releasePrincipals, b releaseBinding) error {
	plain, err := json.Marshal(p)
	if err != nil || len(plain) > 1024 || security.HexHash(plain) != b.Hash {
		return registration.ErrDecision
	}
	eb, eerr := registration.PrincipalBucket("email", p.Email)
	hb, herr := registration.PrincipalBucket("handle", p.Handle)
	if eerr != nil || herr != nil || eb != b.Registration.CoordinatorBucket || hb != b.Registration.HandleBucket {
		return registration.ErrDecision
	}
	return nil
}

func (s *RoutedRepository) releaseEmail(ctx context.Context, p releasePrincipals, proof releaseProof) error {
	if err := s.verifyRelease(proof); err != nil {
		return err
	}
	if err := validateReleasePrincipals(p, proof.Binding); err != nil {
		return err
	}
	b := proof.Binding.Registration
	return routingError(s.router.WithBucket(ctx, b.CoordinatorBucket, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		var valid bool
		err := tx.QueryRow(ctx, `SELECT owner_id=$2 AND recovery_epoch=$3 AND payload_hash=$4
    AND coordinator_bucket=$5 AND owner_bucket=$6 AND handle_bucket=$7 AND completed AND decision='COMMIT'
    FROM app.registration_workflows WHERE id=$1 FOR UPDATE`, b.ID, b.Owner, b.Epoch, b.Hash, b.CoordinatorBucket, b.OwnerBucket, b.HandleBucket).Scan(&valid)
		if err != nil {
			return err
		}
		if !valid {
			return registration.ErrDecision
		}
		return removeReleasedPrincipal(ctx, tx, "email", p.Email, b)
	}))
}

func (s *RoutedRepository) releaseHandle(ctx context.Context, p releasePrincipals, proof releaseProof) error {
	if err := s.verifyRelease(proof); err != nil {
		return err
	}
	if err := validateReleasePrincipals(p, proof.Binding); err != nil {
		return err
	}
	b := proof.Binding.Registration
	return routingError(s.router.WithBucket(ctx, b.HandleBucket, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		state, err := lockRegistrationParticipant(ctx, tx, registration.Work{Binding: b}, "HANDLE", b.HandleBucket)
		if err != nil {
			return err
		}
		if state != registration.Commit && state != "RELEASED" {
			return registration.ErrDecision
		}
		if err := removeReleasedPrincipal(ctx, tx, "handle", p.Handle, b); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE app.registration_participants SET decision='RELEASED' WHERE command_id=$1 AND role='HANDLE'`, b.ID)
		return err
	}))
}

func (s *RoutedRepository) acknowledgeRelease(ctx context.Context, work deletion.Work, record releaseRecord, email bool) error {
	return s.owned(ctx, work.Command.OwnerID, func(ctx context.Context, store *Store) error {
		return store.InTx(ctx, func(tx pgx.Tx) error {
			if err := deletionFence(ctx, tx, work); err != nil {
				return err
			}
			current, err := scanRelease(tx.QueryRow(ctx, `SELECT `+releaseColumns+` FROM app.login_releases WHERE workflow_id=$1 FOR UPDATE`, work.Command.WorkflowID))
			if err != nil {
				return err
			}
			if current.Binding != record.Binding {
				return registration.ErrDecision
			}
			if current.EmailDone && current.HandleDone {
				return nil
			}
			_, err = tx.Exec(ctx, `UPDATE app.login_releases SET
    email_done=email_done OR $2,handle_done=handle_done OR NOT $2,
    completed_at=CASE WHEN (email_done OR $2) AND (handle_done OR NOT $2) THEN now() END,
    sealed_payload=CASE WHEN (email_done OR $2) AND (handle_done OR NOT $2) THEN NULL ELSE sealed_payload END,
    payload_key_id=CASE WHEN (email_done OR $2) AND (handle_done OR NOT $2) THEN NULL ELSE payload_key_id END
    WHERE workflow_id=$1`, work.Command.WorkflowID, email)
			return err
		})
	})
}
