package registration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/google/uuid"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

const payloadPurpose = "memory-planet/registration-payload/v1"
const decisionPurpose = "memory-planet/registration-decision/v1"

type Engine struct {
	Repository Repository
	Keys       security.Keyring
	Epoch      string
}

func (e Engine) Start(ctx context.Context, payload Payload) error {
	coordinatorBucket, err := PrincipalBucket("email", payload.Registration.Email)
	if err != nil {
		return err
	}
	handleBucket, err := PrincipalBucket("handle", payload.Registration.Handle)
	if err != nil {
		return err
	}
	// Owner buckets use the shared UUID hash, not the login key's hash.
	binding := Binding{ID: uuid.NewString(), Owner: payload.Owner, Epoch: e.Epoch, CoordinatorBucket: coordinatorBucket, HandleBucket: handleBucket}
	binding.OwnerBucket, err = shards.OwnerBucket(payload.Owner)
	if err != nil {
		return err
	}
	plain, err := json.Marshal(payload)
	if err != nil || len(plain) > 16384 {
		return ErrDecision
	}
	binding.Hash = security.HexHash(plain)
	work := Work{Binding: binding, Email: payload.Registration.Email, Handle: payload.Registration.Handle, KeyID: e.Keys.Current, Decision: Pending}
	if err := payload.validate(work); err != nil {
		return err
	}
	work.Payload, err = e.Keys.Seal(plain, payloadPurpose)
	if err != nil {
		return err
	}
	return e.Repository.Start(ctx, work)
}

func (e Engine) Decode(work Work) (Payload, error) {
	if !work.Valid() || work.Binding.Epoch != e.Epoch || len(work.Payload) > 16416 {
		return Payload{}, ErrDecision
	}
	plain, err := e.Keys.Open(work.KeyID, work.Payload, payloadPurpose)
	if err != nil || len(plain) > 16384 || security.HexHash(plain) != work.Binding.Hash {
		return Payload{}, ErrDecision
	}
	var payload Payload
	decoder := json.NewDecoder(bytes.NewReader(plain))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&payload) != nil || decoder.Decode(new(any)) != io.EOF || payload.validate(work) != nil {
		return Payload{}, ErrDecision
	}
	payload.Registration.ID = payload.Owner
	return payload, nil
}

func (e Engine) proof(work Work) (Proof, error) {
	if !work.Valid() || work.Binding.Epoch != e.Epoch || (work.Decision != Commit && work.Decision != Abort) {
		return Proof{}, ErrDecision
	}
	out := Proof{Binding: work.Binding, Decision: work.Decision, KeyID: e.Keys.Current}
	mac, err := e.Keys.MAC(out.KeyID, decisionPurpose, string(proofBytes(out.Binding, out.Decision)))
	out.MAC = mac
	return out, err
}

func (e Engine) Verify(work Work, proof Proof) error {
	if !work.Valid() || work.Binding.Epoch != e.Epoch || work.Binding != proof.Binding ||
		(proof.Decision != Commit && proof.Decision != Abort) || work.Decision != proof.Decision {
		return ErrDecision
	}
	mac, err := e.Keys.MAC(proof.KeyID, decisionPurpose, string(proofBytes(proof.Binding, proof.Decision)))
	if err != nil || !security.Equal(mac, proof.MAC) {
		return ErrDecision
	}
	return nil
}

func (e Engine) Once(ctx context.Context) (worked bool, result error) {
	ctx, cancel := context.WithTimeout(ctx, WorkTimeout)
	defer cancel()
	work, err := e.Repository.Claim(ctx)
	if errors.Is(err, ErrIdle) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() {
		if result != nil {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer stop()
			result = errors.Join(result, e.Repository.Retry(cleanup, work))
		}
	}()
	payload, err := e.Decode(work)
	if err != nil {
		return true, err
	}
	if work.Decision == Pending {
		reserved, err := e.Repository.ReserveHandle(ctx, work)
		if err != nil {
			return true, err
		}
		decision := Abort
		if reserved {
			if err := e.Repository.StageOwner(ctx, work); err != nil {
				return true, err
			}
			decision = Commit
		}
		decided, err := e.Repository.Decide(ctx, work, decision)
		if err != nil {
			return true, err
		}
		work = decided
	}
	// Claim/Decide has completed its own SQL commit before a proof is signed.
	// An uncertain decision acknowledgment never authorizes a participant.
	proof, err := e.proof(work)
	if err != nil {
		return true, err
	}
	if err := e.Repository.PublishOwner(ctx, work, payload, proof); err != nil {
		return true, err
	}
	if err := e.Repository.ApplyHandle(ctx, work, proof); err != nil {
		return true, err
	}
	if err := e.Repository.Finish(ctx, work, proof); err != nil {
		return true, err
	}
	return true, nil
}
