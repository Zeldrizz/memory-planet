package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"

	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

// The stored binding/receipt is verified by scanOwnerWorkflow first. A matching
// authenticated HTTP frame resumes that original effect; a fresh derived payload
// must never replace it. Internal commands without a frame retain full matching.
func samePublicRequest(w ownerCommandWorkflow, owner string, c memory.Command) bool {
	return c.ValidPublicRequest() && w.actor == c.Actor && w.target == owner && w.scope == c.Scope && bytes.Equal(w.requestHash, c.Hash)
}

func (r *RoutedCommands) ReplayPublicCommand(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command) (memory.Mutation, bool, error) {
	if !validPublicOwnerCommand(c) || !c.ValidPublicRequest() || c.Actor != snapshot.Actor || !canonicalID(owner) {
		return memory.Mutation{}, false, fault.New("invalid_request")
	}
	key := sha256.Sum256([]byte(c.Key))
	var w ownerCommandWorkflow
	var previous memory.Mutation
	var historical, found bool
	err := r.reads.withOwners(ctx, snapshot, []string{c.Actor}, func(s *Store) error {
		var err error
		previous, historical, err = readLegacyCommand(ctx, s.Pool, owner, c, key[:])
		if err != nil || historical {
			return err
		}
		w, err = readOwnerWorkflow(ctx, s, c.Actor, "", c.Scope, key[:])
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		if !samePublicRequest(w, owner, c) {
			return fault.New("idempotency_conflict")
		}
		return nil
	})
	if err != nil {
		return memory.Mutation{}, historical || found, err
	}
	if historical || !found {
		return previous, historical, nil
	}
	// No SQL lead or connection is retained across the execution/recovery RPCs.
	outcome, err := r.executeWorkflow(ctx, w, &snapshot)
	if err != nil {
		return memory.Mutation{}, true, err
	}
	out, err := outcome.response(true)
	if err != nil {
		return memory.Mutation{}, true, err
	}
	return out, true, nil
}

func (r *RequestRepository) ReplayPublicCommand(ctx context.Context, c memory.Command) (memory.Mutation, bool, error) {
	if err := r.actor(c.Actor); err != nil {
		return memory.Mutation{}, false, err
	}
	return r.root.commands.ReplayPublicCommand(ctx, r.snapshot, r.owner, c)
}
