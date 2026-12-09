// Package imports admits private content commands from the archive coordinator.
// Canonical workflow and identity reads complete before opening an SQL tx.
package imports

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

type Repository interface {
	ImportLibrary(
		context.Context,
		wire.ImportLibraryRequest,
		identity.AccountStatus,
	) (wire.ImportLibraryReceipt, error)
	ImportMemory(
		context.Context,
		wire.ImportMemoryRequest,
		identity.AccountStatus,
	) (wire.ImportMemoryReceipt, error)
	CloseImport(context.Context, wire.Workflow, identity.AccountStatus) (wire.CloseReceipt, error)
}
type Identity interface {
	Status(context.Context, string) (identity.AccountStatus, error)
}
type Authority interface {
	Proof(context.Context, string, string) (wire.Proof, error)
}
type Service struct {
	Files      FileRepository
	Repository Repository
	Identity   Identity
	Authority  Authority
	Epoch      string
}

func validID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}
func (s Service) admit(ctx context.Context, w wire.Workflow, closing bool) (identity.AccountStatus, error) {
	var out identity.AccountStatus
	if !validID(w.ID) || !validID(w.OwnerID) || w.Kind != "IMPORT" || w.Generation < 1 ||
		w.OwnerGeneration < 1 ||
		w.RecoveryEpoch != s.Epoch {
		return out, fault.New("invalid_request")
	}
	proof, err := s.Authority.Proof(ctx, w.ID, w.OwnerID)
	if err != nil {
		return out, err
	}
	if proof.Workflow != w {
		return out, fault.New("state_conflict")
	}
	if closing {
		if !proof.Closed {
			return out, fault.New("state_conflict")
		}
	} else if proof.Closed || proof.State != "APPLYING" || !proof.ExpiresAt.After(time.Now()) {
		return out, fault.New("state_conflict")
	}
	return s.Identity.Status(ctx, w.OwnerID)
}

func (s Service) Library(
	ctx context.Context,
	q wire.ImportLibraryRequest,
) (wire.ImportLibraryReceipt, error) {
	if err := ValidateLibrary(q); err != nil {
		return wire.ImportLibraryReceipt{}, err
	}
	status, err := s.admit(ctx, q.Workflow, false)
	if err != nil {
		return wire.ImportLibraryReceipt{}, err
	}
	return s.Repository.ImportLibrary(ctx, q, status)
}
func ValidateLibrary(q wire.ImportLibraryRequest) error {
	if len(q.Nodes) < 1 || len(q.Nodes) > 100 {
		return fault.New("invalid_request")
	}
	seen := map[string]bool{}
	for _, node := range q.Nodes {
		key := node.Kind + ":" + node.Key
		if !validID(node.Key) || seen[key] || !utf8.ValidString(node.Name) ||
			!utf8.ValidString(node.Description) ||
			strings.TrimSpace(node.Name) == "" ||
			utf8.RuneCountInString(node.Name) > libraryNameLimit(node.Kind) ||
			utf8.RuneCountInString(node.Description) > 2000 {
			return fault.New("invalid_request")
		}
		if node.Kind != "category" && node.Kind != "tag" && node.Kind != "collection" {
			return fault.New("invalid_request")
		}
		seen[key] = true
	}
	return nil
}
func MemoryInput(q wire.ImportMemoryRequest) (memory.Input, error) {
	var in memory.Input
	if !validID(q.Key) || len(q.Content) > 2<<20 {
		return in, fault.New("invalid_request")
	}
	decoder := json.NewDecoder(bytes.NewReader(q.Content))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&in); err != nil {
		return in, fault.New("invalid_request")
	}
	if decoder.Decode(new(any)) != io.EOF || in.CategoryID != "" || len(in.TagIDs) != 0 ||
		len(in.CollectionIDs) != 0 {
		return in, fault.New("invalid_request")
	}
	if in.Capture != nil {
		in.Capture.Source = "IMPORT"
	}
	for _, refs := range [][]string{q.Tags, q.Collections} {
		if len(refs) > 100 {
			return in, fault.New("invalid_request")
		}
		seen := map[string]bool{}
		for _, key := range refs {
			if !validID(key) || seen[key] {
				return in, fault.New("invalid_request")
			}
			seen[key] = true
		}
	}
	return in, in.Validate()
}
func (s Service) Memory(ctx context.Context, q wire.ImportMemoryRequest) (wire.ImportMemoryReceipt, error) {
	_, err := MemoryInput(q)
	if err != nil {
		return wire.ImportMemoryReceipt{}, err
	}
	status, err := s.admit(ctx, q.Workflow, false)
	if err != nil {
		return wire.ImportMemoryReceipt{}, err
	}
	return s.Repository.ImportMemory(ctx, q, status)
}
func (s Service) Close(ctx context.Context, w wire.Workflow) (wire.CloseReceipt, error) {
	status, err := s.admit(ctx, w, true)
	if err != nil {
		return wire.CloseReceipt{}, err
	}
	return s.Repository.CloseImport(ctx, w, status)
}

func libraryNameLimit(kind string) int {
	if kind == "collection" {
		return 200
	}
	return 100
}
