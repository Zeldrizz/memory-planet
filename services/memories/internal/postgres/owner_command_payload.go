package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"strings"

	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

// A closed durable representation, not a stored function name or arbitrary SQL.
// Patch retains the public omitted/null/value distinction across process restarts.
type ownerCommandData struct {
	Kind     string             `json:"kind"`
	ID       string             `json:"id,omitempty"`
	Version  int64              `json:"version,omitempty"`
	Action   string             `json:"action,omitempty"`
	Input    *memory.Input      `json:"input,omitempty"`
	Patch    json.RawMessage    `json:"patch,omitempty"`
	Media    []string           `json:"media,omitempty"`
	Library  *ownerLibraryData  `json:"library,omitempty"`
	Upload   *ownerUploadData   `json:"upload,omitempty"`
	Material *ownerMaterialData `json:"material,omitempty"`
}

type ownedOutcome struct {
	Result  memory.Mutation   `json:"result"`
	Status  int               `json:"status"`
	Pending bool              `json:"pending"`
	Code    string            `json:"code,omitempty"`
	Fields  map[string]string `json:"fields,omitempty"`
}

func permanentOwnerError(err error) bool {
	switch fault.Code(err) {
	case "invalid_request", "validation_failed", "authentication_required", "operation_not_allowed",
		"resource_not_found", "state_conflict", "version_conflict", "precondition_required", "category_not_empty", "media_limit_exceeded", "empty_published_memory":
		return true
	}
	return false
}
func failedOwnerOutcome(err error) ownedOutcome {
	out := ownedOutcome{Code: fault.Code(err)}
	var known *fault.Error
	if errors.As(err, &known) {
		out.Fields = maps.Clone(known.Fields)
	}
	return out
}
func successfulOwnerOutcome(result memory.Mutation) ownedOutcome {
	return ownedOutcome{Result: result, Status: result.Status, Pending: result.Pending}
}
func (o ownedOutcome) response(replayed bool) (memory.Mutation, error) {
	if o.Code != "" {
		return memory.Mutation{}, &fault.Error{Code: o.Code, Fields: maps.Clone(o.Fields)}
	}
	result := o.Result
	result.Status, result.Pending, result.Replayed = o.Status, o.Pending, replayed
	return result, nil
}
func (o ownedOutcome) valid() bool {
	if o.Code != "" {
		return permanentOwnerError(fault.New(o.Code)) && o.Status == 0 && o.Result.ID == ""
	}
	return o.Status >= 200 && o.Status < 300 && canonicalID(o.Result.ID)
}

func encodeOwnerPatch(p memory.Patch) ([]byte, error) {
	out := map[string]any{}
	if p.Title.Set {
		out["title"] = p.Title.Value
	}
	if p.Body.Set {
		out["body_markdown"] = p.Body.Value
	}
	if p.CategoryID.Set {
		out["category_id"] = p.CategoryID.Value
	}
	if p.Location.Set {
		out["location"] = p.Location.Value
	}
	if p.Capture.Set {
		out["capture_time"] = p.Capture.Value
	}
	if p.TagIDs.Set {
		out["tag_ids"] = p.TagIDs.Value
	}
	if p.CollectionIDs.Set {
		out["collection_ids"] = p.CollectionIDs.Value
	}
	return json.Marshal(out)
}

func (d ownerCommandData) validate(scope string) error {
	if d.Material != nil {
		return d.validateMaterial(scope)
	}
	if d.Upload != nil {
		return d.validateUpload(scope)
	}
	if d.Library != nil {
		return d.validateLibrary(scope)
	}
	switch d.Kind {
	case "CREATE_MEMORY":
		if d.Input == nil || d.ID != "" || d.Version != 0 || len(d.Patch) != 0 || d.Action != "" || len(d.Media) != 0 || scope != "POST /api/v1/memories" {
			return fault.New("invalid_request")
		}
		return d.Input.Validate()
	case "PATCH_MEMORY":
		if !canonicalID(d.ID) || d.Version < 1 || len(d.Patch) == 0 || d.Input != nil || d.Action != "" || len(d.Media) != 0 || scope != "PATCH /api/v1/memories/"+d.ID {
			return fault.New("invalid_request")
		}
		var patch memory.Patch
		if err := decodeOwnerJSON(d.Patch, &patch); err != nil {
			return fault.New("invalid_request")
		}
	case "TRANSITION_MEMORY":
		if !canonicalID(d.ID) || d.Version < 1 || d.Input != nil || len(d.Patch) != 0 || len(d.Media) != 0 {
			return fault.New("invalid_request")
		}
		expected := "POST /api/v1/memories/" + d.ID + "/" + d.Action
		if d.Action == "trash" {
			expected = "DELETE /api/v1/memories/" + d.ID
		}
		switch d.Action {
		case "publish", "unpublish", "trash", "restore", "purge":
		default:
			return fault.New("invalid_request")
		}
		if scope != expected {
			return fault.New("invalid_request")
		}
	case "ORDER_MEDIA":
		if !canonicalID(d.ID) || d.Version < 1 || d.Input != nil || len(d.Patch) != 0 || d.Action != "" || scope != "PUT /api/v1/memories/"+d.ID+"/media-order" {
			return fault.New("invalid_request")
		}
		for _, id := range d.Media {
			if !canonicalID(id) {
				return fault.New("invalid_request")
			}
		}
	default:
		return fault.New("invalid_request")
	}
	return nil
}
func decodeOwnerJSON(raw []byte, out any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("extra owner command input")
	}
	return nil
}

func (d ownerCommandData) apply(ctx context.Context, s *Store, c memory.Command, keys security.Keyring) (memory.Mutation, error) {
	if d.Material != nil {
		return d.applyMaterial(ctx, s, c, keys)
	}
	switch d.Kind {
	case "START_UPLOAD":
		return s.StartUpload(ctx, c, d.ID, d.Upload.Input, d.Upload.MaxBytes)
	case "CREATE_MEMORY":
		return s.CreateMemory(ctx, c, *d.Input)
	case "PATCH_MEMORY":
		var patch memory.Patch
		if err := decodeOwnerJSON(d.Patch, &patch); err != nil {
			return memory.Mutation{}, fault.New("state_conflict")
		}
		return s.PatchMemory(ctx, c, d.ID, d.Version, patch, keys)
	case "TRANSITION_MEMORY":
		return s.TransitionMemory(ctx, c, d.ID, d.Version, d.Action, keys)
	case "ORDER_MEDIA":
		return s.OrderMedia(ctx, c, d.ID, d.Version, d.Media)
	}
	return d.applyLibrary(ctx, s, c, keys)
}

func (r *RoutedCommands) CreateMemory(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, in memory.Input) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "CREATE_MEMORY", Input: &in})
}
func (r *RoutedCommands) PatchMemory(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, id string, version int64, p memory.Patch) (memory.Mutation, error) {
	raw, err := encodeOwnerPatch(p)
	if err != nil {
		return memory.Mutation{}, err
	}
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "PATCH_MEMORY", ID: id, Version: version, Patch: raw})
}
func (r *RoutedCommands) TransitionMemory(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, id string, version int64, action string) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "TRANSITION_MEMORY", ID: id, Version: version, Action: action})
}
func (r *RoutedCommands) OrderMedia(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, id string, version int64, ids []string) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "ORDER_MEDIA", ID: id, Version: version, Media: ids})
}

func validPublicOwnerCommand(c memory.Command) bool {
	return canonicalID(c.Actor) && (len(c.PublicRequest) == 0 || c.ValidPublicRequest()) && len(c.Hash) == 32 && len(c.Key) >= 1 && len(c.Key) <= 128 &&
		!strings.ContainsAny(c.Key, "\r\n") && len(c.Scope) <= 1024 && len(c.LockUsers) == 0 && len(c.LockParticipants) == 0
}

// The domain savepoint includes all local effects, jobs and outbox rows. A
// rejected target owner cannot leave a mutation on a co-located owner's row.
func applyOwnerData(ctx context.Context, s *Store, w ownerCommandWorkflow, data ownerCommandData, keys security.Keyring) (ownedOutcome, error) {
	var outcome ownedOutcome
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		scoped := &Store{Pool: tx, Epoch: s.Epoch, Actor: w.actor}
		if err := data.checkOwner(ctx, tx, w); err != nil {
			return err
		}
		result, err := data.apply(ctx, scoped, memory.Command{Actor: w.actor, Scope: w.scope, Key: "owner-command:" + w.id, Hash: w.binding}, keys)
		if err != nil {
			return err
		}
		if data.Kind == "START_UPLOAD" {
			if err := data.checkUploadResult(ctx, tx, w, result); err != nil {
				return err
			}
			outcome = successfulOwnerOutcome(result)
			return nil
		}
		if data.Kind == "ADMIT_ECONOMY" {
			if err := data.checkEconomyResult(ctx, tx, w, result); err != nil {
				return err
			}
			outcome = successfulOwnerOutcome(result)
			return nil
		}
		if data.ID != "" && result.ID != data.ID {
			return fault.New("state_conflict")
		}
		// Library deletion removes the row. Its ownership was checked before
		// the effect in this savepoint; the receipt retains the deleted ID.
		if data.Kind != "DELETE_LIBRARY" {
			if err = checkOwnerRow(ctx, tx, data.ownerTable(), result.ID, w.target); err != nil {
				return err
			}
		}
		outcome = successfulOwnerOutcome(result)
		return nil
	})
	if err != nil && permanentOwnerError(err) {
		return failedOwnerOutcome(err), nil
	}
	return outcome, err
}
