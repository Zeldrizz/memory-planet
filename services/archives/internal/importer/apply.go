package importer

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/scratch"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

type ApplicationRepository interface {
	ImportScratchBytes(context.Context, workflow.Lease) (int64, error)
	ApplyImport(context.Context, workflow.Command, identity.AccountStatus, string) error
	ImportLibrarySnapshot(context.Context, workflow.Lease) (format.Library, error)
	ImportApplyPage(context.Context, workflow.Lease, int64) ([]format.Item, error)
	ImportItemApplied(context.Context, workflow.Lease, string) (bool, error)
	ImportMemoryMapped(context.Context, workflow.Lease, string, wire.ImportMemoryReceipt) error
	ImportFileDelivered(context.Context, workflow.Lease, string, string) (bool, error)
	ImportFileMapped(context.Context, workflow.Lease, string, string, uploads.Preparation) error
	ImportFileStored(context.Context, workflow.Lease, string, string, string, string) error
	ImportItemFinished(context.Context, workflow.Lease, string, string, int64) error
	ImportApplyFinished(context.Context, workflow.Lease) error
	ImportRetained(context.Context, workflow.Lease, wire.CloseReceipt) error
}

func (s Service) Apply(ctx context.Context, owner, id, key string) (json.RawMessage, error) {
	if !workflow.ValidID(id) {
		return nil, fault.New("invalid_request")
	}
	if key == "" || len(key) > 128 || strings.ContainsAny(key, "\r\n") {
		return nil, fault.New("precondition_required")
	}
	status, err := s.Identity.Status(ctx, owner)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte("apply:" + id))
	if err = s.Application.ApplyImport(
		ctx,
		workflow.Command{OwnerID: owner, Key: key, Hash: sum[:]},
		status,
		id,
	); err != nil {
		return nil, err
	}
	return s.Repository.ImportStatus(ctx, status, id)
}

func (s Service) apply(parent context.Context, j workflow.Lease) error {
	return workflow.WithLease(parent, j, s.Repository, func(ctx context.Context) error {
		if s.Scratch == "" || s.Inspector == nil {
			return fault.New("dependency_unavailable")
		}
		if err := s.Media.Call(
			ctx,
			"PUT",
			"/internal/v1/archive-storage/"+j.ID+"/resume",
			"",
			j.Workflow,
			nil,
		); err != nil {
			return err
		}
		required, err := s.Application.ImportScratchBytes(ctx, j)
		if err != nil {
			return err
		}
		work, err := scratch.Open(ctx, s.Scratch, j, required)
		if err != nil {
			return err
		}
		defer work.Close()
		dir := work.Path
		input, err := s.download(ctx, j, dir)
		if err != nil {
			return err
		}
		expanded := filepath.Join(dir, "expanded")
		if err = os.Mkdir(expanded, 0700); err != nil {
			return err
		}
		if _, err = s.Inspector.Inspect(ctx, input, expanded, true); err != nil {
			return err
		}
		library, err := s.Application.ImportLibrarySnapshot(ctx, j)
		if err != nil {
			return err
		}
		if err = s.applyLibrary(ctx, j, library); err != nil {
			return err
		}
		after := j.Checkpoint
		for {
			page, err := s.Application.ImportApplyPage(ctx, j, after)
			if err != nil {
				return err
			}
			if len(page) == 0 {
				break
			}
			for _, item := range page {
				if err = ctx.Err(); err != nil {
					return err
				}
				err = s.applyItem(ctx, j, item, expanded)
				code := ""
				if err != nil {
					code = fault.Code(err)
					switch code {
					case "quota_exceeded", "state_conflict", "resource_not_found":
						// Preserve an inspectable item failure. No network/codec outage is
						// treated as a successful import or a permanently missing memory.
					default:
						return err
					}
				}
				after++
				if err = s.Application.ImportItemFinished(ctx, j, item.Key, code, after); err != nil {
					return err
				}
			}
		}
		return s.Application.ImportApplyFinished(ctx, j)
	})
}

func (s Service) applyLibrary(ctx context.Context, j workflow.Lease, library format.Library) error {
	nodes := make([]wire.ImportNode, 0, 100)
	flush := func() error {
		if len(nodes) == 0 {
			return nil
		}
		var receipt wire.ImportLibraryReceipt
		err := s.Memories.Call(
			ctx,
			"PUT",
			"/internal/v1/imports/"+j.ID+"/library",
			"",
			wire.ImportLibraryRequest{Workflow: j.Workflow, Nodes: nodes},
			&receipt,
		)
		if err != nil {
			return err
		}
		if len(receipt.Mappings) != len(nodes) {
			return fault.New("state_conflict")
		}
		nodes = nodes[:0]
		return nil
	}
	for _, group := range []struct {
		kind  string
		nodes []format.LibraryNode
	}{
		{"category", library.Categories}, {"tag", library.Tags}, {"collection", library.Collections},
	} {
		for _, node := range group.nodes {
			nodes = append(
				nodes,
				wire.ImportNode{
					Kind:        group.kind,
					Key:         node.Key,
					Name:        node.Name,
					Description: node.Description,
				},
			)
			if len(nodes) == 100 {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	return flush()
}

func (s Service) applyItem(ctx context.Context, j workflow.Lease, item format.Item, dir string) error {
	applied, err := s.Application.ImportItemApplied(ctx, j, item.Key)
	if err != nil || applied {
		return err
	}
	// Reserve the entire item before creating visible content. Every retry uses
	// the same source keys and transfers, rather than duplicates, this budget.
	budget := wire.ImportBudgetRequest{
		Workflow: j.Workflow,
		ItemKey:  item.Key,
		Files:    make([]wire.ImportFileInput, 0, len(item.Files)),
	}
	for _, file := range item.Files {
		budget.Files = append(budget.Files, fileInput(file))
	}
	var reserved wire.ImportBudgetReceipt
	if err = s.Media.Call(
		ctx,
		"PUT",
		"/internal/v1/archive-storage/"+j.ID+"/items/"+item.Key+"/reservation",
		"",
		budget,
		&reserved,
	); err != nil {
		return err
	}
	if reserved.Workflow != j.Workflow || reserved.ItemKey != item.Key || reserved.Closed {
		return fault.New("state_conflict")
	}
	content, err := json.Marshal(struct {
		Title    string              `json:"title"`
		Body     string              `json:"body_markdown"`
		Location *format.Location    `json:"location"`
		Capture  *format.CaptureTime `json:"capture_time"`
	}{item.Title, item.Body, item.Location, item.Capture})
	if err != nil {
		return err
	}
	request := wire.ImportMemoryRequest{
		Workflow:    j.Workflow,
		Key:         item.Key,
		Content:     content,
		Tags:        item.Tags,
		Collections: item.Collections,
	}
	var memory wire.ImportMemoryReceipt
	if err = s.Memories.Call(
		ctx,
		"PUT",
		"/internal/v1/imports/"+j.ID+"/memories/"+item.Key,
		"",
		request,
		&memory,
	); err != nil {
		return err
	}
	if err = s.Application.ImportMemoryMapped(ctx, j, item.Key, memory); err != nil {
		return err
	}
	for _, file := range item.Files {
		if err = s.applyFile(ctx, j, item.Key, file, dir); err != nil {
			return err
		}
	}
	return nil
}
func fileInput(file format.File) wire.ImportFileInput {
	return wire.ImportFileInput{
		Key:      file.Key,
		Filename: file.Name,
		Bytes:    file.Bytes,
		MIME:     "application/octet-stream",
		SHA256:   file.SHA256,
	}
}
