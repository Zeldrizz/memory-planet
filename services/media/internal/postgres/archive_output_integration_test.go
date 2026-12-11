//go:build integration

package postgres_test

import (
	"context"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/platform/fault"
	"strings"
	"sync"
	"testing"
)

func TestArchiveSingleWriterAndCancelBeforePublish(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status := owner(t, s)
	request := archiveRequest(s, status, 1024)
	if _, err := s.ReserveArchive(ctx, request, status); err != nil {
		t.Fatal(err)
	}
	q := wire.OutputRequest{Workflow: request.Workflow, Bytes: 512, SHA256: strings.Repeat("b", 64)}
	out, err := s.AllocateArchiveOutput(ctx, q, status)
	if err != nil {
		t.Fatal(err)
	}
	same, err := s.AllocateArchiveOutput(ctx, q, status)
	if err != nil || same != out {
		t.Fatal("allocation retry", same, err)
	}
	altered := q
	altered.SHA256 = strings.Repeat("c", 64)
	if _, err = s.AllocateArchiveOutput(ctx, altered, status); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("immutable output changed", err)
	}
	if _, err = s.BeginArchiveWrite(
		ctx,
		q.Workflow,
		out.ID,
		511,
		status,
	); fault.Code(
		err,
	) != "invalid_request" {
		t.Fatal("wrong content length admitted", err)
	}
	var wg sync.WaitGroup
	writes := make(chan archiveio.Write, 4)
	errs := make(chan error, 4)
	for range 4 {
		wg.Go(
			func() { w, e := s.BeginArchiveWrite(ctx, q.Workflow, out.ID, 512, status); writes <- w; errs <- e },
		)
	}
	wg.Wait()
	close(writes)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var admitted archiveio.Write
	count := 0
	for w := range writes {
		if w.Allowed {
			admitted = w
			count++
		}
	}
	if count != 1 {
		t.Fatal("multiple physical PUT admissions", count)
	}
	assertArchiveWriteBinding(t, s, admitted, "app.archive_writes", func(w archiveio.Write) error {
		return s.FinishArchiveWrite(ctx, w, true)
	})
	receipt, err := s.CloseArchive(ctx, q.Workflow, status)
	if err != nil || receipt.Complete {
		t.Fatal("released live writer", receipt, err)
	}
	if _, err = s.PublishArchiveOutput(ctx, admitted, status); fault.Code(err) != "state_conflict" {
		t.Fatal("closed output became ready", err)
	}
	if _, err = s.ClaimBlobDelete(ctx, status.ID, out.ID); fault.Code(err) != "state_conflict" {
		t.Fatal("GC raced external PUT", err)
	}
	if err = s.FinishArchiveWrite(ctx, admitted, true); err != nil {
		t.Fatal(err)
	}
	claim, err := s.ClaimBlobDelete(ctx, status.ID, out.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.ConfirmBlobDeleted(ctx, claim); err != nil {
		t.Fatal(err)
	}
	receipt, err = s.CloseArchive(ctx, q.Workflow, status)
	if err != nil || !receipt.Complete {
		t.Fatal(receipt, err)
	}
	if _, err = s.BeginArchiveWrite(
		ctx,
		q.Workflow,
		out.ID,
		512,
		status,
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("key reused after deletion", err)
	}
}
func TestArchiveRetentionDownloadAndQuotaSeparation(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status := owner(t, s)
	request := archiveRequest(s, status, 1024)
	if _, err := s.ReserveArchive(ctx, request, status); err != nil {
		t.Fatal(err)
	}
	q := wire.OutputRequest{Workflow: request.Workflow, Bytes: 512, SHA256: strings.Repeat("b", 64)}
	out, err := s.AllocateArchiveOutput(ctx, q, status)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.ArchiveDownload(ctx, q.Workflow, out.ID, status); fault.Code(err) != "resource_not_found" {
		t.Fatal("unverified file exposed", err)
	}
	write, err := s.BeginArchiveWrite(ctx, q.Workflow, out.ID, 512, status)
	if err != nil {
		t.Fatal(err)
	}
	out, err = s.PublishArchiveOutput(ctx, write, status)
	if err != nil || !out.Ready {
		t.Fatal("publish verified receipt", out, err)
	}
	receipt, err := s.RetainArchive(ctx, q.Workflow, status)
	if err != nil || !receipt.Complete || receipt.Closed {
		t.Fatal(receipt, err)
	}
	content, err := s.ArchiveDownload(ctx, q.Workflow, out.ID, status)
	if err != nil || content.Bytes != 512 {
		t.Fatal(content, err)
	}
	usage, err := s.UsageSnapshot(ctx, status)
	if err != nil || usage.Usage.CommittedBytes != 0 || usage.Usage.ReservedBytes != 0 ||
		usage.Usage.TemporaryArchiveBytes != 1024 {
		t.Fatal(usage, err)
	}
	closing := q.Workflow
	closing.Generation++
	if _, err = s.CloseArchive(ctx, closing, status); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ArchiveDownload(ctx, q.Workflow, out.ID, status); fault.Code(err) != "resource_not_found" {
		t.Fatal("closed download survived", err)
	}
}
