//go:build integration

package postgres_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	attachments "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	uploadsaga "memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func TestRoutedRequestRepository(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_requests")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	directory := &socialDirectory{inner: commandAuthority(f), admins: f.admins}
	root, err := postgres.NewRoutedRepository(router, directory, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	ctx, keys := t.Context(), memoryReadKeys()
	request := func(t *testing.T, actor, owner string, candidates []string) *postgres.RequestRepository {
		t.Helper()
		repo, err := root.Request(actorSnapshot(f, actor), owner, candidates)
		if err != nil {
			t.Fatal(err)
		}
		return repo
	}

	t.Run("request_copies_identity_and_candidates_and_never_switches_owner", func(t *testing.T) {
		snapshot := f.fresh()
		candidates := []string{f.b}
		repo, err := root.Request(snapshot, f.b, candidates)
		if err != nil {
			t.Fatal(err)
		}
		snapshot.Actor = f.a
		snapshot.Statuses[0].State = "DELETED"
		snapshot.Profiles[0].DisplayName = "Injected profile"
		candidates[0] = f.a
		record, err := repo.Memory(ctx, f.actor, f.records[f.b][0])
		if err != nil || record.OwnerID != f.b || record.Title == "Stale misplaced copy" {
			t.Fatal(record, err)
		}
		if out, err := repo.Memory(ctx, f.a, f.records[f.b][0]); fault.Code(err) != "invalid_request" || out.ID != "" {
			t.Fatal("method switched bound actor", out, err)
		}
		same := request(t, f.actor, f.a, nil)
		if out, err := same.Memory(ctx, f.actor, f.records[f.actor][0]); fault.Code(err) != "resource_not_found" || out.ID != "" {
			t.Fatal("co-located owner hint was ignored", out, err)
		}
		page, err := repo.ListMemories(ctx, f.actor, memory.Filter{Owner: "friends"}, 50, "", keys)
		if err != nil || len(page.Items) != 23 {
			t.Fatal("caller changed retained owner selection", len(page.Items), err)
		}
	})

	t.Run("all_read_groups_share_the_selected_authoritative_scope", func(t *testing.T) {
		repo := request(t, f.actor, f.b, []string{f.a, f.b})
		page, err := repo.ListMemories(ctx, f.actor, memory.Filter{Owner: "friends"}, 50, "", keys)
		if err != nil || len(page.Items) != 46 {
			t.Fatal(len(page.Items), err)
		}
		items, err := repo.MapMemories(ctx, f.actor, memory.Filter{Owner: "friends"}, memory.Bounds{West: 69, East: 70, South: 41, North: 42}, 7, keys)
		if err != nil || len(items) != 1 || items[0].Count != 46 {
			t.Fatal(items, err)
		}
		expanded, err := repo.ExpandCluster(ctx, f.actor, items[0].Token, "", 50, keys)
		if err != nil || len(expanded.Items) != 46 {
			t.Fatal(len(expanded.Items), err)
		}
		if _, err = repo.ClusterPreviews(ctx, f.actor, items[0].Token, "", 10, keys); err != nil {
			t.Fatal(err)
		}
		if facets, err := repo.ListMemoryFilters(ctx, f.actor, 50, "", keys); err != nil || len(facets.Items) == 0 {
			t.Fatal(facets, err)
		}
		if friends, err := repo.ListSocial(ctx, f.actor, "friends", "", 50, "", keys); err != nil || len(friends.Items) != 3 {
			t.Fatal(friends, err)
		}
		if profile, err := repo.ProfileByID(ctx, f.actor, f.b); err != nil || len(profile) == 0 {
			t.Fatal(string(profile), err)
		}
	})

	t.Run("memory_and_library_commands_keep_versions_and_privacy_receipts", func(t *testing.T) {
		repo := request(t, f.b, f.b, nil)
		created, err := repo.CreateMemory(ctx, ownerMutation(f.b, "POST /api/v1/memories"), createInput("Composed memory"))
		if err != nil {
			t.Fatal(err)
		}
		title := "Changed through complete port"
		if _, err = repo.PatchMemory(ctx, ownerMutation(f.b, "PATCH /api/v1/memories/"+created.ID), created.ID, 1, memory.Patch{Title: memory.Optional[string]{Set: true, Value: &title}}, keys); err != nil {
			t.Fatal(err)
		}
		if _, err = repo.TransitionMemory(ctx, ownerMutation(f.b, "POST /api/v1/memories/"+created.ID+"/publish"), created.ID, 2, "publish", keys); err != nil {
			t.Fatal(err)
		}
		group, err := repo.CreateLibrary(ctx, ownerMutation(f.b, "POST /api/v1/audience-groups"), library.Group, library.Input{Name: "Composed group"})
		if err != nil {
			t.Fatal(err)
		}
		memberPath := "/api/v1/audience-groups/" + group.ID + "/members/" + f.actor
		if _, err = repo.SetMembership(ctx, ownerMutation(f.b, "PUT "+memberPath), group.ID, f.actor, 1, true, keys); err != nil {
			t.Fatal(err)
		}
		if members, err := repo.ListGroupMembers(ctx, f.b, group.ID, 20, "", keys); err != nil || len(members.Items) != 1 {
			t.Fatal(members, err)
		}
		album, err := repo.CreateLibrary(ctx, ownerMutation(f.b, "POST /api/v1/collections"), library.Collection, library.Input{Title: "Composed album"})
		if err != nil {
			t.Fatal(err)
		}
		path := "/api/v1/collections/" + album.ID + "/memories/" + created.ID
		if _, err = repo.SetCollectionMemory(ctx, ownerMutation(f.b, "PUT "+path), album.ID, created.ID, 1, true, keys); err != nil {
			t.Fatal(err)
		}
		if nodes, err := repo.Library(ctx, f.b, library.Collection, album.ID); err != nil || len(nodes) != 1 {
			t.Fatal(nodes, err)
		}
		if nodes, err := repo.ListLibrary(ctx, f.b, library.Collection, false, 20, "", keys); err != nil || len(nodes.Items) != 1 {
			t.Fatal(nodes, err)
		}
		tag, err := repo.CreateLibrary(ctx, ownerMutation(f.b, "POST /api/v1/tags"), library.Tag, library.Input{Name: "Before rename"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = repo.UpdateLibrary(ctx, ownerMutation(f.b, "PATCH /api/v1/tags/"+tag.ID), tag.ID, 1, library.Tag, library.Input{Name: "After rename"}, keys); err != nil {
			t.Fatal(err)
		}
		if _, err = repo.DeleteLibrary(ctx, ownerMutation(f.b, "DELETE /api/v1/tags/"+tag.ID), tag.ID, 2, library.Tag, "", keys); err != nil {
			t.Fatal(err)
		}
		if activity, err := repo.ListMemoryActivity(ctx, f.b, created.ID, 20, "", keys); err != nil || len(activity.Items) == 0 {
			t.Fatal(activity, err)
		}
		current := memoryVersion(t, f.admins[1], created.ID)
		removed, err := repo.TransitionMemory(ctx, ownerMutation(f.b, "DELETE /api/v1/memories/"+created.ID), created.ID, current, "trash", keys)
		if err != nil || removed.OperationID == "" {
			t.Fatal(removed, err)
		}
		if op, err := repo.PrivacyOperation(ctx, f.b, removed.OperationID); err != nil || op["privacy_state"] != "APPLIED_PENDING_JOURNAL" {
			t.Fatal(op, err)
		}
		if activity, err := repo.ListMemoryActivity(ctx, f.b, created.ID, 20, "", keys); fault.Code(err) != "resource_not_found" || len(activity.Items) != 0 {
			t.Fatal("trashed memory exposed its history", activity, err)
		}
	})

	t.Run("material_commands_and_upload_access_use_the_bound_storage_owner", func(t *testing.T) {
		repo := request(t, f.b, f.b, nil)
		logical, err := postgres.NewRoutedAttachments(router)
		if err != nil {
			t.Fatal(err)
		}
		ready := readyMaterial(t, f, logical, f.b, f.records[f.b][0])
		asset := ready.Fence.AssetID
		if out, err := repo.InspectAttachment(ctx, f.b, asset); err != nil || out.Fence.OwnerID != f.b {
			t.Fatal(out, err)
		}
		if out, err := repo.AuthorizeMedia(ctx, f.b, asset, ""); err != nil || out.Fence.OwnerID != f.b {
			t.Fatal(out, err)
		}
		caption := "Composed caption"
		if _, err = repo.UpdateMedia(ctx, ownerMutation(f.b, "PATCH /api/v1/media/"+asset), asset, materialVersion(t, f.admins[1], asset), &caption, nil); err != nil {
			t.Fatal(err)
		}
		inspected, err := repo.InspectAttachment(ctx, f.b, asset)
		if err != nil {
			t.Fatal(err)
		}
		patch := memory.Patch{Location: memory.Optional[memory.Location]{Set: true, Value: &memory.Location{Lon: 69.29, Lat: 41.35, Source: "EXIF_ACCEPTED"}}}
		id := ready.Fence.MemoryID
		if _, err = repo.ApplyMediaMetadata(ctx, ownerMutation(f.b, "POST /api/v1/memories/"+id+"/apply-metadata"), id, memoryVersion(t, f.admins[1], id), inspected, patch, keys); err != nil {
			t.Fatal(err)
		}
		if _, err = repo.ReprocessMedia(ctx, ownerMutation(f.b, "POST /api/v1/media/"+asset+"/reprocess"), asset, materialVersion(t, f.admins[1], asset)); err != nil {
			t.Fatal(err)
		}
		upload, err := repo.StartUpload(ctx, ownerMutation(f.b, "POST /api/v1/memories/"+f.records[f.b][1]+"/uploads"), f.records[f.b][1], uploads.Input{Filename: "composed.jpg", MIME: "image/jpeg", Bytes: 128, SHA256: strings.Repeat("a", 64)}, 1024)
		if err != nil || upload.ID == "" {
			t.Fatal(upload, err)
		}
		prepared, err := postgres.NewRoutedUploads(router, directory)
		if err != nil {
			t.Fatal(err)
		}
		port, err := prepared.ForOwner(f.b)
		if err != nil {
			t.Fatal(err)
		}
		coordinator := uploadsaga.Coordinator{Repository: port, Media: mediaPreparation(func(ctx context.Context, input uploads.Preparation) (uploads.Prepared, error) {
			proof, err := prepared.ProveUploadPreparation(ctx, f.b, upload.ID)
			if err != nil {
				return uploads.Prepared{}, err
			}
			if proof.Fence != input.Fence {
				t.Fatal("physical preparation changed the admitted fence")
			}
			return uploads.Prepared{Fence: input.Fence, RequestHash: input.RequestHash}, nil
		})}
		if err = coordinator.Once(ctx, upload.ID); err != nil {
			t.Fatal(err)
		}
		if allowed, err := repo.AuthorizeUpload(ctx, f.b, upload.ID, true); err != nil || allowed.Fence.OwnerID != f.b {
			t.Fatal(allowed, err)
		}
		same := request(t, f.actor, f.a, nil)
		if out, err := same.InspectAttachment(ctx, f.actor, asset); fault.Code(err) != "resource_not_found" || out.Fence.AssetID != "" {
			t.Fatal("ownerless material lookup escaped", out, err)
		}
	})

	t.Run("social_commands_use_the_actor_ledger_not_the_resource_owner_hint", func(t *testing.T) {
		a := request(t, f.a, f.a, nil)
		pending, err := a.FriendRequest(ctx, ownerMutation(f.a, "POST /api/v1/friend-requests"), f.b)
		if err != nil {
			t.Fatal(err)
		}
		b := request(t, f.b, f.b, nil)
		if _, err = b.RequestAction(ctx, ownerMutation(f.b, "POST /api/v1/friend-requests/"+pending.ID+"/accept"), pending.ID, 1, true); err != nil {
			t.Fatal(err)
		}
		if friendship, err := b.Friendship(ctx, f.b, pending.ID); err != nil || len(friendship) == 0 {
			t.Fatal(string(friendship), err)
		}
		if _, err = b.RestrictPerson(ctx, ownerMutation(f.b, "PUT /api/v1/me/blocks/"+f.a), f.a, "block", keys); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("actor_rebinding_is_rejected_across_all_operation_families", func(t *testing.T) {
		repo := request(t, f.actor, f.b, []string{f.b})
		calls := []func() error{
			func() error { _, err := repo.ListSocial(ctx, f.a, "friends", "", 10, "", keys); return err },
			func() error { _, err := repo.ListMemoryFilters(ctx, f.a, 10, "", keys); return err },
			func() error {
				_, err := repo.CreateMemory(ctx, ownerMutation(f.a, "POST /api/v1/memories"), createInput("Forged actor"))
				return err
			},
			func() error {
				_, err := repo.CreateLibrary(ctx, ownerMutation(f.a, "POST /api/v1/tags"), library.Tag, library.Input{Name: "Forged tag"})
				return err
			},
			func() error {
				_, err := repo.FriendRequest(ctx, ownerMutation(f.a, "POST /api/v1/friend-requests"), f.b)
				return err
			},
			func() error { _, err := repo.AuthorizeUpload(ctx, f.a, uuid.NewString(), true); return err },
			func() error { _, err := repo.AuthorizeMedia(ctx, f.a, uuid.NewString(), "original"); return err },
		}
		for _, call := range calls {
			if err := call(); fault.Code(err) != "invalid_request" {
				t.Fatal("changed actor reached a dependency", err)
			}
		}
		wrong := attachments.Reservation{OwnerID: f.a}
		if out, err := repo.ReserveAttachment(ctx, wrong); fault.Code(err) != "resource_not_found" || out.Fence.AssetID != "" {
			t.Fatal(out, err)
		}
		if out, err := repo.BindAttachment(ctx, attachments.Fence{OwnerID: f.a}); fault.Code(err) != "resource_not_found" || out.Fence.AssetID != "" {
			t.Fatal(out, err)
		}
	})

	t.Run("request_validation_rejects_missing_stale_or_duplicate_authority", func(t *testing.T) {
		stale := f.fresh()
		stale.CheckedAt = time.Now().Add(-6 * time.Second)
		if repo, err := root.Request(stale, f.b, nil); fault.Code(err) != "dependency_unavailable" || repo != nil {
			t.Fatal(repo, err)
		}
		duplicate := f.fresh()
		duplicate.Statuses = append(slices.Clone(duplicate.Statuses), duplicate.Statuses[0])
		if repo, err := root.Request(duplicate, f.b, nil); fault.Code(err) != "dependency_unavailable" || repo != nil {
			t.Fatal(repo, err)
		}
		if repo, err := root.Request(f.fresh(), uuid.NewString(), nil); fault.Code(err) != "dependency_unavailable" || repo != nil {
			t.Fatal(repo, err)
		}
	})
}

func TestRequestRepositoryWithUnrelatedPausedPrimary(t *testing.T) {
	f := testkit.SQLShards(t, "mp_memories_requests")
	_, router := memoryReadRouterWithLimit(t, f, 1, 1)
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	status := identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "request_owner", DisplayName: "Request owner", Avatar: "planet-sage"}
	directory := &commandDirectory{statuses: map[string]identity.AccountStatus{owner: status}}
	root, err := postgres.NewRoutedRepository(router, directory, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	snapshot := access.Snapshot{Actor: owner, CheckedAt: time.Now(), Statuses: []identity.AccountStatus{status}, Profiles: []identity.ProfileCard{{ID: owner, Handle: status.Handle, DisplayName: status.DisplayName, Avatar: status.Avatar, Version: 1}}}
	repo, err := root.Request(snapshot, owner, nil)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	created, err := repo.CreateMemory(t.Context(), ownerMutation(owner, "POST /api/v1/memories"), createInput("Composed healthy B"))
	if err != nil {
		t.Fatal(err)
	}
	if record, err := repo.Memory(t.Context(), owner, created.ID); err != nil || record.OwnerID != owner {
		t.Fatal(record, err)
	}
	if nodes, err := repo.ListLibrary(t.Context(), owner, library.Category, false, 20, "", memoryReadKeys()); err != nil || len(nodes.Items) == 0 {
		t.Fatal(nodes, err)
	}
	t.Logf("Complete request repository created and read healthy B data with A physically paused in %s", time.Since(started))
}
