//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"github.com/google/uuid"
	admin "memoryplanet/contracts/administration"
	audit "memoryplanet/contracts/audit"
	wire "memoryplanet/contracts/command"
	"memoryplanet/identity/internal/administration"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
	"testing"
	"time"
)

func TestProfileIdempotencyAndOperatorRole(t *testing.T) {
	store, _ := fixtureStore(t)
	ctx := context.Background()
	owner, sessionID := seedAccount(t, store, false)
	user, err := store.Profile(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	session := identity.Session{ID: sessionID, User: user}
	name := "Обновлённое имя"
	value, err := (identity.ProfileChange{Name: &name}).Apply(user)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte("profile fixture"))
	command := wire.Metadata{Scope: "PATCH /api/v1/me", Key: uuid.NewString(), Hash: hash[:]}
	for range 2 {
		if _, err = store.UpdateProfile(ctx, session, command, user.Version, value); err != nil {
			t.Fatal(err)
		}
	}
	updated, err := store.Profile(ctx, owner)
	if err != nil || updated.Version != user.Version+1 || updated.DisplayName != name {
		t.Fatal("profile retry changed version", err)
	}
	page, err := store.AuditWindow(
		ctx,
		owner,
		audit.Window{Cutoff: time.Now(), CreatedAt: time.Now(), ID: "ffffffff-ffff-ffff-ffff-ffffffffffff"},
	)
	if err != nil || len(page.Items) != 1 || page.Items[0].Action != "profile.updated" {
		t.Fatal("profile audit repeated", err)
	}
	wrong := command
	wrong.Hash = make([]byte, 32)
	if _, err = store.UpdateProfile(
		ctx,
		session,
		wrong,
		user.Version,
		value,
	); fault.Code(
		err,
	) != "idempotency_conflict" {
		t.Fatal("idempotency rebound", err)
	}
	role := admin.RoleCommand{
		CommandID: uuid.NewString(),
		OwnerID:   owner,
		Action:    "grant-admin",
		Reason:    "Synthetic test",
	}
	for range 2 {
		if _, err = store.OperatorRole(ctx, role); err != nil {
			t.Fatal(err)
		}
	}
	updated, err = store.Profile(ctx, owner)
	if err != nil || !updated.IsAdmin || updated.AuthVersion != 2 {
		t.Fatal("role replay changed authentication twice", err)
	}
	if _, err = store.UpdateProfile(
		ctx,
		session,
		command,
		user.Version,
		value,
	); fault.Code(
		err,
	) != "authentication_required" {
		t.Fatal("old session acquired role", err)
	}
	role.Action = "revoke-admin"
	if _, err = store.OperatorRole(ctx, role); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("operator command replaced", err)
	}
	role.CommandID = uuid.NewString()
	if _, err = store.OperatorRole(ctx, role); err != nil {
		t.Fatal(err)
	}
	updated, err = store.Profile(ctx, owner)
	if err != nil || updated.IsAdmin || updated.AuthVersion != 3 {
		t.Fatal("revoked role persists", err)
	}
	accounts, err := store.AdminAccounts(ctx, administration.AccountQuery{Cutoff: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(accounts[0])
	var fields map[string]any
	if json.Unmarshal(encoded, &fields) != nil {
		t.Fatal("account result")
	}
	for _, forbidden := range []string{"memories", "media", "storage_key", "limit_bytes", "reserved_bytes"} {
		if _, ok := fields[forbidden]; ok {
			t.Fatal("foreign owner metadata in identity response", forbidden)
		}
	}
}
