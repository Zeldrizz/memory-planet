package administration

import (
	"github.com/google/uuid"
	"memoryplanet/platform/fault"
	"testing"
	"time"
)

func TestAuditSeekUsesImmutableUUID(t *testing.T) {
	now := time.Now().UTC()
	entry := Audit{ID: uuid.NewString(), CreatedAt: now}
	q, err := AuditSeek(now, entry.SeekKey())
	if err != nil || q.ID != entry.ID || !q.Before.Equal(now) {
		t.Fatal(q, err)
	}
	for _, key := range []string{"1", now.Format(time.RFC3339Nano) + "|01", now.Format(time.RFC3339Nano) + "|" + uuid.Nil.String(), now.Add(time.Second).Format(time.RFC3339Nano) + "|" + entry.ID} {
		if _, err := AuditSeek(now, key); fault.Code(err) != "invalid_cursor" {
			t.Fatal("invalid seek accepted", key, err)
		}
	}
}
