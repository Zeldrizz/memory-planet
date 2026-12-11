package archiveio

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/blob"
	"memoryplanet/platform/fault"
)

type testAuthority struct{ proof wire.Proof }

func (a *testAuthority) Proof(context.Context, string, string) (wire.Proof, error) {
	return a.proof, nil
}

type testIdentity struct{ status identity.AccountStatus }

func (a testIdentity) Status(context.Context, string) (identity.AccountStatus, error) {
	return a.status, nil
}

type writeRepository struct {
	Repository
	write     Write
	published int
	settled   []bool
}

func (r *writeRepository) BeginArchiveWrite(
	context.Context,
	wire.Workflow,
	string,
	int64,
	identity.AccountStatus,
) (Write, error) {
	return r.write, nil
}
func (r *writeRepository) FinishArchiveWrite(_ context.Context, _ Write, settled bool) error {
	r.settled = append(r.settled, settled)
	return nil
}

func (r *writeRepository) PublishArchiveOutput(
	_ context.Context,
	w Write,
	_ identity.AccountStatus,
) (wire.Output, error) {
	r.published++
	o := w.Output
	o.Ready = true
	return o, nil
}

type writeBlobs struct {
	blob.Store
	data     []byte
	puts     int
	afterPut func()
}

func (b *writeBlobs) PutArchive(context.Context, string, io.Reader, int64, string) error {
	b.puts++
	if b.afterPut != nil {
		b.afterPut()
	}
	return nil
}
func (b *writeBlobs) Read(context.Context, string, string) (io.ReadCloser, blob.Info, error) {
	return io.NopCloser(bytes.NewReader(b.data)), blob.Info{Bytes: int64(len(b.data))}, nil
}
func TestArchiveWriteVerifiesUnknownOutcomeAndNeverReissuesPUT(t *testing.T) {
	for _, test := range []struct {
		name                    string
		allowed, corrupt, close bool
		want                    string
	}{{"fresh", true, false, false, ""}, {"unknown completion", false, false, false, ""}, {"corrupt remote", false, true, false, "storage_integrity_error"}, {"cancel during put", true, false, true, "state_conflict"}} {
		t.Run(test.name, func(t *testing.T) {
			data := []byte("ZIP contents")
			hash := sha256.Sum256(data)
			workflow := wire.Workflow{
				ID:              uuid.NewString(),
				OwnerID:         uuid.NewString(),
				Kind:            "EXPORT",
				Generation:      1,
				OwnerGeneration: 1,
				RecoveryEpoch:   uuid.NewString(),
			}
			authority := &testAuthority{
				wire.Proof{Workflow: workflow, State: "RUNNING", ExpiresAt: time.Now().Add(time.Hour)},
			}
			repo := &writeRepository{
				write: Write{
					ID:       uuid.NewString(),
					Workflow: workflow,
					Allowed:  test.allowed,
					Key:      "private/not-returned",
					Output: wire.Output{
						ID:     uuid.NewString(),
						Bytes:  int64(len(data)),
						SHA256: hex.EncodeToString(hash[:]),
					},
				},
			}
			blobs := &writeBlobs{data: data}
			if test.corrupt {
				blobs.data = []byte("ZIP altered!")
			}
			if test.close {
				blobs.afterPut = func() {
					authority.proof.Closed = true
					authority.proof.State = "CANCELLED"
					authority.proof.Generation++
				}
			}
			s := Service{
				Epoch:      workflow.RecoveryEpoch,
				Repository: repo,
				Authority:  authority,
				Identity: testIdentity{
					identity.AccountStatus{
						ID:          workflow.OwnerID,
						State:       "ACTIVE",
						Provisioned: true,
						Generation:  1,
						Version:     1,
					},
				},
				Blobs: blobs,
			}
			_, err := s.Write(
				context.Background(),
				workflow.ID,
				repo.write.Output.ID,
				workflow.OwnerID,
				1,
				int64(len(data)),
				bytes.NewReader(data),
			)
			if (test.want == "" && err != nil) || (test.want != "" && fault.Code(err) != test.want) {
				t.Fatal("wrong write outcome", err)
			}
			if (blobs.puts == 1) != test.allowed {
				t.Fatal("reissued uncertain PUT")
			}
			if (repo.published == 1) != (test.want == "") {
				t.Fatal("invalid output published")
			}
		})
	}
}

type outputOwnerGuard struct {
	Repository
	calls int
}

func (r *outputOwnerGuard) BeginArchiveWrite(context.Context, wire.Workflow, string, int64, identity.AccountStatus) (Write, error) {
	r.calls++
	return Write{}, fault.New("dependency_unavailable")
}

func TestArchiveWriteRejectsSubstitutedOwnerOrWorkflowBeforeStorage(t *testing.T) {
	workflow := wire.Workflow{ID: uuid.NewString(), OwnerID: uuid.NewString(), Kind: "EXPORT", Generation: 1, OwnerGeneration: 1, RecoveryEpoch: uuid.NewString()}
	for _, field := range []string{"owner", "workflow"} {
		t.Run(field, func(t *testing.T) {
			repository := &outputOwnerGuard{}
			authority := &testAuthority{proof: wire.Proof{Workflow: workflow, State: "RUNNING", ExpiresAt: time.Now().Add(time.Minute)}}
			service := Service{Repository: repository, Authority: authority, Epoch: workflow.RecoveryEpoch,
				Identity: testIdentity{status: identity.AccountStatus{ID: workflow.OwnerID, State: "ACTIVE", Provisioned: true, Generation: 1, Version: 1}}}
			owner, id := workflow.OwnerID, workflow.ID
			if field == "owner" {
				owner = uuid.NewString()
			} else {
				id = uuid.NewString()
			}
			if _, err := service.Write(t.Context(), id, uuid.NewString(), owner, 1, 1, strings.NewReader("x")); fault.Code(err) != "state_conflict" || repository.calls != 0 {
				t.Fatal("substituted workflow reached storage", repository.calls, err)
			}
		})
	}
}
