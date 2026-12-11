package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/fault"
)

type contentAuthority struct {
	actor string
	owner identity.AccountStatus
	err   error
}

func (a contentAuthority) Authorize(
	context.Context,
	string,
	*tls.ConnectionState,
	string,
) (delegation.Claims, error) {
	return delegation.Claims{Subject: a.actor}, a.err
}
func (a contentAuthority) Exchange(context.Context, string, string, string) (string, error) {
	return "child", nil
}
func (a contentAuthority) Status(context.Context, string) (identity.AccountStatus, error) {
	return a.owner, nil
}

type memoryPermission struct {
	proof wire.Permission
	err   error
	calls int
}

func (m *memoryPermission) AuthorizeContent(
	context.Context,
	string,
	string,
	string,
	string,
) (wire.Permission, error) {
	m.calls++
	return m.proof, m.err
}

type physicalContent struct {
	calls int
	err   error
}

func (p *physicalContent) Content(context.Context, wire.Permission) (processing.Content, error) {
	p.calls++
	return processing.Content{
		Key:        "private-key",
		Filename:   "fixture.txt",
		Mime:       "text/plain",
		SHA256:     strings.Repeat("a", 64),
		Bytes:      128,
		Attachment: true,
	}, p.err
}

type unreadableBlob struct {
	blob.Store
	reads int
}

func (b *unreadableBlob) Read(context.Context, string, string) (io.ReadCloser, blob.Info, error) {
	b.reads++
	return nil, blob.Info{}, errors.New("must not read")
}

func TestContentChecksAccessAndPhysicalStateBeforeConditionalResponse(t *testing.T) {
	owner, asset := uuid.NewString(), uuid.NewString()
	for _, method := range []string{"GET", "HEAD"} {
		t.Run(method, func(t *testing.T) {
			cases := []struct {
				name                         string
				authErr, aclErr, physicalErr error
				deleting                     bool
				status                       int
			}{
				{name: "expired session", authErr: fault.New("authentication_required"), status: 401},
				{name: "friendship revoked", aclErr: fault.New("resource_not_found"), status: 404},
				{name: "owner deleting", deleting: true, status: 404},
				{name: "physical blob retired", physicalErr: fault.New("resource_not_found"), status: 404},
				{name: "authorized unchanged", status: 304},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					state := "ACTIVE"
					if tc.deleting {
						state = "DELETING"
					}
					access := &memoryPermission{
						proof: wire.Permission{
							Owner: true,
							Fence: wire.Fence{AssetID: asset, OwnerID: owner, OwnerGeneration: 1},
						},
						err: tc.aclErr,
					}
					content := &physicalContent{err: tc.physicalErr}
					objects := &unreadableBlob{}
					s := Server{
						Authority: contentAuthority{
							actor: owner,
							owner: identity.AccountStatus{
								ID:          owner,
								Generation:  1,
								State:       state,
								Provisioned: true,
							},
							err: tc.authErr,
						},
						ContentAccess: access,
						Contents:      content,
						Blobs:         objects,
						Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
					}
					req := httptest.NewRequest(method, "/original", nil)
					req.SetPathValue("id", asset)
					req.Header.Set("Authorization", "Bearer delegated")
					req.Header.Set("If-None-Match", "*")
					req.Header.Set("Range", "bytes=0-7")
					response := httptest.NewRecorder()
					s.serveContent(response, req)
					if response.Code != tc.status {
						t.Fatalf("status=%d want=%d", response.Code, tc.status)
					}
					if objects.reads != 0 {
						t.Fatal("conditional request unexpectedly read storage")
					}
					if tc.status != 304 && response.Header().Get("ETag") != "" {
						t.Fatal("denied request disclosed ETag")
					}
					if tc.authErr != nil && access.calls != 0 {
						t.Fatal("invalid actor reached ACL service")
					}
					if (tc.aclErr != nil || tc.deleting) && content.calls != 0 {
						t.Fatal("denied ACL reached physical storage")
					}
				})
			}
		})
	}
}

func TestAuthorizedHEADIgnoresRangeHeaders(t *testing.T) {
	owner, asset := uuid.NewString(), uuid.NewString()
	for _, test := range []struct {
		name, range_, ifRange, ifNone string
		status                        int
	}{
		{name: "complete metadata", status: 200},
		{name: "satisfiable range", range_: "bytes=0-7", status: 200},
		{name: "unsatisfiable range", range_: "bytes=9999-", status: 200},
		{name: "malformed range", range_: "invalid", status: 200},
		{name: "mismatched range condition", range_: "bytes=0-7", ifRange: `"other"`, status: 200},
		{name: "conditional still evaluated", range_: "invalid", ifNone: "*", status: 304},
	} {
		t.Run(test.name, func(t *testing.T) {
			access := &memoryPermission{proof: wire.Permission{Owner: true, Fence: wire.Fence{AssetID: asset, OwnerID: owner, OwnerGeneration: 1}}}
			physical := &physicalContent{}
			blobs := &unreadableBlob{}
			server := Server{Authority: contentAuthority{actor: owner, owner: identity.AccountStatus{ID: owner, Generation: 1, State: "ACTIVE", Provisioned: true}}, ContentAccess: access, Contents: physical, Blobs: blobs, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			request := httptest.NewRequest("HEAD", "/original", nil)
			request.SetPathValue("id", asset)
			request.Header.Set("Authorization", "Bearer delegated")
			request.Header.Set("Range", test.range_)
			request.Header.Set("If-Range", test.ifRange)
			request.Header.Set("If-None-Match", test.ifNone)
			response := httptest.NewRecorder()
			server.serveContent(response, request)
			if response.Code != test.status || response.Body.Len() != 0 || response.Header().Get("Content-Range") != "" {
				t.Fatal("HEAD evaluated a byte range", response.Code, response.Header(), response.Body.Len())
			}
			if test.status == 200 && response.Header().Get("Content-Length") != "128" {
				t.Fatal("HEAD length is not the full representation", response.Header())
			}
			if access.calls != 1 || physical.calls != 1 || blobs.reads != 0 || response.Header().Get("ETag") == "" {
				t.Fatal("HEAD skipped fresh authorization or fetched file bytes", access.calls, physical.calls, blobs.reads)
			}
		})
	}
}
