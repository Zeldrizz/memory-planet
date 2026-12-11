package application

import (
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/journey-prober/internal/publicapi"
)

func TestRevokedFixtureRejectsProbeAndForeignRecords(t *testing.T) {
	f := testFixture()
	revoked := testRevocation(f)
	config := Config{
		Owner:  publicapi.Credentials{UserID: revoked.OwnerID},
		Reader: publicapi.Credentials{UserID: revoked.ReaderID},
	}
	if err := revoked.validate(config, f); err != nil {
		t.Fatal(err)
	}
	for name, replace := range map[string]func(*RevokedFixture){
		"baseline record": func(r *RevokedFixture) { r.MemoryID = f.Baseline.Records[0].ID },
		"mutation record": func(r *RevokedFixture) { r.MemoryID = f.Mutations.AccessRecord.ID },
		"other reader":    func(r *RevokedFixture) { r.ReaderID = uuid.NewString() },
		"duplicate ID":    func(r *RevokedFixture) { r.VariantID = r.AssetID },
		"expressed as a URL": func(r *RevokedFixture) {
			r.MemoryID = "https://example.test/"
		},
	} {
		t.Run(name, func(t *testing.T) {
			input := revoked
			replace(&input)
			if err := input.validate(config, f); err == nil {
				t.Fatal("invalid recovery fixture accepted")
			}
		})
	}
}

func TestRestoredRevocationChecksBothPrincipals(t *testing.T) {
	for _, tc := range []struct {
		name          string
		readerMemory  int
		readerMedia   int
		readerETag    string
		detachVariant bool
		wantError     bool
	}{
		{name: "both endpoints deny the verified reader", readerMemory: 404, readerMedia: 404},
		{name: "formerly shared card is readable", readerMemory: 200, readerMedia: 404, wantError: true},
		{name: "formerly shared media is readable", readerMemory: 404, readerMedia: 200, wantError: true},
		{name: "missing association in restored card", readerMemory: 404, readerMedia: 404, detachVariant: true, wantError: true},
		{name: "denial leaks validator", readerMemory: 404, readerMedia: 404, readerETag: "private-version", wantError: true},
		{name: "authentication failure is not denial", readerMemory: 401, readerMedia: 404, wantError: true},
		{name: "service failure is not denial", readerMemory: 404, readerMedia: 503, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			revoked := testRevocation(testFixture())
			memory := "/api/v1/memories/" + revoked.MemoryID
			content := "/api/v1/media/" + revoked.AssetID + "/variants/" + revoked.VariantID + "/content"
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.Path == "/api/v1/auth/login" {
					writeFixtureSession(w, r, revoked)
					return
				}
				cookie, err := r.Cookie("__Host-mp_session")
				if err != nil || r.URL.Query().Get("owner_id") != revoked.OwnerID {
					t.Error("read did not use a verified session and the data owner")
					w.WriteHeader(400)
					return
				}
				switch {
				case r.Method == http.MethodGet && r.URL.Path == memory:
					if cookie.Value == revoked.ReaderID {
						w.WriteHeader(tc.readerMemory)
						return
					}
					variant := revoked.VariantID
					if tc.detachVariant {
						variant = uuid.NewString()
					}
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprintf(w, `{"id":%q,"owner_id":%q,"state":"PUBLISHED","media":[{"id":%q,"variants":[{"id":%q,"role":"DISPLAY"}]}]}`, revoked.MemoryID, revoked.OwnerID, revoked.AssetID, variant)
				case r.Method == http.MethodHead && r.URL.Path == content:
					if cookie.Value == revoked.ReaderID {
						if tc.readerETag != "" {
							w.Header().Set("ETag", tc.readerETag)
						}
						w.WriteHeader(tc.readerMedia)
						return
					}
					w.Header().Set("ETag", "display-version")
					w.WriteHeader(200)
				default:
					t.Error("unexpected request during recovery access check")
					w.WriteHeader(500)
				}
			}))
			defer server.Close()
			roots := x509.NewCertPool()
			roots.AddCert(server.Certificate())
			connect := func(name, id string) *publicapi.Client {
				t.Helper()
				client, err := publicapi.New(publicapi.Options{
					Origin: server.URL, Roots: roots,
					Credentials: publicapi.Credentials{Email: name + "@example.test", Password: "fixture-password", UserID: id},
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(client.Close)
				return client
			}
			err := checkRestoredRevocation(t.Context(), connect("owner", revoked.OwnerID), connect("reader", revoked.ReaderID), revoked)
			if (err != nil) != tc.wantError {
				t.Fatalf("check returned %v", err)
			}
		})
	}
}

func testRevocation(f Fixture) RevokedFixture {
	return RevokedFixture{
		Version: 1, OwnerID: f.Baseline.OwnerID, ReaderID: f.Mutations.ReaderID,
		MemoryID: uuid.NewString(), AssetID: uuid.NewString(), VariantID: uuid.NewString(),
	}
}

func writeFixtureSession(w http.ResponseWriter, r *http.Request, revoked RevokedFixture) {
	var login struct {
		Email string `json:"email"`
	}
	if err := json.NewDecoder(r.Body).Decode(&login); err != nil {
		w.WriteHeader(400)
		return
	}
	var id string
	switch login.Email {
	case "owner@example.test":
		id = revoked.OwnerID
	case "reader@example.test":
		id = revoked.ReaderID
	default:
		w.WriteHeader(401)
		return
	}
	http.SetCookie(w, &http.Cookie{Name: "__Host-mp_session", Value: id, Path: "/", Secure: true, HttpOnly: true})
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(publicapi.Session{
		User: publicapi.User{ID: id, State: "ACTIVE"}, CSRF: "fixture-csrf", Expires: time.Now().Add(time.Hour),
	})
}
