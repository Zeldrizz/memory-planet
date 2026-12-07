package transport

import (
	"crypto/ed25519"
	"net/http"
	"time"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type delegationEdge struct {
	Caller       string
	ParentCaller string
	ParentScope  string
	Audience     string
	Scope        string
}

// These edges describe operation classes, not general impersonation. Background
// jobs use persisted command IDs and do not exchange expired browser authority.
var nestedEdges = []delegationEdge{
	{"media", "web-bff", "media:user-command", "archives", "archive:upload-command"},
	{"memories", "web-bff", "memory:user-command", "media", "media:owner-inspection"},
	{"media", "web-bff", "media:user-command", "memories", "memory:media-access"},
	{"media", "web-bff", "media:user-command", "memories", "memory:upload-command"},
	{"archives", "web-bff", "archive:user-command", "memories", "memory:archive-access"},
	{"archives", "web-bff", "archive:user-command", "media", "media:archive-access"},
	{"media", "archives", "media:archive-access", "memories", "memory:media-access"},
}

func (s *Server) exchangeRoutes(mux *http.ServeMux) {
	mux.Handle(
		"POST /internal/v1/delegations/exchange",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			caller, err := identitytls.Identity(r.TLS)
			if err != nil {
				return fault.New("operation_not_allowed")
			}
			var in struct {
				Token    string `json:"token"`
				Audience string `json:"audience"`
				Scope    string `json:"scope"`
			}
			if err = decode(w, r, &in); err != nil {
				return err
			}
			verifier := delegation.Verifier{
				Audience: caller,
				Keys:     map[string]ed25519.PublicKey{s.Signer.KeyID: s.Signer.PublicKey()},
			}
			var parent delegation.Claims
			found := false
			for _, edge := range nestedEdges {
				if edge.Caller != caller || edge.Audience != in.Audience || edge.Scope != in.Scope {
					continue
				}
				claims, err := verifier.Verify(
					in.Token,
					identitytls.URI(edge.ParentCaller),
					edge.ParentScope,
					time.Now(),
				)
				if err != nil {
					continue
				}
				parent = claims
				found = true
				break
			}
			if !found || parent.Depth >= 4 || !parent.ExpiresAt.After(time.Now()) {
				return fault.New("operation_not_allowed")
			}
			if err = s.Accounts.SessionActive(
				r.Context(),
				wire.SessionStatus{
					UserID:      parent.Subject,
					SessionID:   parent.SessionID,
					AuthVersion: parent.AuthVersion,
				},
			); err != nil {
				return err
			}
			token, err := s.Signer.IssueUntil(
				parent.Subject,
				parent.SessionID,
				parent.AuthVersion,
				caller,
				in.Audience,
				in.Scope,
				parent.Depth+1,
				parent.ExpiresAt.Time,
			)
			if err != nil {
				return fault.New("operation_not_allowed")
			}
			return servicehttp.JSON(w, 200, map[string]string{"token": token})
		}), "media", "archives", "memories"),
	)
}
