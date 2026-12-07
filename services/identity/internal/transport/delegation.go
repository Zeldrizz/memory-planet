package transport

import (
	"net/http"
	"time"

	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
)

type authoritySession struct {
	User        identity.User `json:"user"`
	CSRF        string        `json:"csrf_token"`
	ExpiresAt   time.Time     `json:"expires_at"`
	ID          string        `json:"session_id"`
	AuthVersion int64         `json:"auth_version"`
	Blocked     bool          `json:"blocked"`
}

func sessionAuthority(session identity.Session, csrf string) authoritySession {
	return authoritySession{
		User: session.User, CSRF: csrf, ExpiresAt: session.AbsoluteExpiresAt,
		ID: session.ID, AuthVersion: session.User.AuthVersion, Blocked: session.User.Blocked,
	}
}

// A fresh session check and delegation use the same authoritative account row.
// This response is private to the BFF and is never stored in a shared cache.
func (s *Server) issueDelegation(w http.ResponseWriter, r *http.Request) error {
	session, csrf, err := s.authenticate(r)
	if err != nil {
		return err
	}
	if session.User.Blocked || session.User.State != "ACTIVE" {
		return fault.New("authentication_required")
	}
	var input struct {
		Audience string `json:"audience"`
		Scope    string `json:"scope"`
		Method   string `json:"method"`
		CSRF     string `json:"csrf_token"`
	}
	if err = decode(w, r, &input); err != nil {
		return err
	}
	switch input.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		if input.CSRF == "" || !securetoken.Equal(csrf, input.CSRF) {
			return fault.New("csrf_failed")
		}
	default:
		return fault.New("invalid_request")
	}
	allowed := map[string]string{
		"memories": "memory:user-command", "media": "media:user-command",
		"archives": "archive:user-command", "identity": "account:user-command",
	}
	if session.User.IsAdmin && input.Audience == "media" && input.Scope == "media:account-admin-read" {
		allowed["media"] = input.Scope
	}
	if input.Scope == "" || allowed[input.Audience] != input.Scope {
		return fault.New("operation_not_allowed")
	}
	token, err := s.Signer.Issue(session.User.ID, session.ID, session.User.AuthVersion, "web-bff", input.Audience, input.Scope, 1)
	if err != nil {
		return err
	}
	return servicehttp.JSON(w, 200, struct {
		Token   string           `json:"token"`
		Session authoritySession `json:"session"`
	}{token, sessionAuthority(session, csrf)})
}
